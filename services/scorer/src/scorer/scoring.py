import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import NoReturn

import httpx
import numpy as np
import psycopg
from prometheus_client import Counter, Gauge, Histogram
from psycopg.types.json import Jsonb

from common import (
    features,
    quality,
    registry,
    sharding,
    store,
    streaks,
    tables,
    watermark,
)
from common.config import settings
from common.registry import ProductionModel
from common.tables import Table
from scorer import alerts

PREDICTION = ("moteid", "window_start", "model_version", "fault_score", "is_fault")
CATCH_UP = timedelta(days=1)

SCORED = Counter("labsense_windows_scored_total", "Windows scored")
FAULTS = Counter("labsense_fault_windows_total", "Windows predicted faulty", ["moteid"])
LATENCY = Histogram(
    "labsense_score_batch_seconds", "Model inference latency per scored batch"
)
MODEL_VERSION = Gauge(
    "labsense_model_version", "Registry version of the production model in use"
)
SCORED_UNTIL = Gauge(
    "labsense_scored_until_seconds",
    "Data-time end of the last scored window (unix seconds)",
)
ALERTS = Counter("labsense_alerts_total", "Alerts delivered to the webhook", ["moteid"])


@dataclass
class Scorer:
    db: psycopg.Connection
    webhook: httpx.Client
    partitions: list[int]
    locations: Table
    model: ProductionModel | None = None
    since: datetime = datetime.min

    def run(self) -> NoReturn:
        while True:
            self.step()
            time.sleep(settings.score_poll.total_seconds())

    def step(self) -> None:
        self.model = registry.follow_production(self.model)
        newest = store.newest_per_partition(self.db)
        closed = watermark.closed_until(newest, features.WINDOW)
        if self.model and closed:
            if start := self.first_unscored(closed):
                self.score(self.model, start, closed)
            self.since = max(self.since, closed - CATCH_UP)
        self.deliver_alerts()

    def first_unscored(self, closed: datetime) -> datetime | None:
        return store.scalar(
            self.db,
            t"""SELECT date_bin({features.WINDOW}, min(event_ts), 'epoch')
                FROM readings r
                WHERE event_ts >= {self.since} AND event_ts < {closed}
                  AND moteid % {sharding.PARTITIONS} = ANY({self.partitions})
                  AND qc_status = ANY({list(quality.SERVING)})
                  AND NOT EXISTS (
                      SELECT FROM predictions p
                      WHERE p.moteid = r.moteid
                        AND p.window_start =
                            date_bin({features.WINDOW}, r.event_ts, 'epoch')
                  )""",
        )

    def score(self, model: ProductionModel, start: datetime, end: datetime) -> None:
        MODEL_VERSION.set(int(model.version))
        windows = store.compute_features(self.db, start, end)
        mine = np.isin(windows["moteid"] % sharding.PARTITIONS, self.partitions)
        windows = tables.where(windows, mine)
        with LATENCY.time():
            scored = model.score(windows)
        with self.db.transaction():
            store.save_features(self.db, windows)
            self.save_predictions(scored)
            self.queue_alerts(model, scored, start, end)
        SCORED_UNTIL.set(end.timestamp())
        SCORED.inc(len(scored["moteid"]))
        for moteid in scored["moteid"][scored["is_fault"]].tolist():
            FAULTS.labels(moteid).inc()

    def save_predictions(self, scored: Table) -> None:
        self.db.cursor().executemany(
            """INSERT INTO predictions
                   (moteid, window_start, model_version, fault_score, is_fault)
               VALUES (%s, %s, %s, %s, %s)
               ON CONFLICT (moteid, window_start) DO UPDATE SET
                   model_version = EXCLUDED.model_version,
                   fault_score = EXCLUDED.fault_score,
                   is_fault = EXCLUDED.is_fault,
                   scored_at = now()""",
            list(tables.rows(scored, *PREDICTION)),
        )

    def queue_alerts(
        self, model: ProductionModel, scored: Table, start: datetime, end: datetime
    ) -> None:
        faulty = self.db.execute(
            t"""SELECT moteid, window_start FROM predictions
                WHERE is_fault
                  AND window_start >= {start - streaks.LENGTH}
                  AND window_start < {end}"""
        ).fetchall()
        last_alert = self.db.execute(
            "SELECT moteid, max(window_start) FROM alerts GROUP BY moteid"
        ).fetchall()
        payloads = alerts.payloads(
            scored, faulty, dict(last_alert), model, self.locations
        )
        self.db.cursor().executemany(
            """INSERT INTO alerts (moteid, window_start, fault_score, payload)
               VALUES (%(moteid)s, %(window_start)s, %(fault_score)s, %(payload)s)
               ON CONFLICT DO NOTHING""",
            [alert | {"payload": Jsonb(alert)} for alert in payloads],
        )

    def deliver_alerts(self) -> None:
        queued = self.db.execute(
            t"""SELECT moteid, window_start, payload FROM alerts
                WHERE NOT delivered
                  AND moteid % {sharding.PARTITIONS} = ANY({self.partitions})
                ORDER BY window_start"""
        ).fetchall()
        try:
            for moteid, window, payload in queued:
                self.webhook.post("/alert", json=payload).raise_for_status()
                self.db.execute(
                    t"""UPDATE alerts SET delivered = true
                        WHERE moteid = {moteid} AND window_start = {window}"""
                )
                ALERTS.labels(moteid).inc()
        except httpx.HTTPError as exc:
            print(f"webhook down, alerts stay queued: {exc}")
