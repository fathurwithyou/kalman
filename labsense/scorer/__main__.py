import socket
import time
from datetime import datetime
from typing import cast

import pandas as pd
import psycopg
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from labsense import features, sharding
from labsense.config import settings
from labsense.registry import ProductionModel, follow_production
from labsense.scorer import alerts

UPSERT_PREDICTION = """
    INSERT INTO predictions
        (moteid, window_start, model_version, fault_score, is_fault)
    VALUES (
        %(moteid)s, %(window_start)s, %(model_version)s, %(fault_score)s, %(is_fault)s
    )
    ON CONFLICT (moteid, window_start) DO UPDATE SET
        model_version = EXCLUDED.model_version,
        fault_score = EXCLUDED.fault_score,
        is_fault = EXCLUDED.is_fault,
        scored_at = now()"""
METRICS_PORT = 9100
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


def process(
    conn: psycopg.Connection,
    start: datetime,
    end: datetime,
    model: ProductionModel,
    locs: pd.DataFrame,
    partitions: list[int],
) -> None:
    """Score and store this replica's motes for [start, end); queue their alerts."""
    # Computed over every mote (neighbours), then narrowed to the owned ones.
    f = features.compute(conn, start, end)
    f = f[(f["moteid"] % sharding.PARTITIONS).isin(partitions)]
    if f.empty:
        return
    features.upsert(conn, f)
    with LATENCY.time():
        scored = model.score(f)
    with conn.cursor() as cur:
        rows = scored[
            ["moteid", "window_start", "model_version", "fault_score", "is_fault"]
        ].astype(object)
        cur.executemany(UPSERT_PREDICTION, rows.to_dict("records"))
    SCORED.inc(len(scored))
    for moteid, count in (
        scored.loc[scored["is_fault"], "moteid"].value_counts().items()
    ):
        FAULTS.labels(moteid).inc(count)
    alerts.queue(conn, start, end, scored, model, locs)


def run() -> None:
    model, next_check = None, 0.0
    locs = features.load_mote_locs()
    partitions = sharding.owned(socket.gethostname())
    with psycopg.connect(autocommit=True) as conn:
        for p in partitions:
            conn.execute(sharding.LOCK, ("scorer", p))
        ((done,),) = conn.execute(
            """SELECT max(window_start) + interval '5 minutes' FROM predictions
               WHERE moteid %% %s = ANY(%s)""",
            (sharding.PARTITIONS, partitions),
        ).fetchall()
        while True:
            if time.monotonic() >= next_check:
                model = follow_production(model)
                next_check = time.monotonic() + settings.model_poll.total_seconds()
                if model:
                    MODEL_VERSION.set(int(model.version))
            ((newest,),) = conn.execute(
                sharding.WATERMARK, (settings.idle_partition,)
            ).fetchall()
            ((oldest,),) = conn.execute("SELECT min(event_ts) FROM readings").fetchall()
            if model and newest and partitions:
                watermark = cast(
                    datetime,
                    pd.Timestamp(newest - settings.lateness)
                    .floor(features.WINDOW)
                    .to_pydatetime(),
                )
                start = done or cast(
                    datetime,
                    pd.Timestamp(oldest).floor(features.WINDOW).to_pydatetime(),
                )
                if watermark > start:
                    process(conn, start, watermark, model, locs, partitions)
                    done = watermark
                    SCORED_UNTIL.set(watermark.timestamp())
            alerts.deliver(conn)
            time.sleep(settings.score_poll.total_seconds())


start_http_server(METRICS_PORT)
run()
