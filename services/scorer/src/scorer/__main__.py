import socket
import time
from collections import Counter
from datetime import datetime

import psycopg
import pyarrow as pa
from prometheus_client import Counter as PromCounter
from prometheus_client import Gauge, Histogram, start_http_server

from common import features, sharding
from common.config import settings
from common.registry import ProductionModel, follow_production
from scorer import alerts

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
SCORED = PromCounter("labsense_windows_scored_total", "Windows scored")
FAULTS = PromCounter(
    "labsense_fault_windows_total", "Windows predicted faulty", ["moteid"]
)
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
    locs: pa.Table,
    partitions: list[int],
) -> None:
    """Score and store this replica's motes for [start, end); queue their alerts."""
    f = features.compute(conn, start, end)
    owned = set(partitions)
    mask = pa.array(
        [m % sharding.PARTITIONS in owned for m in f["moteid"].to_pylist()],
        type=pa.bool_(),
    )
    f = f.filter(mask)
    if f.num_rows == 0:
        return
    features.upsert(conn, f)
    with LATENCY.time():
        scored = model.score(f)
    moteids = scored["moteid"].to_pylist()
    windows = scored["window_start"].to_pylist()
    versions = scored["model_version"].to_pylist()
    scores = scored["fault_score"].to_pylist()
    flags = scored["is_fault"].to_pylist()
    rows = [
        {
            "moteid": int(m),
            "window_start": w,
            "model_version": v,
            "fault_score": float(s),
            "is_fault": bool(flag),
        }
        for m, w, v, s, flag in zip(
            moteids, windows, versions, scores, flags, strict=True
        )
    ]
    with conn.cursor() as cur:
        cur.executemany(UPSERT_PREDICTION, rows)
    SCORED.inc(scored.num_rows)
    for moteid, count in Counter(
        m for m, flag in zip(moteids, flags, strict=True) if flag
    ).items():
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
                watermark = features.floor_dt(
                    newest - settings.lateness, features.WINDOW
                )
                start = done or features.floor_dt(oldest, features.WINDOW)
                if watermark > start:
                    process(conn, start, watermark, model, locs, partitions)
                    done = watermark
                    SCORED_UNTIL.set(watermark.timestamp())
            alerts.deliver(conn)
            time.sleep(settings.score_poll.total_seconds())


start_http_server(METRICS_PORT)
run()
