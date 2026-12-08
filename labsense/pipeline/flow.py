from datetime import datetime, timedelta
from typing import Any, cast

import httpx
import pandas as pd
import psycopg
from prefect import flow, task

from labsense import features, sharding
from labsense.config import settings
from labsense.contract import apply_quality
from labsense.pipeline.drift import check_drift
from labsense.training.train import retrain

QC_LOOKBACK = timedelta(hours=1)
ALL_STATUSES = ("pending", "pass", "quarantine", "drop")


def notify(flow, flow_run, state) -> None:
    """on_failure hook: tell the webhook which run failed and how to rerun it."""
    httpx.post(
        f"{settings.webhook_url}/notify",
        json={
            "flow": flow.name,
            "flow_run": flow_run.name,
            "state": state.name,
            "message": state.message,
            "parameters": {k: str(v) for k, v in flow_run.parameters.items()},
        },
        timeout=5,
    )


@task(retries=2, retry_delay_seconds=5)
def quality_gate(start: datetime, end: datetime) -> dict:
    with psycopg.connect() as conn:
        judged = apply_quality(
            features.load_readings(conn, start - QC_LOOKBACK, end, ALL_STATUSES)
        )
        judged = judged[judged["event_ts"] >= start]
        with conn.cursor() as cur:
            cur.execute(
                """CREATE TEMP TABLE qc (
                       moteid smallint, event_ts timestamp,
                       qc_status text, qc_reason text
                   )"""
            )
            with cur.copy("COPY qc FROM STDIN") as copy:
                for row in judged[
                    ["moteid", "event_ts", "qc_status", "qc_reason"]
                ].itertuples(index=False):
                    copy.write_row(row)
            cur.execute(
                """UPDATE readings r
                   SET qc_status = qc.qc_status, qc_reason = qc.qc_reason
                   FROM qc WHERE r.moteid = qc.moteid AND r.event_ts = qc.event_ts"""
            )
    return judged["qc_status"].value_counts().to_dict()


@task(retries=2, retry_delay_seconds=5)
def build_features(start: datetime, end: datetime) -> int:
    """Recompute and upsert the range's windows; late readings (C09) land in theirs."""
    with psycopg.connect() as conn:
        f = features.compute(conn, start, end)
        features.upsert(conn, f)
    return len(f)


@task
def retrain_and_gate(end: datetime) -> dict:
    """A promotion moves the `production` alias; serving and the scorer poll for it."""
    version, promoted = retrain(end)
    return {"version": version, "promoted": promoted}


@flow(on_failure=[notify], log_prints=True)
def pipeline(
    start: datetime | None = None,
    end: datetime | None = None,
    fail_step: str | None = None,
) -> dict:
    with psycopg.connect(autocommit=True) as conn:
        state = dict(conn.execute("SELECT key, value FROM pipeline_state").fetchall())
        ((newest,),) = conn.execute(
            sharding.WATERMARK, (settings.idle_partition,)
        ).fetchall()
        ((oldest,),) = conn.execute("SELECT min(event_ts) FROM readings").fetchall()
    if newest is None:
        return {"skipped": "no readings yet"}
    scheduled = start is None and end is None
    start = (
        start
        or state.get("processed_until")
        or cast(datetime, pd.Timestamp(oldest).floor("h").to_pydatetime())
    )
    closed = pd.Timestamp(newest - settings.lateness).floor("h").to_pydatetime()
    end = end or cast(datetime, closed)
    if end <= start:
        return {"skipped": f"no closed hour after {start}"}

    result: dict[str, Any] = {"start": start, "end": end}
    for name, step in (
        ("quality_gate", quality_gate),
        ("build_features", build_features),
    ):
        if fail_step == name:
            raise RuntimeError(
                f"chaos C11: step {name} forced to fail for [{start}, {end})"
            )
        result[name] = step(start, end)
    result["drift"] = check_drift(end)
    cooled_down = (
        "last_retrain" not in state
        or end - state["last_retrain"] >= settings.retrain_cooldown
    )
    if result["drift"] and cooled_down:
        result["retrain"] = retrain_and_gate(end)

    with psycopg.connect(autocommit=True) as conn:
        if scheduled:
            conn.execute(
                """INSERT INTO pipeline_state VALUES ('processed_until', %s)
                   ON CONFLICT (key)
                   DO UPDATE SET
                       value = greatest(pipeline_state.value, EXCLUDED.value)""",
                (end,),
            )
        if "retrain" in result:
            conn.execute(
                """INSERT INTO pipeline_state VALUES ('last_retrain', %s)
                   ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""",
                (end,),
            )
    return result
