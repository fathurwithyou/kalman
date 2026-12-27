from collections import Counter
from datetime import datetime, timedelta
from typing import Annotated, Any

import httpx
import numpy as np
import psycopg
from prefect import Flow, State, flow, task
from prefect.client.schemas.objects import FlowRun
from prefect.states import Completed
from pydantic import AfterValidator

from common import quality, store, tables, watermark
from common.config import settings
from pipeline import drift
from training import train

HOUR = timedelta(hours=1)
retrain = task(train.retrain)

DataTime = Annotated[datetime, AfterValidator(lambda t: t.replace(tzinfo=None))]


def notify(flow: Flow, flow_run: FlowRun, state: State) -> None:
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
    ).raise_for_status()


@task(retries=2, retry_delay_seconds=5)
def quality_gate(start: datetime, end: datetime) -> dict:
    with psycopg.connect() as conn:
        judged = quality.judge(
            store.load_readings(conn, start - HOUR, end, quality.EVERY)
        )
        verdicts = tables.where(
            judged, judged["event_ts"] >= np.datetime64(start, "us")
        )
        conn.execute(
            t"""UPDATE readings r SET qc_status = qc.status, qc_reason = qc.reason
               FROM unnest(
                   {verdicts["moteid"].tolist()}::smallint[],
                   {verdicts["event_ts"].tolist()}::timestamp[],
                   {verdicts["qc_status"].tolist()}::text[],
                   {verdicts["qc_reason"].tolist()}::text[]
               ) AS qc (moteid, event_ts, status, reason)
               WHERE r.moteid = qc.moteid AND r.event_ts = qc.event_ts"""
        )
    return Counter(verdicts["qc_status"].tolist())


@task(retries=2, retry_delay_seconds=5)
def build_features(start: datetime, end: datetime) -> int:
    with psycopg.connect() as conn:
        windows = store.compute_features(conn, start, end)
        conn.execute(
            t"""DELETE FROM features
                WHERE window_start >= {start} AND window_start < {end}"""
        )
        store.save_features(conn, windows)
    return len(windows["moteid"])


@flow(on_failure=[notify], on_crashed=[notify], log_prints=True)
def pipeline(
    start: DataTime | None = None,
    end: DataTime | None = None,
    fail_step: str | None = None,
) -> dict | State:
    with psycopg.connect() as conn:
        state = dict(conn.execute("SELECT key, value FROM pipeline_state").fetchall())
        closed = watermark.closed_until(store.newest_per_partition(conn), HOUR)
        pending = store.scalar(
            conn,
            t"""SELECT date_bin({HOUR}, min(event_ts), 'epoch') FROM readings
                WHERE qc_status = 'pending'""",
        )
    scheduled = start is None and end is None
    unprocessed = filter(None, (state.get("processed_until"), pending))
    start, end = start or min(unprocessed, default=None), end or closed
    if start is None or end is None or end <= start:
        return Completed(name="Skipped", message=f"no closed hour after {start}")

    result: dict[str, Any] = {"start": start, "end": end}
    for step in (quality_gate, build_features):
        if fail_step == step.name:
            raise RuntimeError(f"chaos C11: {fail_step} forced to fail")
        result[step.name] = step(start, end)
    result["drift"] = drift.check_drift(end)
    cooled = end - state.get("last_retrain", datetime.min) >= settings.retrain_cooldown
    if result["drift"] and cooled:
        result["retrain"] = retrain(end)
    done = {"processed_until": scheduled, "last_retrain": "retrain" in result}
    with psycopg.connect() as conn:
        conn.cursor().executemany(
            """INSERT INTO pipeline_state VALUES (%s, %s)
               ON CONFLICT (key) DO UPDATE SET
                   value = greatest(pipeline_state.value, EXCLUDED.value)""",
            [(key, end) for key, happened in done.items() if happened],
        )
    return result
