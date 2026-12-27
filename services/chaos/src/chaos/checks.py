import time
from datetime import datetime, timedelta
from functools import partial
from typing import cast

import duckdb
import httpx
import numpy as np
import psycopg
from mlflow import MlflowClient
from prefect.client.schemas.objects import FlowRun
from prefect.deployments import run_deployment

from chaos import evidence
from chaos.evidence import Truth
from common import contract, features, quality, store, streaks, tables, watermark
from common.config import settings

Verdict = tuple[bool, str]

DEPLOYMENT = "pipeline/pipeline"
PROCESSED_UNTIL = "SELECT value FROM pipeline_state WHERE key = 'processed_until'"


def count_features(conn: psycopg.Connection, start: datetime, end: datetime) -> int:
    return store.scalar(
        conn,
        t"""SELECT count(*) FROM features
            WHERE window_start >= {start} AND window_start < {end}""",
    )


def sensor_fault(
    conn: psycopg.Connection, truth: Truth, alert_within: timedelta | None = None
) -> Verdict:
    start, end = evidence.span(truth)
    targets = {row.moteid for row in truth if row.moteid is not None}
    alerts, faulty_before = evidence.alerts_in(conn, start, end)
    hits = [w for m, w in alerts if m in targets]
    others = [(m, w) for m, w in alerts if m not in targets]
    caused = evidence.caused_by_case(conn, truth, others)
    first = min(hits, default=None)
    in_time = alert_within is None or bool(first and first <= start + alert_within)
    precision = len(hits) / len(alerts) if alerts else float("nan")
    return in_time and not caused, (
        f"targets={sorted(targets)} first_alert={first} "
        f"others={evidence.motes_of(others)} "
        f"caused_by_case={evidence.motes_of(caused)} precision={precision:.2f} "
        f"faulty_before={faulty_before}"
    )


def noisy_room(conn: psycopg.Connection, truth: Truth) -> Verdict:
    alerts, faulty_before = evidence.alerts_in(conn, *evidence.span(truth))
    caused = evidence.caused_by_case(conn, truth, alerts)
    return not caused, (
        f"noisy_readings={len(truth)} alerts={len(alerts)} "
        f"caused_by_case={evidence.motes_of(caused)} faulty_before={faulty_before}"
    )


def room_change(conn: psycopg.Connection, truth: Truth) -> Verdict:
    start, end = evidence.span(truth)
    drifted = store.scalar(
        conn,
        t"""SELECT coalesce(array_agg(DISTINCT feature), ARRAY[]::text[])
            FROM drift_reports WHERE drifted AND window_to > {start}""",
    )
    injected_at = min(row.logged_at for row in truth).timestamp() * 1000
    gated = [
        f"v{v.version}:{v.tags.get('status')}"
        for v in MlflowClient().search_model_versions(f"name='{settings.model_name}'")
        if v.creation_timestamp > injected_at and "gate" in v.tags
    ]
    alerts, faulty_before = evidence.alerts_in(conn, start, end)
    caused = evidence.caused_by_case(conn, truth, alerts)
    return bool(drifted and gated and not caused), (
        f"drifted={drifted} gated={gated} alerts={len(alerts)} "
        f"caused_by_case={evidence.motes_of(caused)} faulty_before={faulty_before}"
    )


def silent_motes(conn: psycopg.Connection, truth: Truth) -> Verdict:
    stopped = {row.moteid for row in truth if row.moteid is not None}
    locs = features.load_mote_locs()
    neighbours = set()
    for mote in stopped:
        here = locs["moteid"] == mote
        distance = np.hypot(locs["x"] - locs["x"][here], locs["y"] - locs["y"][here])
        nearest = np.argsort(distance)[1 : features.K_NEIGHBOURS + 1]
        neighbours |= set(locs["moteid"][nearest].tolist()) - stopped
    alerts, faulty_before = evidence.alerts_in(conn, *evidence.span(truth))
    nearby = [(m, w) for m, w in alerts if m in neighbours]
    caused = evidence.caused_by_case(conn, truth, nearby)
    return not caused, (
        f"stopped={sorted(stopped)} neighbours={sorted(neighbours)} "
        f"alerted={evidence.motes_of(nearby)} "
        f"caused_by_case={evidence.motes_of(caused)} "
        f"faulty_before={faulty_before}"
    )


def corrupted(conn: psycopg.Connection, truth: Truth) -> Verdict:
    ids = [row.msg_id for row in truth if "corrupt" in row.kind]
    by_rule = dict(
        conn.execute(
            t"""SELECT split_part(reason, ':', 1), count(*) FROM dlq
                WHERE msg_id = ANY({ids}) GROUP BY 1 ORDER BY 1"""
        ).fetchall()
    )
    last_logged = max(row.logged_at for row in truth)
    alive = store.scalar(conn, t"SELECT max(ingested_at) > {last_logged} FROM readings")
    in_dlq = sum(by_rule.values())
    return bool(ids and in_dlq == len(ids) and alive), (
        f"corrupted={len(ids)} in_dlq={in_dlq} by_rule={by_rule} ingest_alive={alive}"
    )


def duplicated(conn: psycopg.Connection, truth: Truth) -> Verdict:
    ids = [row.msg_id for row in truth]
    stored = store.scalar(
        conn, t"SELECT count(*) FROM readings WHERE msg_id = ANY({ids})"
    )
    return stored == 0, f"resent={len(ids)} stored_as_new_rows={stored}"


def late(conn: psycopg.Connection, truth: Truth) -> Verdict:
    start, end = evidence.span(truth)
    end = watermark.floor(end, features.WINDOW) + features.WINDOW
    ids = [row.msg_id for row in truth]
    arrived = store.scalar(
        conn,
        t"""SELECT (SELECT count(*) FROM readings WHERE msg_id = ANY({ids}))
                 + (SELECT count(*) FROM dlq WHERE msg_id = ANY({ids}))""",
    )
    processed = store.scalar(conn, PROCESSED_UNTIL)
    if not processed or processed < end:
        return False, (
            f"late={len(ids)} arrived={arrived}; "
            f"pipeline has not processed up to {end} yet"
        )
    rows = conn.execute(
        t"""SELECT moteid, window_start, data FROM features
            WHERE window_start >= {start} AND window_start < {end}"""
    ).fetchall()
    stored = {(m, w): [data[c] for c in features.FEATURES] for m, w, data in rows}
    windows = store.compute_features(conn, start, end)
    recomputed = tables.rows(windows, "moteid", "window_start", *features.FEATURES)
    fresh = {(m, w): values for m, w, *values in recomputed}
    same = stored.keys() == fresh.keys() and np.allclose(
        *(np.array([side[k] for k in fresh], dtype=float) for side in (fresh, stored)),
        equal_nan=True,
    )
    return bool(same) and arrived == len(ids), (
        f"late={len(ids)} arrived={arrived} windows={len(stored)}/{len(fresh)} "
        f"features_equal_recompute={same}"
    )


def archived_lines(session: str) -> list[tuple[str, str]]:
    with duckdb.connect(config=settings.duckdb) as con:
        return con.sql(
            """SELECT msg_id, any_value(line)
               FROM read_parquet($path)
               WHERE starts_with(msg_id, $prefix)
               GROUP BY msg_id""",
            params={
                "path": f"{settings.raw_uri}/**/*.parquet",
                "prefix": f"{session}-",
            },
        ).fetchall()


def lost_after_archive(conn: psycopg.Connection, archive: list[tuple[str, str]]) -> int:
    stored = set(conn.execute("SELECT moteid, event_ts FROM readings").fetchall())
    rejected = set(store.scalars(conn, "SELECT msg_id FROM dlq"))
    return sum(
        (reading["moteid"], reading["event_ts"]) not in stored
        if (reading := contract.parse_line(line)[0])
        else msg_id not in rejected
        for msg_id, line in archive
    )


def consumer_lag() -> float:
    response = httpx.get(
        f"{settings.prometheus_url}/api/v1/query",
        params={"query": "sum(labsense_consumer_pending)"},
    ).raise_for_status()
    result = response.json()["data"]["result"]
    return float(result[0]["value"][1]) if result else float("nan")


def window_coverage(conn: psycopg.Connection, since: datetime) -> tuple[int, int, int]:
    return conn.execute(
        t"""SELECT count(DISTINCT
                       (r.moteid, date_bin({features.WINDOW}, r.event_ts, 'epoch'))),
                   (SELECT count(*) FROM features f
                    WHERE f.window_start >= {since} AND f.window_start < p.value),
                   (SELECT count(*) FROM features f
                    JOIN predictions USING (moteid, window_start)
                    WHERE f.window_start >= {since} AND f.window_start < p.value)
            FROM readings r, pipeline_state p
            WHERE p.key = 'processed_until'
              AND r.qc_status = ANY({list(quality.SERVING)})
              AND r.event_ts >= {since} AND r.event_ts < p.value
            GROUP BY p.value"""
    ).fetchone() or (0, 0, 0)


def no_loss(conn: psycopg.Connection, session: str) -> Verdict:
    row = conn.execute(
        t"SELECT sent, start_event_ts FROM sessions WHERE session_id = {session}"
    ).fetchone()
    if row is None:
        return False, f"unknown session {session}"
    logged, first_ts = row
    archive = archived_lines(session)
    sent = max(logged, *(int(msg_id.rpartition("-")[2]) for msg_id, _ in archive), 0)
    lost = lost_after_archive(conn, archive)
    lag = consumer_lag()
    windows, featured, scored = window_coverage(
        conn, watermark.floor(first_ts, features.WINDOW)
    )
    served = httpx.get(f"{settings.serve_url}/healthz").is_success
    complete = len(archive) == sent and lost == 0 and lag == 0
    return complete and 0 < windows == featured == scored and served, (
        f"sent={sent} archived={len(archive)} lost_after_archive={lost} lag={lag} "
        f"windows_with_features={featured}/{windows} scored={scored}/{windows} "
        f"model_served={served}"
    )


def run_pipeline(**parameters: str) -> FlowRun:
    return cast(
        FlowRun, run_deployment(DEPLOYMENT, parameters=parameters, as_subflow=False)
    )


def failure_notified(run: FlowRun) -> bool:
    for _ in range(30):
        notices = httpx.get(
            f"{settings.webhook_url}/received", params={"kind": "notify", "limit": 100}
        ).raise_for_status()
        if any(n["payload"].get("flow_run") == run.name for n in notices.json()):
            return True
        time.sleep(1)
    return False


def failing_task(conn: psycopg.Connection, session: str) -> Verdict:
    end = store.scalar(conn, PROCESSED_UNTIL)
    if end is None:
        return False, "pipeline has not processed any range yet"
    start = end - timedelta(hours=1)
    hour = {"start": start.isoformat(), "end": end.isoformat()}
    before = count_features(conn, start, end)
    failed = run_pipeline(**hour, fail_step="build_features")
    notified = failure_notified(failed)
    rerun = run_pipeline(**hour)
    after = count_features(conn, start, end)
    assert failed.state and rerun.state, "a finished flow run has a state"
    passed = failed.state.is_failed() and rerun.state.is_completed()
    return passed and notified and before == after, (
        f"failed_run={failed.name}:{failed.state.name} notified={notified} "
        f"rerun={rerun.state.name} features {before}->{after}"
    )


INJECTED = {
    "C01": partial(sensor_fault, alert_within=streaks.LENGTH),
    "C02": sensor_fault,
    "C03": partial(sensor_fault, alert_within=timedelta(hours=3)),
    "C04": noisy_room,
    "C05": room_change,
    "C06": silent_motes,
    "C07": corrupted,
    "C08": duplicated,
    "C09": late,
}
WHOLE_SYSTEM = {"baseline": no_loss, "C10": no_loss, "C11": failing_task}
