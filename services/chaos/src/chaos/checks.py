import time
from collections import Counter
from datetime import datetime, timedelta
from functools import partial
from typing import Any, cast

import httpx
import numpy as np
import psycopg
from mlflow import MlflowClient
from prefect.client.schemas.objects import FlowRun
from prefect.deployments import run_deployment

from common import alerting, features, registry
from common.config import s3_connect, settings
from common.contract import Table, parse_line

Truth = list[Any]  # truth_log rows of one scenario, as named tuples

DEPLOYMENT = "pipeline/pipeline"
ALERTS_IN = """SELECT moteid, window_start FROM alerts
               WHERE window_start >= %s AND window_start <= %s"""
ALERTED_MOTES = (
    "SELECT DISTINCT moteid FROM alerts WHERE window_start >= %s AND window_start < %s"
)
STORED_IDS = """SELECT (SELECT count(*) FROM readings WHERE msg_id {match})
                     + (SELECT count(*) FROM dlq WHERE msg_id {match})"""
MODEL_IN = """SELECT max(model_version) FROM predictions
              WHERE window_start >= %s AND window_start <= %s"""
COUNT_FEATURES = (
    "SELECT count(*) FROM features WHERE window_start >= %s AND window_start < %s"
)


def span(t: Truth) -> tuple[datetime, datetime]:
    ts = [row.event_ts for row in t]
    return features.floor_dt(min(ts), features.WINDOW), max(ts)


def alerts_in(
    conn: psycopg.Connection, start: datetime, end: datetime
) -> tuple[list[tuple], set[int]]:
    """Alerts in [start, end + STREAK] on motes not already alerting before the case.

    Late-March motes really fail (dying batteries read ~120 C) and alert once per
    cooldown, so the two cooldowns before `start` name them; their alerts are no
    verdict on the case.
    """
    before = {
        m
        for (m,) in conn.execute(
            ALERTED_MOTES, (start - 2 * settings.alert_cooldown, start)
        ).fetchall()
    }
    rows = conn.execute(ALERTS_IN, (start, end + alerting.STREAK)).fetchall()
    return [(m, w) for m, w in rows if m not in before], before


def evidence_span(start: datetime, end: datetime) -> tuple[datetime, datetime]:
    """Event-time range [lo, hi) needed to re-judge every alert `alerts_in` returns."""
    return (
        start - alerting.STREAK - features.WINDOW,
        end + alerting.STREAK + features.WINDOW,
    )


def vanished(alerts: list[tuple], scored: Table) -> list[tuple]:
    """The alerts whose fault streak does not exist in `scored`."""
    faulty = features.filter_table(scored, scored["is_fault"])
    still = set(
        alerting.streak_ends(
            zip(faulty["moteid"].tolist(), faulty["window_start"].tolist(), strict=True)
        )
    )
    return [alert for alert in alerts if alert not in still]


def caused_by_case(
    conn: psycopg.Connection, t: Truth, alerts: list[tuple]
) -> list[tuple]:
    """The alerts that vanish when injected readings get their originals back.

    In late March single motes also drift from their neighbours on their own (one
    stays warm while the room cools at night), and the model flags that like an
    injected drift. Such an alert stays in the counterfactual: no verdict on the case.
    """
    if not alerts:
        return []
    start, end = span(t)
    lo, hi = evidence_span(start, end)
    readings = features.load_readings(conn, lo, hi, features.SERVING_STATUSES)
    touched = {row.msg_id for row in t}
    keep = np.array([m not in touched for m in readings["msg_id"]], dtype=bool)
    parsed = [parse_line(row.original)[0] for row in t if row.original]
    originals = [reading for reading in parsed if reading]
    untouched = {
        c: np.concatenate(
            [readings[c][keep], np.array([r[c] for r in originals], readings[c].dtype)]
        )
        for c in ("moteid", "event_ts", "temperature", "humidity", "voltage")
    }
    ((version,),) = conn.execute(MODEL_IN, (start, end + alerting.STREAK)).fetchall()
    scored = registry.ProductionModel.load(version).score(
        features.build(untouched, features.load_mote_locs())
    )
    return vanished(alerts, scored)


def sensor_fault(
    conn: psycopg.Connection,
    t: Truth,
    session: str,
    alert_within: timedelta | None,
) -> tuple[bool, str]:
    """C01, C02, C03: no alert caused on motes it did not touch.

    With `alert_within`, a target must also alert that soon after the start.
    """
    start, end = span(t)
    targets = {row.moteid for row in t if row.moteid is not None}
    rows, faulty_before = alerts_in(conn, start, end)
    hits = sorted(w for m, w in rows if m in targets)
    others = sorted({m for m, _ in rows if m not in targets})
    caused = sorted(
        {
            m
            for m, _ in caused_by_case(
                conn, t, [(m, w) for m, w in rows if m not in targets]
            )
        }
    )
    in_time = alert_within is None or (bool(hits) and hits[0] <= start + alert_within)
    precision = len(hits) / len(rows) if rows else float("nan")
    first = hits[0] if hits else None
    detail = (
        f"targets={sorted(targets)} first_alert={first} others={others} "
        f"caused_by_case={caused} "
        f"precision={precision:.2f} "
        f"faulty_before={sorted(faulty_before)}"
    )
    return bool(targets) and in_time and not caused, detail


def noisy_room(conn: psycopg.Connection, t: Truth, session: str) -> tuple[bool, str]:
    """C04: small noise on every sensor causes no fault alert."""
    start, end = span(t)
    alerts, faulty_before = alerts_in(conn, start, end)
    caused = caused_by_case(conn, t, alerts)
    detail = (
        f"noisy_readings={len(t)} alerts={len(alerts)} "
        f"caused_by_case={sorted({m for m, _ in caused})} "
        f"faulty_before={sorted(faulty_before)}"
    )
    return bool(t) and not caused, detail


def room_change(conn: psycopg.Connection, t: Truth, session: str) -> tuple[bool, str]:
    """C05: drift found, a retrained candidate gated, no alert from the room change."""
    start, end = span(t)
    cur = conn.execute(
        "SELECT DISTINCT feature FROM drift_reports WHERE drifted AND window_to > %s",
        (start,),
    )
    drifted = [feature for (feature,) in cur.fetchall()]
    injected_at = min(row.logged_at for row in t).timestamp() * 1000
    gated = [
        f"v{v.version}:{v.tags.get('status')}"
        for v in MlflowClient().search_model_versions(f"name='{settings.model_name}'")
        if v.creation_timestamp > injected_at and "gate" in v.tags
    ]
    alerts, faulty_before = alerts_in(conn, start, end)
    caused = caused_by_case(conn, t, alerts)
    detail = (
        f"drifted={drifted} gated={gated} alerts={len(alerts)} "
        f"caused_by_case={len(caused)} "
        f"faulty_before={sorted(faulty_before)}"
    )
    return bool(drifted) and bool(gated) and not caused, detail


def silent_motes(conn: psycopg.Connection, t: Truth, session: str) -> tuple[bool, str]:
    """C06: the silence alerts no neighbour; neighbour features skip silent motes."""
    start, end = span(t)
    stopped = {row.moteid for row in t if row.moteid is not None}
    locs = features.load_mote_locs()
    neighbours = set()
    for mote in stopped:
        here = locs["moteid"] == mote
        distance = np.hypot(locs["x"] - locs["x"][here], locs["y"] - locs["y"][here])
        nearest = np.argsort(distance)[1 : features.K_NEIGHBOURS + 1]
        neighbours |= set(locs["moteid"][nearest].tolist()) - stopped
    rows, faulty_before = alerts_in(conn, start, end)
    alerted = sorted({m for m, _ in rows} & neighbours)
    caused = sorted(
        {
            m
            for m, _ in caused_by_case(
                conn, t, [(m, w) for m, w in rows if m in neighbours]
            )
        }
    )
    detail = (
        f"stopped={sorted(stopped)} neighbours={sorted(neighbours)} "
        f"alerted={alerted} caused_by_case={caused} "
        f"faulty_before={sorted(faulty_before)}"
    )
    return not caused, detail


def corrupted(conn: psycopg.Connection, t: Truth, session: str) -> tuple[bool, str]:
    """C07: every corrupted message is in the DLQ with a reason; ingest carried on."""
    ids = [row.msg_id for row in t if "corrupt" in row.kind]
    reasons = dict(
        conn.execute(
            "SELECT msg_id, reason FROM dlq WHERE msg_id = ANY(%s)", (ids,)
        ).fetchall()
    )
    max_logged = max(row.logged_at for row in t)
    ((alive,),) = conn.execute(
        "SELECT max(ingested_at) > %s FROM readings", (max_logged,)
    ).fetchall()
    by_rule = dict(Counter(r.split(":")[0] for r in reasons.values()))
    passed = len(reasons) == len(ids) and all(reasons.values()) and bool(alive)
    return (
        passed,
        f"corrupted={len(ids)} in_dlq={len(reasons)} by_rule={by_rule} "
        f"ingest_alive={alive}",
    )


def duplicated(conn: psycopg.Connection, t: Truth, session: str) -> tuple[bool, str]:
    """C08: re-sent messages carry new ids, so any in `readings` is a duplicate."""
    ids = [row.msg_id for row in t]
    ((stored,),) = conn.execute(
        "SELECT count(*) FROM readings WHERE msg_id = ANY(%s)", (ids,)
    ).fetchall()
    return stored == 0, f"resent={len(ids)} stored_as_new_rows={stored}"


def late(conn: psycopg.Connection, t: Truth, session: str) -> tuple[bool, str]:
    """C09: late messages are stored and features equal a recompute on complete data."""
    start, end = span(t)
    end = features.floor_dt(end, features.WINDOW) + features.WINDOW
    ids = [row.msg_id for row in t]
    ((arrived,),) = conn.execute(
        STORED_IDS.format(match="= ANY(%(ids)s)"), {"ids": ids}
    ).fetchall()
    processed = conn.execute(
        "SELECT value FROM pipeline_state WHERE key = 'processed_until'"
    ).fetchone()
    if not processed or processed[0] < end:
        return (
            False,
            f"late={len(ids)} arrived={arrived}; "
            f"pipeline has not processed up to {end} yet",
        )
    cur = conn.execute(
        """SELECT moteid, window_start, data FROM features
           WHERE window_start >= %s AND window_start < %s""",
        (start, end),
    )
    stored = {(m, w): [d[c] for c in features.FEATURES] for m, w, d in cur}
    f = features.compute(conn, start, end)
    columns = [f[c].tolist() for c in ("moteid", "window_start", *features.FEATURES)]
    fresh = {(m, w): values for m, w, *values in zip(*columns, strict=True)}
    keys = stored.keys() | fresh.keys()
    missing = [None] * len(features.FEATURES)  # None becomes NaN below
    a, b = (
        np.array([side.get(k, missing) for k in keys], dtype=float).reshape(
            -1, len(features.FEATURES)
        )
        for side in (fresh, stored)
    )
    differing = int((~np.isclose(a, b, equal_nan=True)).any(axis=0).sum())
    passed = arrived == len(ids) and len(stored) == len(fresh) and differing == 0
    detail = (
        f"late={len(ids)} arrived={arrived} windows={len(stored)}/{len(fresh)} "
        f"differing_features={differing}"
    )
    return passed, detail


def no_loss(conn: psycopg.Connection, t: Truth, session: str) -> tuple[bool, str]:
    """Baseline and C10: nothing lost and the system keeps up.

    Every sent message is in the raw archive, consumers have no lag, every window
    with readings has features, and a model is served.
    """
    row = conn.execute(
        "SELECT sent, start_event_ts FROM sessions WHERE session_id = %s", (session,)
    ).fetchone()
    if row is None:
        return False, f"unknown session {session}"
    sent, first_ts = row
    con, raw_base = s3_connect(settings.raw_uri)
    with con:
        ((archived,),) = con.sql(
            f"""
            SELECT count(DISTINCT msg_id)
            FROM read_parquet('{raw_base}/**/*.parquet', hive_partitioning=true)
            WHERE starts_with(msg_id, ?)
            """,
            params=[f"{session}-"],
        ).fetchall()
    ((stored,),) = conn.execute(
        STORED_IDS.format(match="LIKE %(ids)s"), {"ids": f"{session}-%"}
    ).fetchall()
    lag = httpx.get(
        f"{settings.prometheus_url}/api/v1/query",
        params={"query": "sum(labsense_consumer_pending)"},
    ).json()["data"]["result"]
    lag = float(lag[0]["value"][1]) if lag else float("nan")
    windows, featured = conn.execute(
        """SELECT count(DISTINCT
                      (r.moteid, date_bin('5 minutes', r.event_ts, '2004-01-01'))),
                  (SELECT count(*) FROM features f
                   WHERE f.window_start >= %(from)s AND f.window_start < p.value)
           FROM readings r, pipeline_state p
           WHERE p.key = 'processed_until' AND r.qc_status <> 'drop'
             AND r.event_ts >= %(from)s AND r.event_ts < p.value
           GROUP BY p.value""",
        {"from": features.floor_dt(first_ts, features.WINDOW)},
    ).fetchone() or (0, 0)
    served = httpx.get(f"{settings.serve_url}/healthz").is_success
    passed = archived == sent and lag == 0 and windows == featured and served
    return passed, (
        f"sent={sent} archived={archived} stored(readings+dlq)={stored} lag={lag} "
        f"windows_with_features={featured}/{windows} model_served={served}"
    )


def failing_task(conn: psycopg.Connection, t: Truth, session: str) -> tuple[bool, str]:
    """C11: a forced build_features failure notifies the webhook.

    A rerun of the same range leaves the same row counts, since every step upserts.
    """
    row = conn.execute(
        "SELECT value FROM pipeline_state WHERE key = 'processed_until'"
    ).fetchone()
    if row is None:
        return False, "pipeline has not processed any range yet"
    (until,) = row
    window = {
        "start": (until - timedelta(hours=1)).isoformat(),
        "end": until.isoformat(),
    }
    bounds = (until - timedelta(hours=1), until)
    ((before,),) = conn.execute(COUNT_FEATURES, bounds).fetchall()
    failed = cast(
        FlowRun,
        run_deployment(
            DEPLOYMENT,
            parameters={**window, "fail_step": "build_features"},
            as_subflow=False,
        ),
    )
    notified = False
    for _ in range(30):
        notices = httpx.get(
            f"{settings.webhook_url}/received", params={"kind": "notify"}
        ).json()
        notified = any(n["payload"]["flow_run"] == failed.name for n in notices)
        if notified:
            break
        time.sleep(1)
    rerun = cast(
        FlowRun, run_deployment(DEPLOYMENT, parameters=window, as_subflow=False)
    )
    ((after,),) = conn.execute(COUNT_FEATURES, bounds).fetchall()
    assert failed.state and rerun.state, "a finished flow run has a state"
    passed = (
        failed.state.is_failed()
        and notified
        and rerun.state.is_completed()
        and before == after
    )
    return passed, (
        f"failed_run={failed.name}:{failed.state.name} notified={notified} "
        f"rerun={rerun.state.name} features {before}->{after}"
    )


CHECKS = {
    "baseline": no_loss,
    "C01": partial(sensor_fault, alert_within=alerting.STREAK),
    "C02": partial(sensor_fault, alert_within=None),
    "C03": partial(sensor_fault, alert_within=timedelta(hours=3)),
    "C04": noisy_room,
    "C05": room_change,
    "C06": silent_motes,
    "C07": corrupted,
    "C08": duplicated,
    "C09": late,
    "C10": no_loss,
    "C11": failing_task,
}
