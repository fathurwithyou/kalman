import time
from datetime import datetime, timedelta
from functools import partial
from typing import cast

import httpx
import numpy as np
import pandas as pd
import psycopg
import pyarrow.compute as pc
import pyarrow.dataset as ds
from mlflow import MlflowClient
from prefect.client.schemas.objects import FlowRun
from prefect.deployments import run_deployment
from pyarrow import fs

from labsense import alerting, features, registry
from labsense.config import settings
from labsense.contract import parse_line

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


def span(t: pd.DataFrame) -> tuple[pd.Timestamp, pd.Timestamp]:
    return t["event_ts"].min().floor(features.WINDOW), t["event_ts"].max()


def alerts_in(
    conn: psycopg.Connection, start: pd.Timestamp, end: pd.Timestamp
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


def evidence_span(
    start: pd.Timestamp, end: pd.Timestamp
) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Event-time range [lo, hi) needed to re-judge every alert `alerts_in` returns."""
    # One more window back for temp_delta; the alerting window itself is read whole.
    return (
        start - alerting.STREAK - features.WINDOW,
        end + alerting.STREAK + features.WINDOW,
    )


def vanished(alerts: list[tuple], scored: pd.DataFrame) -> list[tuple]:
    """The alerts whose fault streak does not exist in `scored`."""
    still = set(alerting.streak_ends(scored))
    return [alert for alert in alerts if alert not in still]


def caused_by_case(
    conn: psycopg.Connection, t: pd.DataFrame, alerts: list[tuple]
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
    originals = pd.DataFrame([r for r, _ in map(parse_line, t["original"]) if r])
    untouched = pd.concat(
        [readings[~readings["msg_id"].isin(t["msg_id"])], originals]
    ).drop(columns="msg_id")
    ((version,),) = conn.execute(MODEL_IN, (start, end + alerting.STREAK)).fetchall()
    scored = registry.ProductionModel.load(version).score(
        features.build(untouched, features.load_mote_locs())
    )
    return vanished(alerts, scored)


def sensor_fault(
    conn: psycopg.Connection,
    t: pd.DataFrame,
    session: str,
    alert_within: timedelta | None,
) -> tuple[bool, str]:
    """C01, C02, C03: no alert caused on motes it did not touch.

    With `alert_within`, a target must also alert that soon after the start.
    """
    start, end = span(t)
    targets = set(t["moteid"])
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


def noisy_room(
    conn: psycopg.Connection, t: pd.DataFrame, session: str
) -> tuple[bool, str]:
    """C04: small noise on every sensor causes no fault alert."""
    start, end = span(t)
    alerts, faulty_before = alerts_in(conn, start, end)
    caused = caused_by_case(conn, t, alerts)
    detail = (
        f"noisy_readings={len(t)} alerts={len(alerts)} "
        f"caused_by_case={sorted({m for m, _ in caused})} "
        f"faulty_before={sorted(faulty_before)}"
    )
    return not t.empty and not caused, detail


def room_change(
    conn: psycopg.Connection, t: pd.DataFrame, session: str
) -> tuple[bool, str]:
    """C05: drift found, a retrained candidate gated, no alert from the room change."""
    start, end = span(t)
    cur = conn.execute(
        "SELECT DISTINCT feature FROM drift_reports WHERE drifted AND window_to > %s",
        (start,),
    )
    drifted = [feature for (feature,) in cur.fetchall()]
    injected_at = t["logged_at"].min().timestamp() * 1000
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


def silent_motes(
    conn: psycopg.Connection, t: pd.DataFrame, session: str
) -> tuple[bool, str]:
    """C06: the silence alerts no neighbour; neighbour features skip silent motes."""
    start, end = span(t)
    stopped = set(t["moteid"])
    locs = features.load_mote_locs()
    neighbours = set()
    for mote in stopped:
        distance = np.hypot(
            *(locs[["x", "y"]] - locs.loc[mote, ["x", "y"]]).to_numpy().T
        )
        neighbours |= (
            set(locs.index[np.argsort(distance)[1 : features.K_NEIGHBOURS + 1]])
            - stopped
        )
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


def corrupted(
    conn: psycopg.Connection, t: pd.DataFrame, session: str
) -> tuple[bool, str]:
    """C07: every corrupted message is in the DLQ with a reason; ingest carried on."""
    ids = t.loc[t["kind"].str.contains("corrupt"), "msg_id"].tolist()
    reasons = dict(
        conn.execute(
            "SELECT msg_id, reason FROM dlq WHERE msg_id = ANY(%s)", (ids,)
        ).fetchall()
    )
    ((alive,),) = conn.execute(
        "SELECT max(ingested_at) > %s FROM readings", (t["logged_at"].max(),)
    ).fetchall()
    by_rule = pd.Series(reasons).str.split(":").str[0].value_counts().to_dict()
    passed = len(reasons) == len(ids) and all(reasons.values()) and bool(alive)
    return (
        passed,
        f"corrupted={len(ids)} in_dlq={len(reasons)} by_rule={by_rule} "
        f"ingest_alive={alive}",
    )


def duplicated(
    conn: psycopg.Connection, t: pd.DataFrame, session: str
) -> tuple[bool, str]:
    """C08: re-sent messages carry new ids, so any in `readings` is a duplicate."""
    ids = t["msg_id"].tolist()
    ((stored,),) = conn.execute(
        "SELECT count(*) FROM readings WHERE msg_id = ANY(%s)", (ids,)
    ).fetchall()
    return stored == 0, f"resent={len(ids)} stored_as_new_rows={stored}"


def late(conn: psycopg.Connection, t: pd.DataFrame, session: str) -> tuple[bool, str]:
    """C09: late messages are stored and features equal a recompute on complete data."""
    start, end = span(t)
    end = end.floor(features.WINDOW) + features.WINDOW
    ids = t["msg_id"].tolist()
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
    stored = pd.DataFrame(
        [{"moteid": m, "window_start": w, **d} for m, w, d in cur.fetchall()]
    )
    fresh = features.compute(
        conn,
        start.to_pydatetime(),
        cast(datetime, end.to_pydatetime()),
    )
    both = fresh.merge(
        stored, on=["moteid", "window_start"], how="outer", suffixes=("", "_stored")
    )
    differing = sum(
        ~np.isclose(
            both[c].astype(float), both[f"{c}_stored"].astype(float), equal_nan=True
        ).all()
        for c in features.FEATURES
    )
    passed = arrived == len(ids) and len(stored) == len(fresh) and differing == 0
    detail = (
        f"late={len(ids)} arrived={arrived} windows={len(stored)}/{len(fresh)} "
        f"differing_features={differing}"
    )
    return passed, detail


def no_loss(
    conn: psycopg.Connection, t: pd.DataFrame, session: str
) -> tuple[bool, str]:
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
    raw_fs, raw_path = fs.FileSystem.from_uri(settings.raw_uri)
    archive = ds.dataset(
        raw_path, filesystem=raw_fs, format="parquet", partitioning="hive"
    )
    msg_ids = archive.to_table(
        columns=["msg_id"],
        filter=pc.starts_with(pc.field("msg_id"), pattern=f"{session}-"),  # ty: ignore[missing-attribute]
    )
    archived = pc.count_distinct(msg_ids["msg_id"]).as_py()  # ty: ignore[missing-attribute]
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
        {"from": pd.Timestamp(first_ts).floor(features.WINDOW).to_pydatetime()},
    ).fetchone() or (0, 0)
    served = httpx.get(f"{settings.serve_url}/healthz").is_success
    passed = archived == sent and lag == 0 and windows == featured and served
    return passed, (
        f"sent={sent} archived={archived} stored(readings+dlq)={stored} lag={lag} "
        f"windows_with_features={featured}/{windows} model_served={served}"
    )


def failing_task(
    conn: psycopg.Connection, t: pd.DataFrame, session: str
) -> tuple[bool, str]:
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
        "start": (until - pd.Timedelta(hours=1)).isoformat(),
        "end": until.isoformat(),
    }
    bounds = (until - pd.Timedelta(hours=1), until)
    ((before,),) = conn.execute(COUNT_FEATURES, bounds).fetchall()
    # run_deployment is sync here; its annotation also allows a coroutine.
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
