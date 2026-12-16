import json
import math
from datetime import datetime

import httpx
import psycopg
import pyarrow as pa
from prometheus_client import Counter

from common import alerting, features
from common.config import settings
from common.registry import ProductionModel

SCORES_IN = """
    SELECT moteid, window_start, is_fault FROM predictions
    WHERE window_start >= %s AND window_start < %s"""
INSERT_ALERT = """
    INSERT INTO alerts (moteid, window_start, fault_score, payload)
    VALUES (%s, %s, %s, %s)
    ON CONFLICT DO NOTHING"""
ALERTS = Counter("labsense_alerts_total", "Alerts delivered to the webhook", ["moteid"])
SCORED_SCHEMA = pa.schema(
    [
        ("moteid", pa.int64()),
        ("window_start", pa.timestamp("us")),
        ("is_fault", pa.bool_()),
    ]
)


def outside_cooldown(
    ends: list[tuple[int, datetime]], last_alert: dict[int, datetime]
) -> list[tuple[int, datetime]]:
    """The streak ends that alert: one per mote per cooldown. `ends` oldest first."""
    last, due = dict(last_alert), []
    for moteid, window in ends:
        if moteid not in last or window - last[moteid] >= settings.alert_cooldown:
            last[moteid] = window
            due.append((moteid, window))
    return due


def queue(
    conn: psycopg.Connection,
    start: datetime,
    end: datetime,
    scored: pa.Table,
    model: ProductionModel,
    locs: pa.Table,
) -> None:
    """Store an alert per fault streak closing in [start, end), unless cooling down."""
    by_window = {
        (int(row["moteid"]), row["window_start"]): row for row in scored.to_pylist()
    }
    loc_by_mote = {
        int(m): (float(x), float(y))
        for m, x, y in zip(
            locs["moteid"].to_pylist(),
            locs["x"].to_pylist(),
            locs["y"].to_pylist(),
            strict=True,
        )
    }
    means: dict[str, float] = model.stats["mean"]
    stds: dict[str, float] = model.stats["std"]
    last_alert = dict(
        conn.execute(
            "SELECT moteid, max(window_start) FROM alerts GROUP BY moteid"
        ).fetchall()
    )
    rows = conn.execute(SCORES_IN, (start - alerting.STREAK, end)).fetchall()
    if rows:
        cols = list(zip(*rows, strict=True))
        stored = pa.Table.from_arrays(
            [
                pa.array(c, type=f.type)
                for c, f in zip(cols, SCORED_SCHEMA, strict=True)
            ],
            schema=SCORED_SCHEMA,
        )
    else:
        stored = SCORED_SCHEMA.empty_table()
    ends = [
        end_key
        for end_key in alerting.streak_ends(stored)
        if end_key[1] >= start and end_key in by_window
    ]
    for moteid, window in outside_cooldown(ends, last_alert):
        row = by_window[(moteid, window)]
        deviating = {}
        for name, mean_val in means.items():
            val = row.get(name)
            std_val = stds[name]
            if val is None or not std_val:
                continue
            fval = float(val)
            if math.isnan(fval):
                continue
            z = (fval - mean_val) / std_val
            if abs(z) >= settings.alert_deviation_z:
                deviating[name] = {"value": round(fval, 3), "z": round(z, 1)}
        x, y = loc_by_mote[moteid]
        payload = {
            "moteid": moteid,
            "location": {"x": x, "y": y},
            "window_start": window.isoformat(),
            "window_end": (window + features.WINDOW).isoformat(),
            "fault_score": round(float(row["fault_score"]), 4),
            "deviating_features": deviating,
            "model_version": model.version,
        }
        conn.execute(
            INSERT_ALERT, (moteid, window, payload["fault_score"], json.dumps(payload))
        )


def deliver(conn: psycopg.Connection) -> None:
    """Send every undelivered alert; failures stay in the outbox for the next poll."""
    with conn.transaction():
        for moteid, window, payload in conn.execute(
            """SELECT moteid, window_start, payload FROM alerts
               WHERE NOT delivered ORDER BY window_start
               FOR UPDATE SKIP LOCKED"""
        ).fetchall():
            try:
                httpx.post(
                    f"{settings.webhook_url}/alert", json=payload, timeout=5
                ).raise_for_status()
            except httpx.HTTPError as exc:
                print(f"webhook down, alert for mote {moteid} stays queued: {exc}")
                return
            conn.execute(
                """UPDATE alerts SET delivered = true
                   WHERE moteid = %s AND window_start = %s""",
                (moteid, window),
            )
            ALERTS.labels(moteid).inc()
