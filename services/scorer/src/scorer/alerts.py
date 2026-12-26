from datetime import datetime

import httpx
import psycopg
from prometheus_client import Counter
from psycopg.types.json import Jsonb

from common import alerting, features
from common.config import settings
from common.contract import Table
from common.registry import ProductionModel

FAULTY_IN = """
    SELECT moteid, window_start FROM predictions
    WHERE is_fault AND window_start >= %s AND window_start < %s"""
INSERT_ALERT = """
    INSERT INTO alerts (moteid, window_start, fault_score, payload)
    VALUES (%s, %s, %s, %s)
    ON CONFLICT DO NOTHING"""
ALERTS = Counter("labsense_alerts_total", "Alerts delivered to the webhook", ["moteid"])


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
    scored: Table,
    model: ProductionModel,
    locs: Table,
) -> None:
    """Store an alert per fault streak closing in [start, end), unless cooling down."""
    scored_rows = zip(*(column.tolist() for column in scored.values()), strict=True)
    by_window = {
        (row["moteid"], row["window_start"]): row
        for row in (dict(zip(scored, values, strict=True)) for values in scored_rows)
    }
    loc_by_mote = {
        m: (x, y)
        for m, x, y in zip(
            *(locs[c].tolist() for c in ("moteid", "x", "y")), strict=True
        )
    }
    means: dict[str, float] = model.stats["mean"]
    stds: dict[str, float] = model.stats["std"]
    last_alert = dict(
        conn.execute(
            "SELECT moteid, max(window_start) FROM alerts GROUP BY moteid"
        ).fetchall()
    )
    faulty = conn.execute(FAULTY_IN, (start - alerting.STREAK, end)).fetchall()
    ends = [
        end_key
        for end_key in alerting.streak_ends(faulty)
        if end_key[1] >= start and end_key in by_window
    ]
    for moteid, window in outside_cooldown(ends, last_alert):
        row = by_window[(moteid, window)]
        deviating = {}
        for name, mean_val in means.items():
            val, std_val = row[name], stds[name]
            if val is None or not std_val:
                continue
            z = (val - mean_val) / std_val
            if abs(z) >= settings.alert_deviation_z:
                deviating[name] = {"value": round(val, 3), "z": round(z, 1)}
        x, y = loc_by_mote[moteid]
        payload = {
            "moteid": moteid,
            "location": {"x": x, "y": y},
            "window_start": window.isoformat(),
            "window_end": (window + features.WINDOW).isoformat(),
            "fault_score": round(row["fault_score"], 4),
            "deviating_features": deviating,
            "model_version": model.version,
        }
        conn.execute(
            INSERT_ALERT, (moteid, window, payload["fault_score"], Jsonb(payload))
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
