import json
from datetime import datetime

import httpx
import pandas as pd
import psycopg
from prometheus_client import Counter

from labsense import alerting, features
from labsense.config import settings
from labsense.registry import ProductionModel

SCORES_IN = """
    SELECT moteid, window_start, is_fault FROM predictions
    WHERE window_start >= %s AND window_start < %s"""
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
    scored: pd.DataFrame,
    model: ProductionModel,
    locs: pd.DataFrame,
) -> None:
    """Store an alert per fault streak closing in [start, end), unless cooling down."""
    by_window = scored.set_index(["moteid", "window_start"])
    mean, std = pd.Series(model.stats["mean"]), pd.Series(model.stats["std"])
    last_alert = dict(
        conn.execute(
            "SELECT moteid, max(window_start) FROM alerts GROUP BY moteid"
        ).fetchall()
    )
    # Reach back so a streak that closes early in the range is complete.
    cur = conn.execute(SCORES_IN, (start - alerting.STREAK, end))
    stored = pd.DataFrame(
        cur.fetchall(), columns=["moteid", "window_start", "is_fault"]
    )
    # `scored` holds only this replica's motes; other shards queue their own.
    ends = [
        end
        for end in alerting.streak_ends(stored)
        if end[1] >= start and end in by_window.index
    ]
    for moteid, window in outside_cooldown(ends, last_alert):
        row = by_window.loc[(moteid, window)]
        z = (row[mean.index].astype(float) - mean) / std
        payload = {
            "moteid": moteid,
            "location": {
                "x": float(locs.at[moteid, "x"]),
                "y": float(locs.at[moteid, "y"]),
            },
            "window_start": window.isoformat(),
            "window_end": (window + features.WINDOW).isoformat(),
            "fault_score": round(float(row["fault_score"]), 4),
            "deviating_features": {
                name: {
                    "value": round(float(row[name]), 3),
                    "z": round(float(z[name]), 1),
                }
                for name in z[z.abs() >= settings.alert_deviation_z].index
            },
            "model_version": model.version,
        }
        conn.execute(
            INSERT_ALERT, (moteid, window, payload["fault_score"], json.dumps(payload))
        )


def deliver(conn: psycopg.Connection) -> None:
    """Send every undelivered alert; failures stay in the outbox for the next poll."""
    # Row locks until commit: another replica skips what this one is sending.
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
