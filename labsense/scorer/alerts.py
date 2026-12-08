import json
from datetime import datetime

import httpx
import pandas as pd
import psycopg
from prometheus_client import Counter

from labsense import features
from labsense.config import settings
from labsense.registry import ProductionModel

STREAKS = """
    SELECT p.moteid, p.window_start FROM predictions p
    WHERE p.is_fault AND p.window_start >= %(start)s AND p.window_start < %(end)s
      AND (SELECT count(*) FROM predictions q
           WHERE q.moteid = p.moteid AND q.is_fault
             AND q.window_start > p.window_start - %(span)s
             AND q.window_start <= p.window_start) >= %(n)s
    ORDER BY p.window_start"""
INSERT_ALERT = """
    INSERT INTO alerts (moteid, window_start, fault_score, payload)
    VALUES (%s, %s, %s, %s)
    ON CONFLICT DO NOTHING"""
ALERTS = Counter("labsense_alerts_total", "Alerts delivered to the webhook", ["moteid"])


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
    n = settings.alert_consecutive
    streaks = conn.execute(
        STREAKS, {"start": start, "end": end, "n": n, "span": features.WINDOW * n}
    ).fetchall()
    for moteid, window in streaks:
        if (
            moteid in last_alert
            and window - last_alert[moteid] < settings.alert_cooldown
        ):
            continue
        last_alert[moteid] = window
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
    for moteid, window, payload in conn.execute(
        """SELECT moteid, window_start, payload FROM alerts
           WHERE NOT delivered ORDER BY window_start"""
    ).fetchall():
        try:
            httpx.post(
                f"{settings.webhook_url}/alert", json=payload, timeout=5
            ).raise_for_status()
        except httpx.HTTPError as exc:
            print(f"webhook unavailable, alert for mote {moteid} stays queued: {exc}")
            return
        conn.execute(
            """UPDATE alerts SET delivered = true
               WHERE moteid = %s AND window_start = %s""",
            (moteid, window),
        )
        ALERTS.labels(moteid).inc()
