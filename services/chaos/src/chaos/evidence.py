from dataclasses import dataclass
from datetime import datetime

import numpy as np
import psycopg

from common import (
    contract,
    features,
    quality,
    registry,
    store,
    streaks,
    tables,
    watermark,
)
from common.config import settings
from common.tables import Table

Alert = tuple[int, datetime]


@dataclass(frozen=True)
class InjectedLine:
    scenario: str
    kind: str
    moteid: int | None
    event_ts: datetime
    msg_id: str | None
    logged_at: datetime
    original: str


Truth = list[InjectedLine]


def span(truth: Truth) -> tuple[datetime, datetime]:
    ts = [row.event_ts for row in truth]
    return watermark.floor(min(ts), features.WINDOW), max(ts)


def motes_of(alerts: list[Alert]) -> list[int]:
    return sorted({moteid for moteid, _ in alerts})


def alerts_in(
    conn: psycopg.Connection, start: datetime, end: datetime
) -> tuple[list[Alert], list[int]]:
    before = store.scalars(
        conn,
        t"""SELECT DISTINCT moteid FROM alerts
            WHERE window_start >= {start - 2 * settings.alert_cooldown}
              AND window_start < {start}
            ORDER BY moteid""",
    )
    rows = conn.execute(
        t"""SELECT moteid, window_start FROM alerts
            WHERE window_start >= {start}
              AND window_start <= {end + streaks.LENGTH}
              AND moteid <> ALL({before}::int[])"""
    ).fetchall()
    return rows, before


def widened_span(start: datetime, end: datetime) -> tuple[datetime, datetime]:
    return (
        start - streaks.LENGTH - features.WINDOW,
        end + streaks.LENGTH + features.WINDOW,
    )


def vanished(alerts: list[Alert], scored: Table) -> list[Alert]:
    faulty = tables.where(scored, scored["is_fault"])
    still_due = streaks.ends(tables.rows(faulty, "moteid", "window_start"))
    return [alert for alert in alerts if alert not in still_due]


def caused_by_case(
    conn: psycopg.Connection, truth: Truth, alerts: list[Alert]
) -> list[Alert]:
    if not alerts:
        return []
    start, end = span(truth)
    readings = store.load_readings(conn, *widened_span(start, end), quality.SERVING)
    keep = ~np.isin(readings["msg_id"], [row.msg_id for row in truth if row.msg_id])
    originals = [
        reading
        for row in truth
        if row.original and (reading := contract.parse_line(row.original)[0])
    ]
    untouched = {
        c: np.concatenate(
            [readings[c][keep], np.array([r[c] for r in originals], readings[c].dtype)]
        )
        for c in ("moteid", "event_ts", "temperature", "humidity", "voltage")
    }
    (version,) = store.scalars(
        conn,
        t"""SELECT model_version FROM predictions
            WHERE window_start >= {start} AND window_start <= {end + streaks.LENGTH}
            ORDER BY model_version::int DESC LIMIT 1""",
    )
    scored = registry.ProductionModel.load(version).score(
        features.build(untouched, features.load_mote_locs())
    )
    return vanished(alerts, scored)
