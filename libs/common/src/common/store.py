from collections.abc import Iterable
from datetime import datetime
from typing import Any

import numpy as np
import psycopg
from psycopg.abc import Query
from psycopg.rows import scalar_row
from psycopg.types.json import Jsonb

from common import features, quality, sharding, tables
from common.config import settings
from common.tables import Table

READINGS = [
    ("msg_id", "object"),
    ("moteid", "int64"),
    ("event_ts", "datetime64[us]"),
    ("epoch", "int64"),
    ("temperature", "float64"),
    ("humidity", "float64"),
    ("voltage", "float64"),
]


def scalar(conn: psycopg.Connection, query: Query) -> Any:
    return conn.cursor(row_factory=scalar_row).execute(query).fetchone()


def scalars(conn: psycopg.Connection, query: Query) -> list[Any]:
    return conn.cursor(row_factory=scalar_row).execute(query).fetchall()


def newest_per_partition(conn: psycopg.Connection) -> list[datetime]:
    return scalars(
        conn,
        t"""SELECT max(event_ts) FROM readings
            WHERE event_ts >
                (SELECT max(event_ts) FROM readings) - {settings.idle_partition}
            GROUP BY moteid % {sharding.PARTITIONS}""",
    )


def load_readings(
    conn: psycopg.Connection,
    start: datetime,
    end: datetime,
    statuses: Iterable[str],
    as_of: datetime | None = None,
    skip_flagged: bool = False,
) -> Table:
    found = conn.execute(
        t"""SELECT msg_id, moteid, event_ts, epoch, temperature, humidity, voltage
            FROM readings r
            WHERE event_ts >= {start} AND event_ts < {end}
              AND qc_status = ANY({list(statuses)})
              AND ingested_at <= coalesce({as_of}, now())
              AND NOT ({skip_flagged} AND EXISTS (
                  SELECT FROM predictions p
                  WHERE p.is_fault AND p.moteid = r.moteid
                    AND p.window_start =
                        date_bin({features.WINDOW}, r.event_ts, 'epoch')))
            ORDER BY moteid, event_ts"""
    ).fetchall()
    table = np.array(found, dtype=READINGS)
    return {name: table[name] for name, _ in READINGS}


def compute_features(conn: psycopg.Connection, start: datetime, end: datetime) -> Table:
    readings = load_readings(conn, start - features.WINDOW, end, quality.SERVING)
    windows = features.build(readings, features.load_mote_locs())
    return tables.where(windows, windows["window_start"] >= np.datetime64(start, "us"))


def save_features(conn: psycopg.Connection, windows: Table) -> None:
    conn.cursor().executemany(
        """INSERT INTO features (moteid, window_start, data) VALUES (%s, %s, %s)
           ON CONFLICT (moteid, window_start)
           DO UPDATE SET data = EXCLUDED.data, computed_at = now()""",
        [
            (moteid, window, Jsonb(dict(zip(features.FEATURES, values, strict=True))))
            for moteid, window, *values in tables.rows(
                windows, "moteid", "window_start", *features.FEATURES
            )
        ],
    )
