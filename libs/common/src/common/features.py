import json
import math
from datetime import datetime, timedelta

import duckdb
import numpy as np
import psycopg
import pyarrow as pa
import pyarrow.compute as pc

from common.config import settings
from common.contract import PLAUSIBLE_TEMPERATURE

WINDOW = timedelta(minutes=5)
K_NEIGHBOURS = 5
MAX_NEIGHBOUR_SPREAD = 15.0
FEATURES = [
    "temp_mean",
    "temp_std",
    "temp_range",
    "hum_mean",
    "volt_mean",
    "n_readings",
    "temp_delta",
    "temp_diff_nb",
    "hum_diff_nb",
]
MODEL_FEATURES = [
    "moteid",
    "temp_diff_nb",
    "hum_diff_nb",
    "temp_std",
    "temp_range",
    "temp_delta",
    "volt_mean",
]
SERVING_STATUSES = ("pending", "pass", "quarantine")
TRAINING_STATUSES = ("pass",)

READINGS_SCHEMA = pa.schema(
    [
        ("msg_id", pa.string()),
        ("moteid", pa.int64()),
        ("event_ts", pa.timestamp("us")),
        ("epoch", pa.int64()),
        ("temperature", pa.float64()),
        ("humidity", pa.float64()),
        ("voltage", pa.float64()),
    ]
)

FEATURES_SCHEMA = pa.schema(
    [
        ("moteid", pa.int64()),
        ("window_start", pa.timestamp("us")),
        ("temp_mean", pa.float64()),
        ("temp_std", pa.float64()),
        ("temp_range", pa.float64()),
        ("hum_mean", pa.float64()),
        ("volt_mean", pa.float64()),
        ("n_readings", pa.int64()),
        ("temp_delta", pa.float64()),
        ("temp_diff_nb", pa.float64()),
        ("hum_diff_nb", pa.float64()),
    ]
)


def floor_dt(dt: datetime, step: timedelta) -> datetime:
    """Floor a datetime to a multiple of `step` since the Unix epoch."""
    epoch = datetime(1970, 1, 1, tzinfo=dt.tzinfo)
    seconds = int(step.total_seconds())
    floored = int((dt - epoch).total_seconds()) // seconds * seconds
    return epoch + timedelta(seconds=floored)


def load_mote_locs() -> pa.Table:
    """Load mote coordinates sorted by moteid as a PyArrow table."""
    path = str(settings.data_dir / "mote_locs.txt")
    with duckdb.connect() as con:
        return con.sql(
            """
            SELECT CAST(moteid AS BIGINT) AS moteid,
                   CAST(x AS DOUBLE) AS x,
                   CAST(y AS DOUBLE) AS y
            FROM read_csv(
                ?,
                delim=' ',
                header=false,
                columns={'moteid': 'BIGINT', 'x': 'DOUBLE', 'y': 'DOUBLE'}
            )
            ORDER BY moteid
            """,
            params=[path],
        ).to_arrow_table()


def build(readings: pa.Table, locs: pa.Table) -> pa.Table:
    """One row per (moteid, window_start), from the given readings only.

    Callers choose the readings, so they control point-in-time correctness.
    """
    if readings.num_rows == 0:
        return FEATURES_SCHEMA.empty_table()

    lo_temp, hi_temp = PLAUSIBLE_TEMPERATURE
    window_mins = int(WINDOW.total_seconds() // 60)
    with duckdb.connect() as con:
        con.register("readings_in", readings)
        con.register("locs_in", locs)
        return con.sql(
            f"""
            WITH base AS (
                SELECT
                    CAST(moteid AS BIGINT) AS moteid,
                    time_bucket(
                        INTERVAL '{window_mins} minutes',
                        CAST(event_ts AS TIMESTAMP)
                    ) AS window_start,
                    AVG(CAST(temperature AS DOUBLE)) AS temp_mean,
                    COALESCE(STDDEV_SAMP(CAST(temperature AS DOUBLE)), 0.0) AS temp_std,
                    MAX(CAST(temperature AS DOUBLE))
                        - MIN(CAST(temperature AS DOUBLE)) AS temp_range,
                    AVG(CAST(humidity AS DOUBLE)) AS hum_mean,
                    AVG(CAST(voltage AS DOUBLE)) AS volt_mean,
                    CAST(COUNT(*) AS BIGINT) AS n_readings
                FROM readings_in
                GROUP BY moteid, window_start
            ),
            with_delta AS (
                SELECT
                    *,
                    CASE
                        WHEN LAG(window_start) OVER (
                            PARTITION BY moteid ORDER BY window_start
                        ) = window_start - INTERVAL '{window_mins} minutes'
                        THEN temp_mean - LAG(temp_mean) OVER (
                            PARTITION BY moteid ORDER BY window_start
                        )
                        ELSE NULL
                    END AS temp_delta
                FROM base
            ),
            with_room AS (
                SELECT
                    *,
                    (temp_mean BETWEEN {lo_temp} AND {hi_temp}) AS plausible,
                    MEDIAN(
                        CASE
                            WHEN temp_mean BETWEEN {lo_temp} AND {hi_temp}
                            THEN temp_mean
                        END
                    ) OVER (PARTITION BY window_start) AS room_median
                FROM with_delta
            ),
            with_ref AS (
                SELECT
                    *,
                    (
                        plausible
                        AND room_median IS NOT NULL
                        AND ABS(temp_mean - room_median) <= {MAX_NEIGHBOUR_SPREAD}
                    ) AS is_ref
                FROM with_room
            ),
            pairs AS (
                SELECT
                    a.moteid,
                    b.moteid AS nb_moteid,
                    SQRT(POWER(a.x - b.x, 2) + POWER(a.y - b.y, 2)) AS dist
                FROM locs_in a
                JOIN locs_in b ON a.moteid <> b.moteid
            ),
            nb_ranked AS (
                SELECT
                    w.moteid,
                    w.window_start,
                    nb.temp_mean AS nb_temp,
                    nb.hum_mean AS nb_hum,
                    ROW_NUMBER() OVER (
                        PARTITION BY w.moteid, w.window_start
                        ORDER BY p.dist, p.nb_moteid
                    ) AS rk
                FROM with_ref w
                JOIN pairs p ON p.moteid = w.moteid
                JOIN with_ref nb
                  ON nb.window_start = w.window_start
                 AND nb.moteid = p.nb_moteid
                 AND nb.is_ref
            ),
            nb_medians AS (
                SELECT
                    moteid,
                    window_start,
                    MEDIAN(nb_temp) AS nb_temp_med,
                    MEDIAN(nb_hum) AS nb_hum_med
                FROM nb_ranked
                WHERE rk <= {K_NEIGHBOURS}
                GROUP BY moteid, window_start
            )
            SELECT
                w.moteid,
                w.window_start,
                w.temp_mean,
                w.temp_std,
                w.temp_range,
                w.hum_mean,
                w.volt_mean,
                w.n_readings,
                w.temp_delta,
                w.temp_mean - nm.nb_temp_med AS temp_diff_nb,
                w.hum_mean - nm.nb_hum_med AS hum_diff_nb
            FROM with_ref w
            LEFT JOIN nb_medians nm
              ON nm.moteid = w.moteid AND nm.window_start = w.window_start
            ORDER BY w.moteid, w.window_start
            """
        ).to_arrow_table()


def load_readings(
    conn: psycopg.Connection,
    start: datetime,
    end: datetime,
    statuses: tuple[str, ...],
    as_of: datetime | None = None,
) -> pa.Table:
    """Readings with event_ts in [start, end) already ingested at `as_of`."""
    cur = conn.execute(
        """SELECT msg_id, moteid, event_ts, epoch, temperature, humidity, voltage
           FROM readings
           WHERE event_ts >= %s AND event_ts < %s AND qc_status = ANY(%s)
             AND ingested_at <= coalesce(%s, now())""",
        (start, end, list(statuses), as_of),
    )
    rows = cur.fetchall()
    if not rows:
        return READINGS_SCHEMA.empty_table()
    cols = list(zip(*rows, strict=True))
    return pa.Table.from_arrays(
        [pa.array(c, type=f.type) for c, f in zip(cols, READINGS_SCHEMA, strict=True)],
        schema=READINGS_SCHEMA,
    )


def compute(
    conn: psycopg.Connection,
    start: datetime,
    end: datetime,
    statuses: tuple[str, ...] = SERVING_STATUSES,
    as_of: datetime | None = None,
) -> pa.Table:
    """Features for windows starting in [start, end).

    Reads one extra window back for temp_delta.
    """
    readings = load_readings(conn, start - WINDOW, end, statuses, as_of)
    if readings.num_rows == 0:
        return FEATURES_SCHEMA.empty_table()
    f = build(readings, load_mote_locs())
    return f.filter(pc.field("window_start") >= start)


def upsert(conn: psycopg.Connection, f: pa.Table) -> None:
    if f.num_rows == 0:
        return
    moteids = f["moteid"].to_pylist()
    windows = f["window_start"].to_pylist()
    feat_cols = {name: f[name].to_pylist() for name in FEATURES}
    rows = [
        (
            int(moteids[i]),
            windows[i],
            json.dumps(
                {
                    name: None
                    if (v := feat_cols[name][i]) is None
                    or (isinstance(v, float) and math.isnan(v))
                    else v
                    for name in FEATURES
                }
            ),
        )
        for i in range(f.num_rows)
    ]
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO features (moteid, window_start, data) VALUES (%s, %s, %s)
               ON CONFLICT (moteid, window_start)
               DO UPDATE SET data = EXCLUDED.data, computed_at = now()""",
            rows,
        )


def model_input(f: pa.Table) -> np.ndarray:
    """MODEL_FEATURES as a float64 matrix with moteid at column 0 (categorical)."""
    if f.num_rows == 0:
        return np.empty((0, len(MODEL_FEATURES)), dtype=np.float64)
    cols = [
        f[name].cast(pa.float64()).to_numpy(zero_copy_only=False)
        for name in MODEL_FEATURES
    ]
    return np.column_stack(cols)
