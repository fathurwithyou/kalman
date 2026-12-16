import json
import math
from datetime import datetime, timedelta

import duckdb
import numpy as np
import psycopg

from common.config import settings
from common.contract import PLAUSIBLE_TEMPERATURE, Table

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

READINGS_DTYPES: dict[str, str] = {
    "msg_id": "object",
    "moteid": "int64",
    "event_ts": "datetime64[us]",
    "epoch": "int64",
    "temperature": "float64",
    "humidity": "float64",
    "voltage": "float64",
}

FEATURES_DTYPES: dict[str, str] = {
    "moteid": "int64",
    "window_start": "datetime64[us]",
    "temp_mean": "float64",
    "temp_std": "float64",
    "temp_range": "float64",
    "hum_mean": "float64",
    "volt_mean": "float64",
    "n_readings": "int64",
    "temp_delta": "float64",
    "temp_diff_nb": "float64",
    "hum_diff_nb": "float64",
}


def empty_table(dtypes: dict[str, str]) -> Table:
    return {k: np.empty(0, dtype=d) for k, d in dtypes.items()}


def nrows(t: Table) -> int:
    return len(next(iter(t.values()))) if t else 0


def filter_table(t: Table, mask: np.ndarray) -> Table:
    return {k: v[mask] for k, v in t.items()}


def concat_tables(tables: list[Table]) -> Table:
    keys = list(tables[0])
    out: Table = {}
    for k in keys:
        arrs = [t[k] for t in tables]
        if any(isinstance(a, np.ma.MaskedArray) for a in arrs):
            out[k] = np.ma.concatenate(arrs)
        else:
            out[k] = np.concatenate(arrs)
    return out


def to_py(arr: np.ndarray) -> list:
    return arr.tolist()


def to_float(arr: np.ndarray) -> np.ndarray:
    return np.ma.filled(arr, np.nan).astype(np.float64)


def floor_dt(dt: datetime, step: timedelta) -> datetime:
    """Floor a datetime to a multiple of `step` since the Unix epoch."""
    epoch = datetime(1970, 1, 1, tzinfo=dt.tzinfo)
    seconds = int(step.total_seconds())
    floored = int((dt - epoch).total_seconds()) // seconds * seconds
    return epoch + timedelta(seconds=floored)


def load_mote_locs() -> Table:
    """Load mote coordinates sorted by moteid as columnar NumPy arrays."""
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
        ).fetchnumpy()


def build(readings: Table, locs: Table) -> Table:
    """One row per (moteid, window_start), from the given readings only.

    Callers choose the readings, so they control point-in-time correctness.
    """
    if nrows(readings) == 0:
        return empty_table(FEATURES_DTYPES)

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
        ).fetchnumpy()


def load_readings(
    conn: psycopg.Connection,
    start: datetime,
    end: datetime,
    statuses: tuple[str, ...],
    as_of: datetime | None = None,
) -> Table:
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
        return empty_table(READINGS_DTYPES)
    cols = list(zip(*rows, strict=True))
    return {
        name: np.array(col, dtype=dtype)
        for (name, dtype), col in zip(READINGS_DTYPES.items(), cols, strict=True)
    }


def compute(
    conn: psycopg.Connection,
    start: datetime,
    end: datetime,
    statuses: tuple[str, ...] = SERVING_STATUSES,
    as_of: datetime | None = None,
) -> Table:
    """Features for windows starting in [start, end).

    Reads one extra window back for temp_delta.
    """
    readings = load_readings(conn, start - WINDOW, end, statuses, as_of)
    if nrows(readings) == 0:
        return empty_table(FEATURES_DTYPES)
    f = build(readings, load_mote_locs())
    return filter_table(f, f["window_start"] >= np.datetime64(start, "us"))


def upsert(conn: psycopg.Connection, f: Table) -> None:
    n = nrows(f)
    if n == 0:
        return
    moteids = to_py(f["moteid"])
    windows = to_py(f["window_start"])
    feat_cols = {name: to_py(f[name]) for name in FEATURES}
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
        for i in range(n)
    ]
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO features (moteid, window_start, data) VALUES (%s, %s, %s)
               ON CONFLICT (moteid, window_start)
               DO UPDATE SET data = EXCLUDED.data, computed_at = now()""",
            rows,
        )


def model_input(f: Table) -> np.ndarray:
    """MODEL_FEATURES as a float64 matrix with moteid at column 0 (categorical)."""
    if nrows(f) == 0:
        return np.empty((0, len(MODEL_FEATURES)), dtype=np.float64)
    return np.column_stack([to_float(f[name]) for name in MODEL_FEATURES])
