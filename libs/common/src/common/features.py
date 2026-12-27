from datetime import timedelta

import duckdb
import numpy as np

from common import quality, tables
from common.config import settings
from common.tables import Table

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


def load_mote_locs() -> Table:
    with duckdb.connect() as con:
        return con.read_csv(
            str(settings.data_dir / "mote_locs.txt"),
            sep=" ",
            header=False,
            columns={"moteid": "BIGINT", "x": "DOUBLE", "y": "DOUBLE"},
        ).fetchnumpy()


def build(readings: Table, locs: Table) -> Table:
    with duckdb.connect() as con:
        con.register("readings", readings)
        con.register("locs", locs)
        return con.sql(
            """
            WITH windows AS (
                SELECT
                    moteid,
                    time_bucket($window, event_ts) AS window_start,
                    avg(temperature) AS temp_mean,
                    coalesce(stddev_samp(temperature), 0) AS temp_std,
                    max(temperature) - min(temperature) AS temp_range,
                    avg(humidity) AS hum_mean,
                    avg(voltage) AS volt_mean,
                    count(*) AS n_readings
                FROM readings
                GROUP BY ALL
            ),
            plausible AS (
                FROM windows
                WHERE temp_mean BETWEEN $min_temp AND $max_temp
                QUALIFY abs(
                    temp_mean - median(temp_mean) OVER (PARTITION BY window_start)
                ) <= $spread
            ),
            nearest AS (
                SELECT w.moteid, w.window_start, nb.temp_mean, nb.hum_mean
                FROM windows w
                JOIN plausible nb
                  ON nb.window_start = w.window_start AND nb.moteid <> w.moteid
                JOIN locs here ON here.moteid = w.moteid
                JOIN locs there ON there.moteid = nb.moteid
                QUALIFY row_number() OVER (
                    PARTITION BY w.moteid, w.window_start
                    ORDER BY sqrt((here.x - there.x) ** 2 + (here.y - there.y) ** 2),
                             nb.moteid
                ) <= $neighbours
            ),
            neighbours AS (
                SELECT
                    moteid,
                    window_start,
                    median(temp_mean) AS nb_temp,
                    median(hum_mean) AS nb_hum
                FROM nearest
                GROUP BY ALL
            )
            SELECT
                windows.*,
                if(
                    lag(window_start) OVER mote = window_start - $window,
                    temp_mean - lag(temp_mean) OVER mote,
                    NULL
                ) AS temp_delta,
                temp_mean - nb_temp AS temp_diff_nb,
                hum_mean - nb_hum AS hum_diff_nb
            FROM windows
            LEFT JOIN neighbours USING (moteid, window_start)
            WINDOW mote AS (PARTITION BY moteid ORDER BY window_start)
            ORDER BY moteid, window_start
            """,
            params={
                "window": WINDOW,
                "min_temp": quality.MIN_PLAUSIBLE_TEMP,
                "max_temp": quality.MAX_PLAUSIBLE_TEMP,
                "spread": MAX_NEIGHBOUR_SPREAD,
                "neighbours": K_NEIGHBOURS,
            },
        ).fetchnumpy()


def model_input(windows: Table) -> np.ndarray:
    return np.column_stack([tables.to_float(windows[name]) for name in MODEL_FEATURES])
