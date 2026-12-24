import duckdb
import numpy as np

from common import features
from common.config import settings
from common.contract import Table

NATURAL_FAULT_TEMP = 60.0
MIN_FAULT_DELTA = 2.0
INJECTIONS = ("offset", "spike", "drift", "global_shift", "global_noise")
HOUR_US = 3_600 * 1_000_000


def labelled_windows(
    readings: Table, seed: int, locs: Table, per_day: float | None = None
) -> tuple[Table, np.ndarray]:
    """Inject synthetic faults and room changes, then build window features and labels.

    A window is faulty if it holds an injected fault of at least MIN_FAULT_DELTA,
    or natural battery death.
    """
    rng = np.random.default_rng(seed)
    n = features.nrows(readings)
    moteid = readings["moteid"].astype(np.int64)
    event_ts_us = readings["event_ts"].astype("datetime64[us]").astype(np.int64)
    temperature = features.to_float(readings["temperature"]).copy()
    unique_motes = np.unique(moteid)
    first = int(event_ts_us.min())
    last = int(event_ts_us.max()) - 6 * HOUR_US
    faulty = np.zeros(n, dtype=bool)
    events = settings.fault_events
    if per_day is not None:  # offline evaluation: scale with the hours that hold data
        events = max(1, round(len(np.unique(event_ts_us // HOUR_US)) / 24 * per_day))

    for kind in rng.choice(INJECTIONS, size=events):
        start = int(first + (last - first) * rng.random())
        duration = int(rng.uniform(1, 6) * HOUR_US)
        span = (event_ts_us >= start) & (event_ts_us <= start + duration)
        sensor = span & (moteid == int(rng.choice(unique_motes)))
        match kind:
            case "global_shift":
                mask = span
                delta = np.full(int(mask.sum()), rng.uniform(2, 8), dtype=np.float64)
            case "global_noise":
                mask = span
                delta = rng.normal(0, 0.5, int(mask.sum()))
            case "offset":
                mask = sensor
                delta = np.full(
                    int(mask.sum()),
                    rng.choice([-1, 1]) * rng.uniform(2, 8),
                    dtype=np.float64,
                )
            case "spike":
                mask = sensor & (rng.random(n) < 0.2)
                delta = rng.uniform(10, 40, int(mask.sum()))
            case "drift":
                mask = sensor
                delta = rng.uniform(4, 10) * (event_ts_us[mask] - start) / duration
            case _:
                raise ValueError(f"unknown injection kind {kind!r}")
        temperature[mask] += delta
        if not kind.startswith("global"):
            idx = np.flatnonzero(mask)
            faulty[idx[np.abs(delta) >= MIN_FAULT_DELTA]] = True

    mutated: Table = {
        "moteid": moteid,
        "event_ts": readings["event_ts"],
        "temperature": temperature,
        "humidity": readings["humidity"],
        "voltage": readings["voltage"],
    }
    f = features.build(mutated, locs)

    bad_idx = np.flatnonzero(faulty)
    bad: Table = {
        "moteid": moteid[bad_idx],
        "event_ts": readings["event_ts"][bad_idx],
    }
    window_mins = int(features.WINDOW.total_seconds() // 60)
    with duckdb.connect() as con:
        con.register("feat_in", f)
        con.register("bad_in", bad)
        y_table = con.sql(
            f"""
            WITH bad_windows AS (
                SELECT DISTINCT
                    moteid,
                    time_bucket(INTERVAL '{window_mins} minutes', event_ts)
                        AS window_start
                FROM bad_in
            )
            SELECT
                CASE
                    WHEN b.moteid IS NOT NULL
                         OR f.temp_mean > {NATURAL_FAULT_TEMP}
                    THEN 1 ELSE 0
                END AS y
            FROM feat_in f
            LEFT JOIN bad_windows b
              ON b.moteid = f.moteid AND b.window_start = f.window_start
            ORDER BY f.moteid, f.window_start
            """
        ).fetchnumpy()
    return f, y_table["y"].astype(np.int64)
