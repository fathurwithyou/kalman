import numpy as np

from common import features, tables
from common.config import settings
from common.tables import Table

NATURAL_FAULT_TEMP = 60.0
MIN_FAULT_DELTA = 2.0
INJECTIONS = ("offset", "spike", "drift", "global_shift", "global_noise")
HOUR_US = 3_600_000_000


def label_windows(
    readings: Table, seed: int, locs: Table, per_day: float | None = None
) -> tuple[Table, np.ndarray]:
    rng = np.random.default_rng(seed)
    moteid, event_ts = readings["moteid"], readings["event_ts"].astype("M8[us]")
    temperature = tables.to_float(readings["temperature"])
    faulty = np.zeros(len(moteid), dtype=bool)
    motes, now = np.unique(moteid), event_ts.astype(np.int64)
    first, last = int(now.min()), int(now.max()) - 6 * HOUR_US
    events = settings.fault_events
    if per_day is not None:
        events = max(1, round(len(np.unique(now // HOUR_US)) / 24 * per_day))

    for kind in rng.choice(INJECTIONS, size=events):
        onset = int(first + (last - first) * rng.random())
        duration = int(rng.uniform(1, 6) * HOUR_US)
        room = (now >= onset) & (now <= onset + duration)
        sensor = room & (moteid == rng.choice(motes))
        match kind:
            case "global_shift":
                hit, delta = room, rng.uniform(2, 8)
            case "global_noise":
                hit, delta = room, rng.normal(0, 0.5, room.sum())
            case "offset":
                hit, delta = sensor, rng.choice([-1, 1]) * rng.uniform(2, 8)
            case "spike":
                hit = sensor & (rng.random(len(sensor)) < 0.2)
                delta = rng.uniform(10, 40, hit.sum())
            case _:
                hit = sensor
                delta = rng.uniform(4, 10) * (now[hit] - onset) / duration
        temperature[hit] += delta
        if not kind.startswith("global"):
            faulty[hit] |= np.abs(delta) >= MIN_FAULT_DELTA

    windows = features.build(readings | {"temperature": temperature}, locs)
    starts = event_ts[faulty].astype(f"M8[{features.WINDOW.seconds}s]").astype("M8[us]")
    injected = set(zip(moteid[faulty].tolist(), starts.tolist(), strict=True))
    keys = tables.rows(windows, "moteid", "window_start")
    y = [key in injected for key in keys]
    return windows, (y | (windows["temp_mean"] > NATURAL_FAULT_TEMP)).astype(np.int64)
