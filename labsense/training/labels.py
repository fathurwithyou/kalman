import numpy as np
import pandas as pd

from labsense import features
from labsense.config import settings

NATURAL_FAULT_TEMP = 60.0
MIN_FAULT_DELTA = 2.0
INJECTIONS = ("offset", "spike", "drift", "global_shift", "global_noise")


def labelled_windows(
    readings: pd.DataFrame, seed: int, locs: pd.DataFrame
) -> tuple[pd.DataFrame, pd.Series]:
    """Inject synthetic faults and room changes, then build window features and labels.

    A window is faulty if it holds an injected fault of at least MIN_FAULT_DELTA,
    or natural battery death.
    """
    rng = np.random.default_rng(seed)
    r = readings.reset_index(drop=True).astype({"temperature": "float64"})
    first, last = r["event_ts"].min(), r["event_ts"].max() - pd.Timedelta(hours=6)
    faulty = pd.Series(False, index=r.index)
    for kind in rng.choice(INJECTIONS, size=settings.fault_events):
        start = first + (last - first) * rng.random()
        duration = pd.Timedelta(hours=rng.uniform(1, 6))
        span = r["event_ts"].between(start, start + duration)
        sensor = span & r["moteid"].eq(rng.choice(r["moteid"].unique()))
        match kind:
            case "global_shift":
                delta = pd.Series(rng.uniform(2, 8), index=r.index[span])
            case "global_noise":
                delta = pd.Series(rng.normal(0, 0.5, span.sum()), index=r.index[span])
            case "offset":
                delta = pd.Series(
                    rng.choice([-1, 1]) * rng.uniform(2, 8), index=r.index[sensor]
                )
            case "spike":
                hit = sensor & (rng.random(len(r)) < 0.2)
                delta = pd.Series(rng.uniform(10, 40, hit.sum()), index=r.index[hit])
            case "drift":
                delta = (
                    rng.uniform(4, 10) * (r.loc[sensor, "event_ts"] - start) / duration
                )
            case _:
                raise ValueError(f"unknown injection kind {kind!r}")
        r.loc[delta.index, "temperature"] += delta
        if not kind.startswith("global"):
            faulty[delta.index[delta.abs() >= MIN_FAULT_DELTA]] = True

    f = features.build(r, locs)
    bad = r.loc[faulty, ["moteid"]].assign(
        window_start=r.loc[faulty, "event_ts"].dt.floor(features.WINDOW)
    )
    f = f.merge(
        bad.drop_duplicates().assign(injected=True),
        how="left",
        on=["moteid", "window_start"],
    )
    return f, (f["injected"].eq(True) | f["temp_mean"].gt(NATURAL_FAULT_TEMP)).astype(
        int
    )
