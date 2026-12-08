from datetime import datetime

import pandas as pd

from labsense import alerting, features
from labsense.config import settings
from labsense.scorer.alerts import outside_cooldown

T0 = datetime(2004, 3, 21, 10)


def window(k: int) -> datetime:
    return T0 + k * features.WINDOW


def scored(flags: dict[int, str]) -> pd.DataFrame:
    """One row per character: F faulty, o healthy, space not scored."""
    rows = [
        (m, window(k), c == "F")
        for m, line in flags.items()
        for k, c in enumerate(line)
        if c != " "
    ]
    return pd.DataFrame(rows, columns=["moteid", "window_start", "is_fault"])


def test_streak_needs_adjacent_faulty_windows_of_one_mote():
    s = scored({1: "FFFF", 2: "FFoF", 3: "FF F"})
    assert alerting.streak_ends(s) == [(1, window(2)), (1, window(3))]


def test_one_alert_per_mote_per_cooldown():
    per_cooldown = settings.alert_cooldown // features.WINDOW
    ends = [(1, window(0)), (2, window(0)), (1, window(1)), (1, window(per_cooldown))]
    assert outside_cooldown(ends, {2: window(-1)}) == [
        (1, window(0)),
        (1, window(per_cooldown)),
    ]
