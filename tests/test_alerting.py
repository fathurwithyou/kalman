from datetime import datetime

from common import alerting, features
from common.config import settings
from scorer.alerts import outside_cooldown

T0 = datetime(2004, 3, 21, 10)


def window(k: int) -> datetime:
    return T0 + k * features.WINDOW


def faulty(flags: dict[int, str]) -> list[tuple[int, datetime]]:
    """One window per character: F faulty, o healthy, space not scored."""
    return [
        (m, window(k))
        for m, line in flags.items()
        for k, c in enumerate(line)
        if c == "F"
    ]


def test_streak_needs_adjacent_faulty_windows_of_one_mote():
    windows = faulty({1: "FFFF", 2: "FFoF", 3: "FF F"})
    assert alerting.streak_ends(windows) == [(1, window(2)), (1, window(3))]


def test_one_alert_per_mote_per_cooldown():
    per_cooldown = settings.alert_cooldown // features.WINDOW
    ends = [(1, window(0)), (2, window(0)), (1, window(1)), (1, window(per_cooldown))]
    assert outside_cooldown(ends, {2: window(-1)}) == [
        (1, window(0)),
        (1, window(per_cooldown)),
    ]
