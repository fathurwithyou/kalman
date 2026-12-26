from collections.abc import Iterable
from datetime import datetime

from common import features
from common.config import settings

STREAK = features.WINDOW * settings.alert_consecutive


def streak_ends(
    faulty_windows: Iterable[tuple[int, datetime]],
) -> list[tuple[int, datetime]]:
    """(moteid, window_start) closing `alert_consecutive` adjacent faulty windows.

    Oldest first. A window absent from `faulty_windows` breaks the streak.
    """
    faulty = set(faulty_windows)
    back = [k * features.WINDOW for k in range(settings.alert_consecutive)]
    ends = [(m, w) for m, w in faulty if all((m, w - d) in faulty for d in back)]
    return sorted(ends, key=lambda end: (end[1], end[0]))
