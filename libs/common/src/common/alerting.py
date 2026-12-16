from datetime import datetime

from common import features
from common.config import settings
from common.contract import Table

STREAK = features.WINDOW * settings.alert_consecutive


def streak_ends(scored: Table) -> list[tuple[int, datetime]]:
    """(moteid, window_start) closing `alert_consecutive` adjacent faulty windows.

    Oldest first. A window absent from `scored` breaks the streak.
    """
    faulty = {
        (int(m), w)
        for m, w, is_fault in zip(
            features.to_py(scored["moteid"]),
            features.to_py(scored["window_start"]),
            features.to_py(scored["is_fault"]),
            strict=True,
        )
        if is_fault
    }
    back = [k * features.WINDOW for k in range(settings.alert_consecutive)]
    ends = [(m, w) for m, w in faulty if all((m, w - d) in faulty for d in back)]
    return sorted(ends, key=lambda end: (end[1], end[0]))
