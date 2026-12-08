from datetime import datetime

import pandas as pd

from labsense import features
from labsense.config import settings

STREAK = features.WINDOW * settings.alert_consecutive


def streak_ends(scored: pd.DataFrame) -> list[tuple[int, datetime]]:
    """(moteid, window_start) closing `alert_consecutive` adjacent faulty windows.

    Oldest first. A window absent from `scored` breaks the streak.
    """
    hits = scored[scored["is_fault"].astype(bool)]
    faulty = set(zip(hits["moteid"], hits["window_start"], strict=True))
    back = [k * features.WINDOW for k in range(settings.alert_consecutive)]
    ends = [(m, w) for m, w in faulty if all((m, w - d) in faulty for d in back)]
    return sorted(ends, key=lambda end: (end[1], end[0]))
