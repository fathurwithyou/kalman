from datetime import datetime

import pyarrow as pa

from common import features
from common.config import settings

STREAK = features.WINDOW * settings.alert_consecutive


def streak_ends(scored: pa.Table) -> list[tuple[int, datetime]]:
    """(moteid, window_start) closing `alert_consecutive` adjacent faulty windows.

    Oldest first. A window absent from `scored` breaks the streak.
    """
    faulty = {
        (int(m), w)
        for m, w, is_fault in zip(
            scored["moteid"].to_pylist(),
            scored["window_start"].to_pylist(),
            scored["is_fault"].to_pylist(),
            strict=True,
        )
        if is_fault
    }
    back = [k * features.WINDOW for k in range(settings.alert_consecutive)]
    ends = [(m, w) for m, w in faulty if all((m, w - d) in faulty for d in back)]
    return sorted(ends, key=lambda end: (end[1], end[0]))
