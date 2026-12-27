from collections.abc import Iterable
from datetime import datetime
from operator import itemgetter

from common import features
from common.config import settings

LENGTH = features.WINDOW * settings.alert_consecutive


def ends(
    faulty_windows: Iterable[tuple[int, datetime]],
) -> list[tuple[int, datetime]]:
    faulty = set(faulty_windows)
    return sorted(
        (
            (mote, window)
            for mote, window in faulty
            if all(
                (mote, window - k * features.WINDOW) in faulty
                for k in range(settings.alert_consecutive)
            )
        ),
        key=itemgetter(1, 0),
    )
