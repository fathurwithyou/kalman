from collections.abc import Iterable
from datetime import datetime, timedelta

from common.config import settings


def floor(ts: datetime, step: timedelta) -> datetime:
    return ts - (ts - datetime.min) % step


def closed_until(newest: Iterable[datetime], step: timedelta) -> datetime | None:
    slowest = min(newest, default=None)
    return floor(slowest - settings.lateness, step) if slowest else None
