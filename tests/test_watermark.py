from datetime import datetime, timedelta

from common import features, watermark
from common.config import settings


def test_the_slowest_partition_decides_what_is_closed():
    slowest = datetime(2004, 3, 17, 12, 7) + settings.lateness
    newest = [slowest + timedelta(hours=1), slowest]
    closed = watermark.closed_until(newest, features.WINDOW)
    assert closed == datetime(2004, 3, 17, 12, 5)


def test_nothing_is_closed_before_the_first_reading():
    assert watermark.closed_until([], features.WINDOW) is None
