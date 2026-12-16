from datetime import datetime

import pyarrow as pa

from chaos.checks import evidence_span, vanished
from common import alerting, features

T0 = datetime(2004, 3, 23, 0, 0)


def test_evidence_covers_the_last_window_that_can_alert():
    end = datetime(2004, 3, 23, 0, 44)
    _, hi = evidence_span(T0, end)
    last_alert_window = features.floor_dt(end + alerting.STREAK, features.WINDOW)
    assert last_alert_window + features.WINDOW <= hi


def test_alert_vanishes_only_when_its_streak_is_gone():
    windows = [T0 + k * features.WINDOW for k in range(3)]
    rows = [(1, w, True) for w in windows] + [(2, w, w != windows[0]) for w in windows]
    s = pa.table(
        {
            "moteid": pa.array([r[0] for r in rows], type=pa.int64()),
            "window_start": pa.array([r[1] for r in rows], type=pa.timestamp("us")),
            "is_fault": pa.array([r[2] for r in rows], type=pa.bool_()),
        }
    )
    alerts = [(m, windows[-1]) for m in (1, 2)]
    assert vanished(alerts, s) == alerts[1:]
