from typing import cast

import pandas as pd

from labsense import alerting, features
from labsense.chaos.checks import evidence_span, vanished

T0 = cast(pd.Timestamp, pd.Timestamp("2004-03-23 00:00"))


def test_evidence_covers_the_last_window_that_can_alert():
    end = cast(pd.Timestamp, pd.Timestamp("2004-03-23 00:44"))
    _, hi = evidence_span(T0, end)
    last_alert_window = (end + alerting.STREAK).floor(features.WINDOW)
    assert last_alert_window + features.WINDOW <= hi


def test_alert_vanishes_only_when_its_streak_is_gone():
    windows = [T0 + k * features.WINDOW for k in range(3)]
    rows = [(1, w, True) for w in windows] + [(2, w, w != windows[0]) for w in windows]
    s = pd.DataFrame(rows, columns=["moteid", "window_start", "is_fault"])
    alerts = [(m, windows[-1].to_pydatetime()) for m in (1, 2)]
    assert vanished(alerts, s) == alerts[1:]
