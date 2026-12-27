from datetime import datetime

import numpy as np

from chaos.evidence import vanished, widened_span
from common import features, streaks, watermark

T0 = datetime(2004, 3, 23, 0, 0)


def test_evidence_covers_the_last_window_that_can_alert():
    end = datetime(2004, 3, 23, 0, 44)
    _, hi = widened_span(T0, end)
    last_alert_window = watermark.floor(end + streaks.LENGTH, features.WINDOW)
    assert last_alert_window + features.WINDOW <= hi


def test_alert_vanishes_only_when_its_streak_is_gone():
    windows = [T0 + k * features.WINDOW for k in range(3)]
    rows = [(1, w, True) for w in windows] + [(2, w, w != windows[0]) for w in windows]
    scored = {
        "moteid": np.array([r[0] for r in rows], dtype=np.int64),
        "window_start": np.array([r[1] for r in rows], dtype="datetime64[us]"),
        "is_fault": np.array([r[2] for r in rows], dtype=bool),
    }
    alerts = [(m, windows[-1]) for m in (1, 2)]
    assert vanished(alerts, scored) == alerts[1:]
