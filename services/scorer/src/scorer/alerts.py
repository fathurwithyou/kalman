from collections.abc import Iterable
from datetime import datetime

from common import features, streaks, tables
from common.config import settings
from common.registry import ProductionModel
from common.tables import Table


def outside_cooldown(
    ends: list[tuple[int, datetime]], last_alert: dict[int, datetime]
) -> list[tuple[int, datetime]]:
    last, due = dict(last_alert), []
    for moteid, window in ends:
        if moteid not in last or window - last[moteid] >= settings.alert_cooldown:
            last[moteid] = window
            due.append((moteid, window))
    return due


def deviations(window: dict, stats: dict[str, dict[str, float]]) -> dict[str, dict]:
    scores = {
        name: (window[name] - mean) / stats["std"][name]
        for name, mean in stats["mean"].items()
        if window[name] is not None and stats["std"][name]
    }
    return {
        name: {"value": round(window[name], 3), "z": round(z, 1)}
        for name, z in scores.items()
        if abs(z) >= settings.alert_deviation_z
    }


def payloads(
    scored: Table,
    faulty: Iterable[tuple[int, datetime]],
    last_alert: dict[int, datetime],
    model: ProductionModel,
    locations: Table,
) -> list[dict]:
    windows = {
        (row["moteid"], row["window_start"]): row
        for values in tables.rows(scored, *scored)
        for row in [dict(zip(scored, values, strict=True))]
    }
    places = {m: {"x": x, "y": y} for m, x, y in tables.rows(locations, *locations)}
    ends = [end for end in streaks.ends(faulty) if end in windows]
    return [
        {
            "moteid": moteid,
            "location": places[moteid],
            "window_start": window.isoformat(),
            "window_end": (window + features.WINDOW).isoformat(),
            "fault_score": round(windows[moteid, window]["fault_score"], 4),
            "deviating_features": deviations(windows[moteid, window], model.stats),
            "model_version": model.version,
        }
        for moteid, window in outside_cooldown(ends, last_alert)
    ]
