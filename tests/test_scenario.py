from datetime import datetime, timedelta
from pathlib import Path

import pytest
import yaml

from labsense.contract import parse_line
from labsense.streamer.replay import event_meta
from labsense.streamer.scenario import CORRUPTIONS, Injection, Scenario

LINE = "2004-03-17 00:00:11.203233 51724 12 23.5556 32.4751 128.8 2.48502"
_ts, MOTE = event_meta(LINE)
assert _ts
TS: datetime = _ts


def fields_of_line() -> list[str]:
    return list[str](LINE.split(" "))


def armed(**fields) -> Injection:
    injection = Injection(**fields)
    injection.arm(TS)
    return injection


@pytest.mark.parametrize(
    "path", sorted(Path("scenarios").glob("*.yaml")), ids=lambda p: p.stem
)
def test_every_scenario_file_is_valid(path):
    scenario = Scenario.model_validate(yaml.safe_load(path.read_text()))
    assert scenario.id == path.stem and scenario.injections


def test_offset_hits_only_its_targets_and_its_time_window():
    offset = armed(
        kind="offset", target=[12], magnitude=4.0, duration=timedelta(hours=1)
    )
    parts = fields_of_line()
    shifted = offset.apply(parts, TS, MOTE)
    assert shifted and float(shifted[4]) == pytest.approx(27.5556)
    assert offset.apply(parts, TS, 13) == parts
    assert (
        offset.active(TS)
        and not offset.active(TS + timedelta(hours=1))
        and not offset.active(None)
    )


def test_drift_ramps_linearly_over_its_duration():
    drift = armed(kind="drift", magnitude=4.0, duration=timedelta(hours=2))
    halfway = TS + timedelta(hours=1)
    ramped = drift.apply(fields_of_line(), halfway, MOTE)
    assert ramped and float(ramped[4]) == pytest.approx(25.5556)


def test_stop_suppresses_the_message():
    assert armed(kind="stop", target=[12]).apply(fields_of_line(), TS, MOTE) is None


@pytest.mark.parametrize("seed", range(len(CORRUPTIONS) * 3))
def test_every_corruption_is_rejected_by_the_contract(seed):
    corrupt = armed(kind="corrupt", seed=seed)
    corrupted = corrupt.apply(fields_of_line(), TS, MOTE)
    assert corrupted
    reading, reason = parse_line(" ".join(corrupted))
    assert reading is None and reason


def test_duplicate_fires_once_per_arming():
    duplicate = armed(kind="duplicate", magnitude=10)
    assert [duplicate.fire_once(), duplicate.fire_once()] == [True, False]
    duplicate.arm(datetime(2004, 3, 18))
    assert duplicate.fire_once()


def test_injections_replay_identically_from_their_seed():
    first, second = (
        armed(kind="spike", magnitude=8.0, probability=0.3, seed=2) for _ in range(2)
    )
    parts = fields_of_line()
    assert [first.apply(parts, TS, MOTE) for _ in range(50)] == [
        second.apply(parts, TS, MOTE) for _ in range(50)
    ]
