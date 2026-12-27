import asyncio
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, cast

import pytest
import yaml

from common import contract
from streamer import replay
from streamer.publisher import Publisher, event_meta
from streamer.scenario import CORRUPTIONS, MUTATING, Injection, Scenario, ScenarioFile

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
    assert offset.active(TS) and not offset.active(TS + timedelta(hours=1))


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
    reading, reason = contract.parse_line(" ".join(corrupted))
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


@pytest.mark.parametrize("kind", sorted(MUTATING - {"stop"}))
def test_lines_the_fault_does_not_hit_pass_unchanged(kind):
    parts = fields_of_line()
    assert armed(kind=kind, magnitude=5.0, probability=0.0).apply(parts, TS, 1) == parts
    short = parts[:3]
    assert armed(kind=kind, magnitude=5.0).apply(short, TS, None) == short


def test_event_meta_survives_any_line():
    assert event_meta("") == (None, None)
    assert event_meta("2004-03-17") == (None, None)
    assert event_meta(LINE.replace(" 12 ", " \u00b2 ")) == (TS, None)


def test_a_rewritten_scenario_file_arms_again_and_a_broken_one_is_ignored(tmp_path):
    scenarios = ScenarioFile(tmp_path / "scenario.yaml")
    scenarios.refresh(TS)
    assert scenarios.current.injections == []
    scenarios.path.write_text("{id: C08, injections: [{kind: duplicate}]}")
    scenarios.refresh(TS)
    assert scenarios.current.id == "C08" and scenarios.current.injections[0].active(TS)
    scenarios.mtime = 0.0
    scenarios.path.write_text("{id: bad, injections: [{kind: nonsense}]}")
    scenarios.refresh(TS)
    assert scenarios.current.id == "C08"
    scenarios.path.unlink()
    scenarios.refresh(TS)
    assert scenarios.current.injections == []


def test_late_line_keeps_its_original_and_leaves_after_its_delay():
    emitted = []

    class Recorder(Publisher):
        async def publish(self, line):
            self.sent += 1
            return str(self.sent)

        async def emit(self, original, injected, kinds, scenario):
            emitted.append((original, injected, kinds))
            await super().emit(original, injected, kinds, scenario)

        async def flush(self):
            pass

    publisher = Recorder(cast(Any, None), cast(Any, None), "s")
    session = replay.Replay(publisher, speedup=1e9)
    offset = armed(kind="offset", target=[12], magnitude=4.0)
    late = armed(kind="late", target=[12], magnitude=1.0)
    session.scenarios.current = Scenario(id="C09")
    session.scenarios.current.injections = [offset, late]
    after = LINE.replace("00:00:11", "00:05:11").replace(" 12 ", " 13 ")
    asyncio.run(session.run([LINE + "\n", after + "\n"], asyncio.Event()))
    assert [(e[0], e[2]) for e in emitted] == [(LINE, ["offset", "late"]), (after, [])]
    assert "27.5556" in emitted[0][1]
    assert publisher.truth[0][3] == "offset+late" and len(publisher.truth) == 1
