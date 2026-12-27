import random
from datetime import datetime, timedelta
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, PrivateAttr, ValidationError

from common.contract import FIELDS

MOTEID, TEMP = FIELDS.index("moteid"), FIELDS.index("temperature")

MUTATING = {"offset", "spike", "drift", "noise", "stop", "corrupt"}
CORRUPTIONS = {
    "missing_field": (FIELDS.index("humidity"), ""),
    "non_numeric": (TEMP, "NaN?"),
    "moteid_out_of_range": (MOTEID, "99"),
    "invalid_timestamp": (0, "2004-13-45"),
}


class Injection(BaseModel):
    kind: Literal[
        "offset",
        "spike",
        "drift",
        "noise",
        "stop",
        "corrupt",
        "duplicate",
        "late",
        "burst",
    ]
    target: list[int] | Literal["all"] = "all"
    magnitude: float = 0.0
    duration: timedelta = timedelta(hours=1)
    probability: float = 1.0
    seed: int = 0
    _start: datetime = datetime.max
    _rng: random.Random = PrivateAttr(default_factory=random.Random)
    _done: bool = False

    def arm(self, now: datetime) -> None:
        self._start, self._done = now, False
        self._rng.seed(self.seed)

    def active(self, ts: datetime) -> bool:
        return self._start <= ts and ts - self._start < self.duration

    def fire_once(self) -> bool:
        first, self._done = not self._done, True
        return first

    def late_delay(self, moteid: int | None) -> timedelta | None:
        if self.hits(moteid) and self._rng.random() < self.probability:
            return timedelta(minutes=self.magnitude * self._rng.random())
        return None

    def hits(self, moteid: int | None) -> bool:
        return self.target == "all" or moteid in self.target

    def apply(
        self, parts: list[str], ts: datetime, moteid: int | None
    ) -> list[str] | None:
        if not self.hits(moteid) or len(parts) != len(FIELDS):
            return parts
        if self.kind == "stop":
            return None
        if self._rng.random() >= self.probability:
            return parts
        if self.kind == "corrupt":
            position, value = CORRUPTIONS[self._rng.choice(sorted(CORRUPTIONS))]
        else:
            try:
                temp = float(parts[TEMP])
            except ValueError:
                return parts
            match self.kind:
                case "offset" | "spike":
                    temp += self.magnitude
                case "drift":
                    temp += self.magnitude * ((ts - self._start) / self.duration)
                case "noise":
                    temp += self._rng.gauss(0, self.magnitude)
            position, value = TEMP, f"{temp:.4f}"
        return [*parts[:position], value, *parts[position + 1 :]]


class Scenario(BaseModel):
    id: str = "unnamed"
    injections: list[Injection] = []


class ScenarioFile:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.current = Scenario()
        self.mtime: float | None = None

    def refresh(self, now: datetime | None) -> None:
        try:
            mtime = self.path.stat().st_mtime
            text = self.path.read_text()
        except FileNotFoundError:
            mtime, text = None, "{}"
        if mtime == self.mtime or now is None:
            return
        self.mtime = mtime
        try:
            scenario = Scenario.model_validate(yaml.safe_load(text))
        except (yaml.YAMLError, ValidationError) as exc:
            print(f"scenario file rejected, keeping the previous one: {exc}")
            return
        for injection in scenario.injections:
            injection.arm(now)
        self.current = scenario
        print(f"scenario {scenario.id} armed at data time {now}")
