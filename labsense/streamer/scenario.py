import random
from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel, PrivateAttr

from labsense.contract import FIELDS

MOTEID, TEMP, HUMIDITY = (
    FIELDS.index(f) for f in ("moteid", "temperature", "humidity")
)


MUTATING = {"offset", "spike", "drift", "noise", "global_drift", "stop", "corrupt"}
CORRUPTIONS = {
    "missing_field": (HUMIDITY, ""),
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
        "global_drift",
        "stop",
        "corrupt",
        "duplicate",
        "late",
        "burst",
    ]
    target: list[int] | Literal["all"] = "all"
    magnitude: float = 0.0
    start_after: timedelta = timedelta(0)
    duration: timedelta = timedelta(hours=1)
    probability: float = 1.0
    seed: int = 0
    _start: datetime = PrivateAttr(default=datetime.max)
    _rng: random.Random = PrivateAttr(default_factory=random.Random)
    _done: bool = PrivateAttr(default=False)

    def arm(self, now: datetime) -> None:
        self._start, self._done = now + self.start_after, False
        self._rng.seed(self.seed)

    def active(self, ts: datetime | None) -> bool:
        return ts is not None and self._start <= ts and ts - self._start < self.duration

    def fire_once(self) -> bool:
        """True on the first call after arming, for one-shot kinds such as duplicate."""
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
        """The line's fields after this injection; None when it is suppressed."""
        if not self.hits(moteid):
            return parts
        if self.kind == "stop":
            return None
        out = list(parts)
        if self.kind == "corrupt":
            if self._rng.random() < self.probability:
                position, value = CORRUPTIONS[self._rng.choice(sorted(CORRUPTIONS))]
                out[position] = value
            return out
        try:
            temp = float(out[TEMP])
        except ValueError:
            return out
        match self.kind:
            case "offset":
                temp += self.magnitude
            case "spike" if self._rng.random() < self.probability:
                temp += self.magnitude
            case "drift" | "global_drift":
                temp += self.magnitude * ((ts - self._start) / self.duration)
            case "noise":
                temp += self._rng.gauss(0, self.magnitude)
        out[TEMP] = f"{temp:.4f}"
        return out


class Scenario(BaseModel):
    id: str = "unnamed"
    injections: list[Injection] = []
