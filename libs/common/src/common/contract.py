from datetime import datetime
from typing import Annotated

from annotated_types import Interval
from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    Field,
    NaiveDatetime,
    ValidationError,
)

FIELDS = (
    "date",
    "time",
    "epoch",
    "moteid",
    "temperature",
    "humidity",
    "light",
    "voltage",
)
OPTIONAL = {"light"}
PERIOD = (datetime(2004, 2, 28), datetime(2004, 3, 24))
RANGES = {
    "moteid": Interval(ge=1, le=54),
    "temperature": Interval(ge=-40.0, le=125.0),
    "humidity": Interval(ge=-10.0, le=110.0),
    "light": Interval(ge=0.0, le=2000.0),
    "voltage": Interval(ge=0.0, le=3.6),
}

Storable = AfterValidator(lambda v: v if abs(v) >= 1e-37 else 0.0)
Number = BeforeValidator(float)


class Reading(BaseModel):
    event_ts: Annotated[
        NaiveDatetime,
        BeforeValidator(datetime.fromisoformat),
        Field(ge=PERIOD[0], lt=PERIOD[1]),
    ]
    moteid: Annotated[int, BeforeValidator(int), RANGES["moteid"]]
    epoch: Annotated[int, BeforeValidator(int), Field(ge=0, lt=2**31)]
    temperature: Annotated[float, Number, RANGES["temperature"], Storable]
    humidity: Annotated[float, Number, RANGES["humidity"], Storable]
    light: Annotated[float, Number, RANGES["light"], Storable] | None
    voltage: Annotated[float, Number, RANGES["voltage"], Storable]


def parse_line(line: str) -> tuple[dict | None, str | None]:
    parts = line.rstrip("\n").split(" ")
    if len(parts) != len(FIELDS):
        return None, f"R1:field_count={len(parts)}"
    raw = {name: value or None for name, value in zip(FIELDS, parts, strict=True)}
    if missing := [f for f in FIELDS if raw[f] is None and f not in OPTIONAL]:
        return None, f"R1:missing={','.join(missing)}"
    try:
        reading = Reading.model_validate(
            raw | {"event_ts": f"{raw['date']} {raw['time']}"}
        )
        return reading.model_dump(), None
    except ValidationError as exc:
        error = exc.errors()[0]
    match error["loc"][0], error["type"]:
        case "event_ts", "greater_than_equal" | "less_than":
            return None, "R3:outside_period"
        case "event_ts", _:
            return None, "R3:invalid_timestamp"
        case "moteid" | "epoch", "value_error":
            return None, "R4:non_numeric=moteid_or_epoch"
        case "moteid", _:
            return None, "R2:moteid_out_of_range"
        case field, "value_error":
            return None, f"R4:non_numeric={field}"
        case field, _:
            return None, f"R4:out_of_range={field}"
