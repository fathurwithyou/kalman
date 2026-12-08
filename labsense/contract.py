from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, cast

import pandas as pd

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
CONTRACT_RANGE = {
    "temperature": (-40.0, 125.0),
    "humidity": (-10.0, 110.0),
    "light": (0.0, 2000.0),
    "voltage": (0.0, 3.6),
}
EXPECTED_PER_HOUR = 3600 / 31
PLAUSIBLE_TEMPERATURE = (-10.0, 60.0)
LOW_VOLTAGE = 2.4


@dataclass(frozen=True)
class Rule:
    id: str
    decision: Literal["drop", "quarantine"]
    description: str
    check: Callable[[pd.DataFrame], pd.Series] | None = None


def _stuck_for(df: pd.DataFrame) -> pd.Series:
    """How long each reading's temperature has stayed unchanged on its mote."""
    run = df.groupby("moteid")["temperature"].diff().ne(0).cumsum()
    return df.groupby(run)["event_ts"].transform(lambda ts: ts.max() - ts.min())


RULES = [
    Rule(
        "R1_required_fields",
        "drop",
        "a required field is missing or the field count is wrong",
    ),
    Rule("R2_moteid_range", "drop", "moteid outside 1..54"),
    Rule("R3_timestamp", "drop", "timestamp unparseable or outside the dataset period"),
    Rule(
        "R4_contract_range",
        "drop",
        "value not numeric or outside the sensor hardware range",
    ),
    Rule(
        "R8_duplicate_epoch",
        "drop",
        "same mote and epoch already stored under another timestamp",
        lambda d: d.duplicated(["moteid", "epoch"], keep="first"),
    ),
    Rule(
        "R5_temperature_plausible",
        "quarantine",
        "temperature outside [-10, 60] C",
        lambda d: ~d["temperature"].between(*PLAUSIBLE_TEMPERATURE),
    ),
    Rule(
        "R6_humidity_plausible",
        "quarantine",
        "humidity outside [0, 100] %",
        lambda d: ~d["humidity"].between(0, 100),
    ),
    Rule(
        "R7_voltage_plausible",
        "quarantine",
        "voltage below 2.4 V: battery dying; "
        "every reading above 60 C in the data happens there",
        lambda d: d["voltage"].lt(LOW_VOLTAGE),
    ),
    Rule(
        "R9_stuck_value",
        "quarantine",
        "temperature unchanged for 30 min or more",
        lambda d: _stuck_for(d).ge(pd.Timedelta(minutes=30)),
    ),
    Rule(
        "R10_hourly_completeness",
        "quarantine",
        "sensor-hour holds under 20% of the ~116 expected readings",
        lambda d: (
            d.groupby(["moteid", d["event_ts"].dt.floor("h")])["event_ts"].transform(
                "size"
            )
            < 0.2 * EXPECTED_PER_HOUR
        ),
    ),
    Rule(
        "R11_temperature_jump",
        "quarantine",
        "temperature jumps more than 10 C within 2 min",
        lambda d: cast(
            pd.Series,
            d.groupby("moteid")["temperature"].diff().abs().gt(10)
            & d.groupby("moteid")["event_ts"].diff().le(pd.Timedelta(minutes=2)),
        ),
    ),
]


def parse_line(line: str) -> tuple[dict | None, str | None]:
    """Return (reading, None) for a contract-valid line, else (None, DLQ reason).

    Fields are separated by single spaces; an empty position means the value is missing.
    """
    parts = line.rstrip("\n").split(" ")
    if len(parts) != len(FIELDS):
        return None, f"R1:field_count={len(parts)}"
    raw = dict(zip(FIELDS, parts, strict=True))
    if missing := [f for f in FIELDS if not raw[f] and f not in OPTIONAL]:
        return None, f"R1:missing={','.join(missing)}"
    try:
        parsed = datetime.fromisoformat(f"{raw['date']} {raw['time']}")
    except ValueError:
        return None, "R3:invalid_timestamp"
    # An offset would make the comparison with PERIOD raise TypeError.
    if parsed.tzinfo:
        return None, "R3:invalid_timestamp"
    event_ts = parsed.replace(tzinfo=None)
    if not PERIOD[0] <= event_ts < PERIOD[1]:
        return None, "R3:outside_period"
    try:
        moteid, epoch = int(raw["moteid"]), int(raw["epoch"])
    except ValueError:
        return None, "R4:non_numeric=moteid_or_epoch"
    if not 1 <= moteid <= 54:
        return None, "R2:moteid_out_of_range"
    reading = {"event_ts": event_ts, "epoch": epoch, "moteid": moteid}
    for field, (lo, hi) in CONTRACT_RANGE.items():
        if not raw[field]:
            reading[field] = None
            continue
        try:
            value = float(raw[field])
        except ValueError:
            return None, f"R4:non_numeric={field}"
        if not lo <= value <= hi:
            return None, f"R4:out_of_range={field}"
        reading[field] = value
    return reading, None


def apply_quality(readings: pd.DataFrame) -> pd.DataFrame:
    """Readings with qc_status / qc_reason from the ordered RULES.

    Pass at least one hour before the judged range: run- and hour-based rules need it.
    """
    df = readings.sort_values(["moteid", "event_ts"]).reset_index(drop=True)
    df["qc_status"], df["qc_reason"] = "pass", None
    for rule in RULES:
        if rule.check is None:
            continue
        hit = rule.check(df) & df["qc_status"].eq("pass")
        df.loc[hit, ["qc_status", "qc_reason"]] = [rule.decision, rule.id]
    return df
