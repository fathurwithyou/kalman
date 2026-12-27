from collections import Counter
from datetime import datetime, timedelta

import numpy as np
import pytest

from common import contract, quality
from common.tables import Table

VALID = "2004-03-17 00:00:11.203233 51724 40 23.5556 32.4751 128.8 2.48502"


def test_valid_line_parses():
    reading, reason = contract.parse_line(VALID)
    assert reading and reason is None
    assert reading["moteid"] == 40 and reading["temperature"] == 23.5556


def test_light_is_optional():
    reading, reason = contract.parse_line(
        "2004-03-17 00:00:11.203233 51724 40 23.5556 32.4751  2.48502"
    )
    assert reading and reason is None and reading["light"] is None


@pytest.mark.parametrize(
    ("line", "reason"),
    [
        ("2004-03-17 00:00:11.203233 51724 40 23.5556", "R1:field_count=5"),
        (
            "2004-03-17 00:00:11.203233 51724 40 23.5556  128.8 2.48502",
            "R1:missing=humidity",
        ),
        (
            "2004-13-45 00:00:11.203233 51724 40 23.5556 32.4751 128.8 2.48502",
            "R3:invalid_timestamp",
        ),
        (
            "2005-03-17 00:00:11.203233 51724 40 23.5556 32.4751 128.8 2.48502",
            "R3:outside_period",
        ),
        (
            "2004-03-17 00:00:11.203233 51724 99 23.5556 32.4751 128.8 2.48502",
            "R2:moteid_out_of_range",
        ),
        (
            "2004-03-17 00:00:11.203233 51724 40 NaN? 32.4751 128.8 2.48502",
            "R4:non_numeric=temperature",
        ),
        ("2004-03-17 00:00:11.203233 51724 40 122.153 -3.91 128.8 2.48502", None),
        (
            "2004-03-17 00:00:11.203233 51724 40 23.5556 32.4751 128.8 18.0",
            "R4:out_of_range=voltage",
        ),
    ],
)
def test_contract_violations_carry_their_rule(line, reason):
    reading, got = contract.parse_line(line)
    assert got == reason
    assert (reading is None) == (reason is not None)


def mote(
    moteid: int,
    n: int,
    temperature: float | list[float],
    epochs: list[int] | None = None,
) -> Table:
    start = datetime(2004, 3, 1)
    temps = (
        [float(temperature)] * n
        if isinstance(temperature, int | float)
        else [float(t) for t in temperature]
    )
    return {
        "moteid": np.full(n, moteid, dtype=np.int64),
        "epoch": np.array(
            epochs if epochs is not None else list(range(n)), dtype=np.int64
        ),
        "event_ts": np.array(
            [start + timedelta(seconds=31 * i) for i in range(n)],
            dtype="datetime64[us]",
        ),
        "temperature": np.array(temps, dtype=np.float64),
        "humidity": np.full(n, 40.0, dtype=np.float64),
        "voltage": np.full(n, 2.6, dtype=np.float64),
    }


def test_quality_rules_first_failing_rule_decides():
    healthy_temps = [20 + 0.01 * i for i in range(232)]
    healthy_temps[100] = 70.0
    healthy_epochs = list(range(232))
    healthy_epochs[150] = 149
    healthy = mote(1, 232, healthy_temps, healthy_epochs)
    stuck = mote(2, 232, 20.0)
    sparse = mote(3, 5, [20.0, 20.5, 21.0, 21.5, 22.0])

    motes = (healthy, stuck, sparse)
    judged = quality.judge({k: np.concatenate([m[k] for m in motes]) for k in healthy})
    columns = [v.tolist() for v in judged.values()]
    rows = [dict(zip(judged, row, strict=True)) for row in zip(*columns, strict=True)]
    by_mote = {m: [r for r in rows if r["moteid"] == m] for m in (1, 2, 3)}

    assert next(r["qc_reason"] for r in by_mote[1] if r["epoch"] == 100) == (
        "R5_temperature_plausible"
    )
    assert next(r["qc_reason"] for r in by_mote[1] if r["epoch"] == 101) == (
        "R11_temperature_jump"
    )
    assert dict(Counter(r["qc_status"] for r in by_mote[1])) == {
        "pass": 229,
        "quarantine": 2,
        "drop": 1,
    }
    assert [r["qc_status"] for r in by_mote[1] if r["epoch"] == 149] == [
        "pass",
        "drop",
    ]
    assert {r["qc_reason"] for r in by_mote[2]} == {"R9_stuck_value"}
    assert {r["qc_reason"] for r in by_mote[3]} == {"R10_hourly_completeness"}


def test_timestamp_with_utc_offset_is_rejected_not_raised():
    line = VALID.replace("00:00:11.203233", "00:00:11+07:00")
    assert contract.parse_line(line) == (None, "R3:invalid_timestamp")


def test_values_the_database_would_reject_never_reach_it():
    reading, _ = contract.parse_line(VALID.replace("128.8", "1e-50"))
    assert reading and reading["light"] == 0.0
    assert contract.parse_line(VALID.replace("51724", "99999999999"))[1] == (
        "R4:out_of_range=epoch"
    )
