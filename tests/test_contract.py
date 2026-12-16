from collections import Counter
from datetime import datetime, timedelta

import pyarrow as pa
import pytest

from common.contract import apply_quality, parse_line

VALID = "2004-03-17 00:00:11.203233 51724 40 23.5556 32.4751 128.8 2.48502"


def test_valid_line_parses():
    reading, reason = parse_line(VALID)
    assert reading and reason is None
    assert reading["moteid"] == 40 and reading["temperature"] == 23.5556


def test_light_is_optional():
    reading, reason = parse_line(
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
    reading, got = parse_line(line)
    assert got == reason
    assert (reading is None) == (reason is not None)


def mote(
    moteid: int,
    n: int,
    temperature: float | list[float],
    epochs: list[int] | None = None,
) -> pa.Table:
    """n readings every 31 s from 2004-03-01 00:00 (under 2 full hours for n <= 232)."""
    start = datetime(2004, 3, 1)
    temps = (
        [float(temperature)] * n
        if isinstance(temperature, int | float)
        else [float(t) for t in temperature]
    )
    return pa.table(
        {
            "moteid": pa.array([moteid] * n, type=pa.int64()),
            "epoch": pa.array(
                epochs if epochs is not None else list(range(n)), type=pa.int64()
            ),
            "event_ts": pa.array(
                [start + timedelta(seconds=31 * i) for i in range(n)],
                type=pa.timestamp("us"),
            ),
            "temperature": pa.array(temps, type=pa.float64()),
            "humidity": pa.array([40.0] * n, type=pa.float64()),
            "voltage": pa.array([2.6] * n, type=pa.float64()),
        }
    )


def test_quality_rules_first_failing_rule_decides():
    healthy_temps = [20 + 0.01 * i for i in range(232)]
    healthy_temps[100] = 70.0
    healthy_epochs = list(range(232))
    healthy_epochs[150] = 149
    healthy = mote(1, 232, healthy_temps, healthy_epochs)
    stuck = mote(2, 232, 20.0)
    sparse = mote(3, 5, [20.0, 20.5, 21.0, 21.5, 22.0])

    judged = apply_quality(pa.concat_tables([healthy, stuck, sparse]))
    rows = judged.to_pylist()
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
    assert parse_line(line) == (None, "R3:invalid_timestamp")
