import pandas as pd
import pytest

from labsense.contract import apply_quality, parse_line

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


def mote(moteid: int, n: int, temperature) -> pd.DataFrame:
    """n readings every 31 s from 2004-03-01 00:00 (under 2 full hours for n <= 232)."""
    return pd.DataFrame(
        {
            "moteid": moteid,
            "epoch": range(n),
            "event_ts": pd.date_range("2004-03-01", periods=n, freq="31s"),
            "temperature": temperature,
            "humidity": 40.0,
            "voltage": 2.6,
        }
    )


def test_quality_rules_first_failing_rule_decides():
    healthy = mote(1, 232, [20 + 0.01 * i for i in range(232)])
    healthy.loc[100, "temperature"] = 70.0
    healthy.loc[150, "epoch"] = 149
    stuck = mote(2, 232, 20.0)
    sparse = mote(3, 5, [20.0, 20.5, 21.0, 21.5, 22.0])

    judged = apply_quality(pd.concat([healthy, stuck, sparse])).set_index(
        ["moteid", "epoch"]
    )

    assert judged.loc[(1, 100), "qc_reason"] == "R5_temperature_plausible"
    assert judged.loc[(1, 101), "qc_reason"] == "R11_temperature_jump"
    assert judged.loc[1, "qc_status"].value_counts().to_dict() == {
        "pass": 229,
        "quarantine": 2,
        "drop": 1,
    }
    assert judged.loc[(1, 149), "qc_status"].tolist() == ["pass", "drop"]
    assert set(judged.loc[2, "qc_reason"]) == {"R9_stuck_value"}
    assert set(judged.loc[3, "qc_reason"]) == {"R10_hourly_completeness"}


def test_timestamp_with_utc_offset_is_rejected_not_raised():
    line = VALID.replace("00:00:11.203233", "00:00:11+07:00")
    assert parse_line(line) == (None, "R3:invalid_timestamp")
