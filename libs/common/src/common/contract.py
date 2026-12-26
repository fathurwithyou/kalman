from datetime import datetime

import duckdb
import numpy as np

Table = dict[str, np.ndarray]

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
LOW_VOLTAGE = 2.4  # battery dying: every reading above 60 C happens below it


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


def apply_quality(readings: Table) -> Table:
    """Readings with qc_status / qc_reason; the first failing rule decides.

    Pass at least one hour before the judged range: run- and hour-based rules need it.
    """
    if len(readings["moteid"]) == 0:
        return {
            **readings,
            "qc_status": np.array([], dtype=object),
            "qc_reason": np.array([], dtype=object),
        }

    min_hourly = 0.2 * EXPECTED_PER_HOUR
    lo_temp, hi_temp = PLAUSIBLE_TEMPERATURE
    with duckdb.connect() as con:
        con.register("readings_in", readings)
        return con.sql(
            f"""
            WITH ordered AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY moteid, epoch ORDER BY event_ts
                    ) AS _epoch_rn,
                    LAG(temperature) OVER (
                        PARTITION BY moteid ORDER BY event_ts
                    ) AS _prev_temp,
                    LAG(event_ts) OVER (
                        PARTITION BY moteid ORDER BY event_ts
                    ) AS _prev_ts,
                    COUNT(*) OVER (
                        PARTITION BY moteid, date_trunc('hour', event_ts)
                    ) AS _hour_cnt
                FROM readings_in
            ),
            runs AS (
                SELECT
                    *,
                    SUM(
                        CASE
                            WHEN _prev_temp IS NULL OR temperature <> _prev_temp
                            THEN 1 ELSE 0
                        END
                    ) OVER (
                        PARTITION BY moteid ORDER BY event_ts
                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    ) AS _run_id
                FROM ordered
            ),
            checked AS (
                SELECT
                    *,
                    MAX(event_ts) OVER (PARTITION BY moteid, _run_id)
                        - MIN(event_ts) OVER (PARTITION BY moteid, _run_id)
                        AS _stuck_dur
                FROM runs
            ),
            judged AS (
                SELECT
                    * EXCLUDE (
                        _epoch_rn, _prev_temp, _prev_ts, _hour_cnt, _run_id, _stuck_dur
                    ),
                    CASE
                        WHEN _epoch_rn > 1 THEN 'R8_duplicate_epoch'
                        WHEN NOT (temperature BETWEEN {lo_temp} AND {hi_temp})
                            THEN 'R5_temperature_plausible'
                        WHEN NOT (humidity BETWEEN 0.0 AND 100.0)
                            THEN 'R6_humidity_plausible'
                        WHEN voltage < {LOW_VOLTAGE} THEN 'R7_voltage_plausible'
                        WHEN _stuck_dur >= INTERVAL '30 minutes' THEN 'R9_stuck_value'
                        WHEN _hour_cnt < {min_hourly} THEN 'R10_hourly_completeness'
                        WHEN ABS(temperature - _prev_temp) > 10.0
                             AND (event_ts - _prev_ts) <= INTERVAL '2 minutes'
                            THEN 'R11_temperature_jump'
                    END AS qc_reason
                FROM checked
            )
            SELECT
                *,
                CASE
                    WHEN qc_reason IS NULL THEN 'pass'
                    WHEN qc_reason = 'R8_duplicate_epoch' THEN 'drop'
                    ELSE 'quarantine'
                END AS qc_status
            FROM judged
            ORDER BY moteid, event_ts
            """
        ).fetchnumpy()
