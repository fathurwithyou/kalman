import duckdb

from common.tables import Table

SERVING = ("pending", "pass", "quarantine")
TRAINING = ("pass",)
EVERY = (*SERVING, "drop")

EXPECTED_PER_HOUR = 3600 / 31
FEWEST_PER_HOUR = 0.2 * EXPECTED_PER_HOUR
MIN_PLAUSIBLE_TEMP, MAX_PLAUSIBLE_TEMP = -10.0, 60.0
LOW_VOLTAGE = 2.4


def judge(readings: Table) -> Table:
    with duckdb.connect() as con:
        con.register("readings", readings)
        return con.sql(
            """
            WITH previous AS (
                SELECT
                    *,
                    lag(temperature) OVER mote AS prev_temp,
                    lag(event_ts) OVER mote AS prev_ts
                FROM readings
                WINDOW mote AS (PARTITION BY moteid ORDER BY event_ts)
            ),
            runs AS (
                SELECT
                    *,
                    count(*) FILTER (
                        prev_temp IS NULL OR temperature <> prev_temp
                    ) OVER (
                        PARTITION BY moteid ORDER BY event_ts ROWS UNBOUNDED PRECEDING
                    ) AS run
                FROM previous
            ),
            judged AS (
                SELECT
                    * EXCLUDE (prev_temp, prev_ts, run),
                    CASE
                        WHEN row_number() OVER (
                            PARTITION BY moteid, epoch ORDER BY event_ts
                        ) > 1 THEN 'R8_duplicate_epoch'
                        WHEN temperature NOT BETWEEN $min_temp AND $max_temp
                            THEN 'R5_temperature_plausible'
                        WHEN humidity NOT BETWEEN 0 AND 100
                            THEN 'R6_humidity_plausible'
                        WHEN voltage < $low_voltage THEN 'R7_voltage_plausible'
                        WHEN max(event_ts) OVER same_value
                            - min(event_ts) OVER same_value >= INTERVAL '30 minutes'
                            THEN 'R9_stuck_value'
                        WHEN count(*) OVER (
                            PARTITION BY moteid, date_trunc('hour', event_ts)
                        ) < $fewest_per_hour THEN 'R10_hourly_completeness'
                        WHEN abs(temperature - prev_temp) > 10
                            AND event_ts - prev_ts <= INTERVAL '2 minutes'
                            THEN 'R11_temperature_jump'
                    END AS qc_reason
                FROM runs
                WINDOW same_value AS (PARTITION BY moteid, run)
            )
            SELECT
                *,
                CASE qc_reason
                    WHEN 'R8_duplicate_epoch' THEN 'drop'
                    ELSE if(qc_reason IS NULL, 'pass', 'quarantine')
                END AS qc_status
            FROM judged
            ORDER BY moteid, event_ts
            """,
            params={
                "min_temp": MIN_PLAUSIBLE_TEMP,
                "max_temp": MAX_PLAUSIBLE_TEMP,
                "low_voltage": LOW_VOLTAGE,
                "fewest_per_hour": FEWEST_PER_HOUR,
            },
        ).fetchnumpy()
