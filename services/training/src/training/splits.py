from datetime import datetime

import duckdb

from common import contract, quality
from common.config import settings
from common.tables import Table


def read(name: str, since: datetime | None = None) -> Table:
    with duckdb.connect() as con:
        readings = con.sql(
            """
            WITH lines AS (
                SELECT string_split(rtrim(line, chr(13)), ' ') AS p
                FROM read_csv(
                    $path,
                    delim=chr(0),
                    header=false,
                    quote='',
                    escape='',
                    columns={'line': 'VARCHAR'}
                )
                WHERE line >= $since
            ),
            parsed AS (
                SELECT
                    TRY_CAST(p[4] AS BIGINT) AS moteid,
                    CASE
                        WHEN contains(p[2], '+') OR contains(p[2], '-') THEN NULL
                        ELSE TRY_CAST(p[1] || ' ' || p[2] AS TIMESTAMP)
                    END AS event_ts,
                    TRY_CAST(p[3] AS BIGINT) AS epoch,
                    TRY_CAST(p[5] AS DOUBLE) AS temperature,
                    TRY_CAST(p[6] AS DOUBLE) AS humidity,
                    TRY_CAST(p[7] AS DOUBLE) AS light,
                    (p[7] = '') AS light_empty,
                    TRY_CAST(p[8] AS DOUBLE) AS voltage
                FROM lines
                WHERE len(p) = 8
            )
            SELECT moteid, event_ts, epoch, temperature, humidity, voltage
            FROM parsed
            WHERE event_ts >= $period_lo AND event_ts < $period_hi
              AND moteid BETWEEN $moteid_lo AND $moteid_hi
              AND epoch IS NOT NULL
              AND temperature BETWEEN $temperature_lo AND $temperature_hi
              AND humidity BETWEEN $humidity_lo AND $humidity_hi
              AND voltage BETWEEN $voltage_lo AND $voltage_hi
              AND (light_empty OR light BETWEEN $light_lo AND $light_hi)
            """,
            params={
                "path": str(settings.splits_dir / f"{name}.txt.gz"),
                "since": since.isoformat(sep=" ") if since else "",
                "period_lo": contract.PERIOD[0],
                "period_hi": contract.PERIOD[1],
                **{f"{field}_lo": r.ge for field, r in contract.RANGES.items()},
                **{f"{field}_hi": r.le for field, r in contract.RANGES.items()},
            },
        ).fetchnumpy()
    return quality.judge(readings)
