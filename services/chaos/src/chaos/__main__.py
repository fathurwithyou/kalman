import argparse

import psycopg
import pyarrow as pa
import pyarrow.compute as pc

from chaos.checks import CHECKS

TRUTH_SCHEMA = pa.schema(
    [
        ("scenario", pa.string()),
        ("kind", pa.string()),
        ("moteid", pa.int64()),
        ("event_ts", pa.timestamp("us")),
        ("msg_id", pa.string()),
        ("logged_at", pa.timestamp("us", tz="UTC")),
        ("original", pa.string()),
    ]
)

parser = argparse.ArgumentParser()
parser.add_argument("session")
parser.add_argument(
    "cases",
    nargs="*",
    help=f"any of {', '.join(CHECKS)}; default: baseline + logged scenarios",
)
args = parser.parse_args()
with psycopg.connect(autocommit=True) as conn:
    rows = conn.execute(
        """SELECT scenario, kind, moteid, event_ts, msg_id, logged_at, original
           FROM truth_log WHERE session_id = %s""",
        (args.session,),
    ).fetchall()
    if rows:
        cols = list(zip(*rows, strict=True))
        truth = pa.Table.from_arrays(
            [pa.array(c, type=f.type) for c, f in zip(cols, TRUTH_SCHEMA, strict=True)],
            schema=TRUTH_SCHEMA,
        )
    else:
        truth = TRUTH_SCHEMA.empty_table()
    scenarios = set(truth["scenario"].to_pylist())
    cases = args.cases or ["baseline", *sorted(scenarios & set(CHECKS))]
    print("| case | pass | detail |\n|---|---|---|")
    for case in cases:
        subset = truth.filter(pc.field("scenario") == case)
        passed, detail = CHECKS[case](conn, subset, args.session)
        print(f"| {case} | {'PASS' if passed else 'FAIL'} | {detail} |")
