import argparse

import psycopg
from psycopg.rows import namedtuple_row

from chaos.checks import CHECKS, Truth

parser = argparse.ArgumentParser()
parser.add_argument("session")
parser.add_argument(
    "cases",
    nargs="*",
    help=f"any of {', '.join(CHECKS)}; default: baseline + logged scenarios",
)
args = parser.parse_args()
with psycopg.connect(autocommit=True) as conn:
    with conn.cursor(row_factory=namedtuple_row) as cur:
        truth: Truth = cur.execute(
            """SELECT scenario, kind, moteid, event_ts, msg_id, logged_at, original
               FROM truth_log WHERE session_id = %s""",
            (args.session,),
        ).fetchall()
    scenarios = {row.scenario for row in truth}
    cases = args.cases or ["baseline", *sorted(scenarios & set(CHECKS))]
    print("| case | pass | detail |\n|---|---|---|")
    for case in cases:
        subset = [row for row in truth if row.scenario == case]
        passed, detail = CHECKS[case](conn, subset, args.session)
        print(f"| {case} | {'PASS' if passed else 'FAIL'} | {detail} |")
