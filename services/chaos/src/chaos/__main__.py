import argparse

import psycopg
from psycopg.rows import class_row

from chaos.checks import INJECTED, WHOLE_SYSTEM
from chaos.evidence import InjectedLine

parser = argparse.ArgumentParser()
parser.add_argument("session")
parser.add_argument(
    "cases",
    nargs="*",
    choices=[*WHOLE_SYSTEM, *INJECTED],
    help="default: baseline and every scenario logged in the session",
)
args = parser.parse_args()
with psycopg.connect(autocommit=True) as conn:
    truth = (
        conn.cursor(row_factory=class_row(InjectedLine))
        .execute(
            t"""SELECT scenario, kind, moteid, event_ts, msg_id, logged_at, original
                FROM truth_log WHERE session_id = {args.session}"""
        )
        .fetchall()
    )
    logged = {row.scenario for row in truth}
    print("| case | pass | detail |\n|---|---|---|")
    for case in args.cases or ["baseline", *sorted(logged & INJECTED.keys())]:
        if case in WHOLE_SYSTEM:
            passed, detail = WHOLE_SYSTEM[case](conn, args.session)
        elif case in logged:
            rows = [row for row in truth if row.scenario == case]
            passed, detail = INJECTED[case](conn, rows)
        else:
            passed, detail = False, "nothing was injected in this session"
        print(f"| {case} | {'PASS' if passed else 'FAIL'} | {detail} |")
