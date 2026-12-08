import argparse

import pandas as pd
import psycopg

from labsense.chaos.checks import CHECKS

parser = argparse.ArgumentParser()
parser.add_argument("session")
parser.add_argument(
    "cases",
    nargs="*",
    help=f"any of {', '.join(CHECKS)}; default: baseline + logged scenarios",
)
args = parser.parse_args()
with psycopg.connect(autocommit=True) as conn:
    cur = conn.execute(
        """SELECT scenario, kind, moteid, event_ts, msg_id, logged_at, original
           FROM truth_log WHERE session_id = %s""",
        (args.session,),
    )
    truth = pd.DataFrame(
        cur.fetchall(), columns=[c.name for c in cur.description or []]
    )
    cases = args.cases or ["baseline", *sorted(set(truth["scenario"]) & set(CHECKS))]
    print("| case | pass | detail |\n|---|---|---|")
    for case in cases:
        passed, detail = CHECKS[case](
            conn, truth[truth["scenario"] == case], args.session
        )
        print(f"| {case} | {'PASS' if passed else 'FAIL'} | {detail} |")
