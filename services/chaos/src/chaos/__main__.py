import argparse

import numpy as np
import psycopg

from chaos.checks import CHECKS
from common import features

TRUTH_DTYPES: dict[str, str] = {
    "scenario": "object",
    "kind": "object",
    "moteid": "object",
    "event_ts": "object",
    "msg_id": "object",
    "logged_at": "object",
    "original": "object",
}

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
        truth = {
            name: np.array(col, dtype=dtype)
            for (name, dtype), col in zip(TRUTH_DTYPES.items(), cols, strict=True)
        }
    else:
        truth = features.empty_table(TRUTH_DTYPES)
    scenarios = set(features.to_py(truth["scenario"]))
    cases = args.cases or ["baseline", *sorted(scenarios & set(CHECKS))]
    print("| case | pass | detail |\n|---|---|---|")
    for case in cases:
        subset = features.filter_table(truth, truth["scenario"] == case)
        passed, detail = CHECKS[case](conn, subset, args.session)
        print(f"| {case} | {'PASS' if passed else 'FAIL'} | {detail} |")
