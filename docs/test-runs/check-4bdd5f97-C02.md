kubectl -n labsense exec deployment/chaos -- python -m chaos 4bdd5f97 baseline C02
| case | pass | detail |
|---|---|---|
| baseline | PASS | sent=8624 archived=8624 stored(readings+dlq)=8624 lag=0.0 windows_with_features=1197/1197 model_served=True |
| C02 | PASS | targets=[48] first_alert=2004-03-21 18:05:00 others=[13, 23, 34] caused_by_case=[] precision=0.17 faulty_before=[4, 6, 16, 19, 21, 24, 35, 37, 38, 46, 51] |
c02_truth_rows=41
