kubectl -n labsense exec deployment/chaos -- python -m chaos 88235538 baseline
| case | pass | detail |
|---|---|---|
| baseline | PASS | sent=33434 archived=33434 stored(readings+dlq)=33434 lag=0.0 windows_with_features=5502/5502 model_served=True |
