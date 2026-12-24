make check SESSION=- CASES=C11
make[1]: Entering directory '/mnt/c/Documents/a_semester_7/x-ops/tubes-2/kalman'
kubectl -n labsense exec deployment/chaos -- python -m chaos - C11
| case | pass | detail |
|---|---|---|
| C11 | PASS | failed_run=gabby-fennec:Failed notified=True rerun=Completed features 561->561 |
make[1]: Leaving directory '/mnt/c/Documents/a_semester_7/x-ops/tubes-2/kalman'
