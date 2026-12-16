# LabSense

Detects faulty sensors in the Intel Berkeley Research Lab dataset (54 motes, 28 Feb – 23 Mar 2004)
by replaying it as a live stream through a local MLOps loop:

```mermaid
flowchart LR
    A[streamer<br/>60× replay] --> B[NATS] --> C[ingest<br/>contract + gate]
    C --> D[(Parquet)]
    C --> E[(PostgreSQL)]
    E --> F[pipeline<br/>PSI + KS drift]
    F -->|retrain| T[training<br/>canary gate] --> G[MLflow alias]
    G --> H[scorer] --> I[webhook<br/>alerts]
    G --> J[serving]
    H -->|predictions| E
```

The loop closes through PostgreSQL: ingest keeps adding features, the flow tests them for drift and
retrains when they moved, and the promoted `production` alias reaches both the scorer and the serving
API. Batch analytics (quality gate, 5-minute feature aggregation, and split ingestion) run in-process
on **DuckDB + NumPy** (zero pandas or PyArrow in application code) to match the single-node workload without
distributed compute overhead. The services are open source; Terraform itself is BSL-licensed.

## Deliverables

- [Architecture Decision Records (ADR)](docs/adr.md)
- [Laporan (PDF)](docs/report/main.pdf) — sumber LaTeX di [`docs/report/`](docs/report/main.tex)
- [Naskah Video Demo](docs/demo-script.md)

## Requirements

Docker (15 GB free disk), [k3d](https://k3d.io/) 5.x, `kubectl`, `terraform` 1.6+, `make`, `openssl`.
No Python packages are installed on the host: every Python command runs in a container.

## Data

The dataset is not shipped. Put `dataset.zip` from the course LMS at the repository root, then:

```bash
unzip -o dataset.zip -d data/raw
python3 scripts/split.py data/raw/data_shared.txt data/splits
```

The splits are event-time ordered and never overlap: `train` (28 Feb – 9 Mar) fits the first model and
the drift reference, `val` (10–13 Mar) picks the threshold, `canary` (14–16 Mar) runs the F1 gate, and
`stream` (17–23 Mar) is the only split the streamer replays.

## Quick start

```bash
make up
```

This applies `infra/cluster` (k3d cluster with Traefik on `localhost:8080`, one image per service
plus MLflow, built and imported), generates `k8s/secrets.env` with random passwords if missing, applies `infra/app` (the
manifests in `k8s/`), and waits for the `init` Job and every workload. `init` creates the S3 bucket and
JetStream streams, then trains and promotes the first model. Terraform state is local and git-ignored.

After changing `pyproject.toml`, refresh the lock file with `make lock` (runs in a container).

| Interface | Address |
|---|---|
| Grafana dashboard | http://grafana.localhost:8080 (admin / `GF_SECURITY_ADMIN_PASSWORD` in `k8s/secrets.env`) |
| MLflow experiments and registry | http://mlflow.localhost:8080 |
| Prefect (`pipeline` flow) | http://prefect.localhost:8080 |
| Prometheus | http://prometheus.localhost:8080 |
| Serving API (`/predict`, `/healthz`, `/metrics`) | http://serve.localhost:8080/docs |
| Webhook (alerts and notifications) | http://webhook.localhost:8080/received |

## Usage

```bash
make stream                 # replay at 60× real time, prints the session_id and seed
make inject CASE=C01        # +4 °C on mote 29, applied without a restart
make session                # session_id, seed and start point of recent sessions
make check SESSION=<id>     # pass/fail table: baseline plus every scenario of that session
make check SESSION=<id> CASES=C10
make c11                    # failing flow → webhook notified → rerun → identical row counts
make clear                  # disarm the scenario
make stop                   # stop the streamer
make down                   # delete the cluster and every volume
```

A session replays exactly with `python -m streamer --replay <session_id>`. Every injected
change lands in `truth_log`, which is what `chaos` uses to decide whether a case passes.
C01–C10 are YAML scenarios that reload without a restart; C11 is an orchestrator-level failure.

```bash
curl -s "http://webhook.localhost:8080/received?kind=alert"    # fault alerts
curl -s "http://webhook.localhost:8080/received?kind=notify"   # pipeline failures
```

`POST /predict` takes a batch of windows and returns one fault score each. All six feature fields must
be present; pass `null` for an unknown value, since the gradient-boosting model handles NaN.

```bash
curl -s -X POST http://serve.localhost:8080/predict -H 'content-type: application/json' -d '[
  {"moteid": 29, "window_start": "2004-03-18T10:00:00Z",
   "values": {"temp_std": 0.4, "temp_range": 1.1, "temp_delta": 4.2,
              "temp_diff_nb": 4.0, "hum_diff_nb": 0.5, "volt_mean": 2.6}}]'
```

## Scaling

Every service starts as one replica, so a demo laptop pays for a single copy of each pod. The
six-partition sharding stays in place (`moteid % 6`): with one replica it owns all partitions, and
raising a count spreads them without ever reordering a sensor.

```bash
make deploy TF_ARGS="-var 'partitioned_replicas={validator=3,loader=3,scorer=2}'"
```

A later `make deploy` without the variable returns to one replica, so keep lasting values in
`infra/app/terraform.tfvars`. `serve` is the exception: it is a Deployment behind a CPU-based HPA
(`minReplicas=1`, `maxReplicas=4`), because requests are stateless.

## Configuration

- `k8s/config.env` → ConfigMap (`LABSENSE_*` plus `PG*`, `MLFLOW_*`, `PREFECT_*`); `k8s/secrets.env`
  → Secret, generated from `k8s/secrets.env.example` and never committed.
- [`config.py`](libs/common/src/common/config.py) lists every `LABSENSE_*` variable and its default.
- Contract thresholds are not runtime-configurable: they live in [`contract.py`](libs/common/src/common/contract.py)
  and change through code review.

Generated ConfigMap and Secret names carry a content hash, so `make deploy` restarts the pods that use
a changed value.

## Layout

```
libs/common/ alerting, config, contract, features, registry, sharding: shared definitions
services/    streamer/ ingest/ pipeline/ training/ scorer/ serving/ webhook/ chaos/:
             one uv workspace package and image each (pyproject.toml, Dockerfile, src/)
scenarios/   chaos cases C01–C10 (YAML, reloaded without a restart)
infra/       Terraform: cluster/ (k3d, images) and app/ (applies k8s/)
k8s/         Kustomize manifests, schema.sql, config.env, monitoring/
data/        mote_locs.txt; splits are generated by scripts/split.py and not committed
tests/       contract, feature, alerting, sharding and scenario tests
```

Any service may depend on `common`; a service is its own Deployment or Job and imports no
other service, except `pipeline`, which calls `training.retrain`.

## Development

```bash
make test    # pytest in the uv container
make lint    # ruff format --check, ruff check, ty check
```

GitLab CI runs `lint`, `test` (with `uv sync --locked`) and builds one image per service plus MLflow.
