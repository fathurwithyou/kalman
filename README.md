# LabSense

An automated DataOps–MLOps loop that detects faulty sensors in the Intel Berkeley Research Lab dataset
(54 motes, 28 February – 23 March 2004). The data is replayed as a live stream and pushed through a
set of stages: contract validation, 5-minute window features, a gated model promotion, window scoring
with webhook alerts, and drift detection that triggers retraining.

Everything runs on open-source software on a local Kubernetes cluster, started with a single command.

```mermaid
flowchart LR
    A[streamer<br/>60× replay] --> B[NATS JetStream]
    B --> C[ingest<br/>contract + quality gate]
    C --> D[(Parquet<br/>S3)]
    C --> E[(PostgreSQL<br/>readings, features)]
    E --> F[pipeline<br/>Prefect flow]
    F --> G[MLflow<br/>registry]
    G --> H[scorer]
    H --> I[webhook<br/>alerts]
    E --> J[serving<br/>FastAPI]
```

## Requirements

Docker (at least 15 GB free disk), [k3d](https://k3d.io/) 5.x, `kubectl`, `make`, and `openssl`.
No Python packages are installed on the host: every Python command runs inside a container.

## Data

The dataset is not shipped with the repository. Place `dataset.zip` from the course LMS at the
repository root and generate the event-time splits:

```bash
unzip -o dataset.zip -d data/raw
python3 scripts/split.py data/raw/data_shared.txt data/splits
```

The splits are non-overlapping and ordered by event time, so the training data never leaks into the
replayed stream:

| Split | Range | Use |
|---|---|---|
| `train` | 28 Feb – 9 Mar | initial model and drift reference distribution |
| `val` | 10 – 13 Mar | fault-score threshold selection |
| `canary` | 14 – 16 Mar | F1 gate for champion versus challenger |
| `stream` | 17 – 23 Mar | the only split replayed by the streamer |

## Quick start

```bash
make up
```

This runs four steps:

1. creates the `labsense` k3d cluster with Traefik on `localhost:8080`;
2. builds both images and imports them into the cluster;
3. generates `k8s/secrets.env` with random passwords if it does not exist yet;
4. applies the manifests and waits for the `init` Job to finish.

The `init` Job creates the S3 bucket and the JetStream streams, then trains and promotes the first
model. When it completes, every Deployment is ready.

If `pyproject.toml` changes, refresh the lock file first with `make lock`; it runs inside a container.

| Interface | Address |
|---|---|
| Grafana (LabSense dashboard) | http://grafana.localhost:8080 (admin / `GF_SECURITY_ADMIN_PASSWORD` in `k8s/secrets.env`) |
| MLflow (experiments and registry) | http://mlflow.localhost:8080 |
| Prefect (the `pipeline` flow) | http://prefect.localhost:8080 |
| Prometheus | http://prometheus.localhost:8080 |
| Serving (`/predict`, `/healthz`, `/metrics`) | http://serve.localhost:8080/docs |
| Webhook (alerts and notifications) | http://webhook.localhost:8080/received |

## Streaming and fault injection

```bash
make stream                 # start a session: random start point, recorded seed, 60× real time
make inject CASE=C01        # arm scenarios/C01.yaml without restarting (hot reload)
make clear                  # disarm the scenario
make session                # last five sessions: session_id, seed, start point
make check SESSION=<id>     # pass/fail table: baseline plus every scenario in that session
make check SESSION=<id> CASES=C10
make c11                    # C11: failing flow -> webhook notified -> rerun -> identical row counts
make stop                   # stop the streamer
```

A session can be replayed exactly with `python -m labsense.streamer --replay <session_id>`. Every
injected change is recorded in the `truth_log` table, which is what `labsense.chaos` uses to decide
whether a case passes.

Nine cases are implemented: C01, C02 and C05–C10 are streamer scenarios driven by YAML files that
reload without a restart, and C11 is an orchestrator-level failure triggered by a flow parameter.
C03 (slow drift) and C04 (noise on every sensor) are not separate cases because the same patterns are
already used to generate the training labels.

## Configuration

- `k8s/config.env` becomes a ConfigMap for non-secret values: our own `LABSENSE_*` variables plus the
  standard ones read by the libraries (`PG*` for libpq, `MLFLOW_*`, `PREFECT_*`).
- `k8s/secrets.env` becomes a Secret. Its template is `k8s/secrets.env.example`; the file itself is
  never committed.
- [`labsense/config.py`](labsense/config.py) documents every `LABSENSE_*` variable and its default.
- Data contract thresholds and quality rules are deliberately not runtime-configurable. They live in
  [`labsense/contract.py`](labsense/contract.py) and change through code review.

Generated ConfigMap and Secret names carry a content hash, so `make deploy` after a configuration
change automatically restarts the pods that use them.

## Repository layout

```
labsense/    config, contract, features, registry: shared definitions
             streamer/ ingest/ pipeline/ training/ scorer/ serving/ webhook/ chaos/: one subpackage per process
scenarios/   chaos scenarios C01, C02, C05–C10 (YAML, reloaded without a restart)
k8s/         Kustomize manifests, schema.sql, config.env, monitoring/ (Prometheus, Grafana)
data/        mote_locs.txt; splits are generated by scripts/split.py and not committed
tests/       contract, feature and injection-scenario tests
```

Shared modules may be imported by any process. A subpackage is one Deployment or Job and imports no
other subpackage, with one exception: `pipeline` calls `training.retrain`.

## Development

```bash
make test    # pytest inside the uv container
make lint    # ruff format --check, ruff check, ty check
```

GitLab CI runs `lint`, `test` (with `uv sync --locked`) and builds both images.
