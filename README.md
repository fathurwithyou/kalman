# LabSense

An automated DataOps–MLOps loop that detects faulty sensors in the Intel Berkeley Research Lab dataset
(54 motes, 28 February – 23 March 2004). The data is replayed as a live stream and pushed through a
set of stages: contract validation, 5-minute window features, a gated model promotion, window scoring
with webhook alerts, and drift detection that triggers retraining.

Everything runs on a local Kubernetes cluster, deployed with Terraform and started with a single command.
The services are open source; Terraform itself is BSL-licensed.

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

Docker (at least 15 GB free disk), [k3d](https://k3d.io/) 5.x, `kubectl`, [Terraform](https://developer.hashicorp.com/terraform) 1.6 or newer,
`make`, and `openssl`.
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

This runs:

1. `terraform apply` in `infra/cluster`: the `labsense` k3d cluster with Traefik on `localhost:8080`,
   both images built and imported;
2. generates `k8s/secrets.env` with random passwords if it does not exist yet;
3. `terraform apply` in `infra/app`: the manifests in `k8s/`;
4. waits for the `init` Job and every workload.

The Terraform state is local and holds the Secret values; it is git-ignored.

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

## Usage

Start the loop, inject one fault, and read the verdict:

```bash
make up                     # cluster, images, secrets, manifests, first model
make stream                 # start the replay and print the session_id and seed
make session                # the session_id, seed and start point of recent sessions
make inject CASE=C01        # +4 °C on mote 29, applied without a restart
make check SESSION=<id>     # pass/fail table for the baseline and every recorded scenario
make clear                  # disarm the scenario
make down                   # delete the cluster and every volume
```

While a session runs, the alerts arrive at the webhook and the dashboards update:

```bash
curl -s "http://webhook.localhost:8080/received?kind=alert"   # fault alerts
curl -s "http://webhook.localhost:8080/received?kind=notify"  # pipeline failures
```

The serving API takes a batch of windows and returns the fault score of each. All six feature fields
must be present; pass `null` for one whose value is unknown, since the gradient-boosting model handles
missing values natively.

```bash
curl -s http://serve.localhost:8080/healthz

curl -s -X POST http://serve.localhost:8080/predict \
  -H 'content-type: application/json' \
  -d '[{"moteid": 29, "window_start": "2004-03-18T10:00:00Z",
        "values": {"temp_std": 0.4, "temp_range": 1.1, "temp_delta": 4.2,
                   "temp_diff_nb": 4.0, "hum_diff_nb": 0.5, "volt_mean": 2.6}}]'
# -> [{"moteid": 29, "window_start": "...", "fault_score": 0.93,
#      "is_fault": true, "model_version": "3"}]
```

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

C01–C10 are streamer scenarios driven by YAML files that reload without a restart; C11 is an
orchestrator-level failure triggered by a flow parameter.

## Scaling

`validator`, `loader` and `scorer` split six partitions (`moteid % 6`) between their replicas, so the
order of one sensor is kept; `serve` is autoscaled. Replica counts are Terraform variables
(`infra/app/variables.tf`):

```bash
make deploy TF_ARGS="-var 'partitioned_replicas={validator=3,loader=3,scorer=2}'"
```

A later `make deploy` without the variable returns to the default, so keep lasting values in
`infra/app/terraform.tfvars`.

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
labsense/    alerting, config, contract, features, registry, sharding: shared definitions
             streamer/ ingest/ pipeline/ training/ scorer/ serving/ webhook/ chaos/: one subpackage per process
scenarios/   chaos scenarios C01–C10 (YAML, reloaded without a restart)
infra/       Terraform: cluster/ (k3d, images) and app/ (applies k8s/)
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
