# Architecture Decision Records

One entry per component: context, decision, alternatives, reason, consequences. All entries are accepted (December 2026).

## ADR-01 Platform: local Kubernetes with k3d and Kustomize

- **Context.** The system must start with one command from a clean state on a laptop with limited disk, and still behave like production: probes, restarts, rollouts and persistent volumes.
- **Decision.** k3d (k3s in Docker) with its bundled Traefik and local-path storage. Manifests are plain YAML assembled with Kustomize (`configMapGenerator`, `secretGenerator`). Each service has its own image built from one `uv.lock` (ADR-14), plus `labsense-mlflow` for the MLflow server (ADR-09). The Prefect server uses the official image (ADR-08).
- **Alternatives.** Docker Compose (no probes, rollouts or Jobs), kind (no bundled ingress or storage), Helm (templating is not needed for a single environment).
- **Reason.** Kubernetes primitives map directly to the requirements: StatefulSets for stateful parts, a Job for bootstrap, readiness probes for "model not ready yet", and ConfigMap hashes for automatic rollout on configuration changes. The MLflow server is separate because no other process needs its dependencies.
- **Consequences.** Replica counts are set per service (ADR-15). The `init` Job is immutable, so Terraform replaces it when its template changes (ADR-16). Its steps are idempotent, and retraining is guarded by the promotion rule.

## ADR-02 Streamer: replay with injections reloaded without restart

- **Context.** Replay at 60x or faster, a random start with a recorded seed, scenarios that change without a restart, and a truth log.
- **Decision.** `streamer` reads the `stream` split and picks the start line from `Random(seed)`. The gap between lines is the event-time gap divided by the speed-up, capped by `max_sleep`. The scenario file is polled every second and validated with Pydantic. Every changed message goes to `truth_log`, every session to `sessions`.
- **Alternatives.** Sending the raw file without delays, or controlling scenarios through an HTTP API.
- **Reason.** Polling a file is the simplest way to test a running system (`make inject` writes the file and renames it atomically). An invalid file is rejected and the previous scenario stays. Each injection has its own seed, so `--replay` repeats a session exactly.
- **Consequences.** Event time stays inside the line, send time is in the JSON envelope. Late messages (C09) are held in a heap ordered by data time.

## ADR-03 Broker: NATS JetStream

- **Context.** Per-sensor order, a DLQ with reasons, no loss during bursts (C10), and deduplication of resent messages.
- **Decision.** Three streams, `RAW`, `CLEAN` and `DLQ`, file backed with `discard: new`. Deduplication uses `Nats-Msg-Id` with a 120 second window. Subjects are split into 6 partitions (`moteid % 6`), each with one durable pull consumer, `AckPolicy.ALL` and `max_ack_pending` equal to the batch size. A batch is acknowledged only after it is stored. A new partition owner first resets the consumer to its last acknowledged position (`$JS.API.CONSUMER.RESET`, NATS 2.14+), and a process exits when its NATS connection drops.
- **Alternatives.** Kafka (KRaft and a JVM are heavy), Redpanda (BSL), RabbitMQ Streams.
- **Reason.** One small binary provides persistence, replay, deduplication and lag metrics. Without the reset, `AckAll` can lose data: acknowledging a newer message also covers an older batch that was never stored. After the reset, messages are redelivered in order.
- **Consequences.** Parallelism is limited to 6 partitions (ADR-15). `fetch()` in nats-py returns only what is already available, so a consumer keeps pulling until the batch is full (500) or `ingest_linger` (2 seconds, about 2 minutes of data) passes. Otherwise slow streams produce tiny Parquet files.

## ADR-04 Raw storage: Parquet on SeaweedFS (S3)

- **Context.** Raw data is kept as is and partitioned by time. MLflow also needs an artifact store.
- **Decision.** The validator writes each `RAW` batch as Parquet with DuckDB `COPY` over `httpfs`, Hive partitioned by `event_date/event_hour`, to `s3://raw/intel-lab` on SeaweedFS. File names come from the stream sequence number.
- **Alternatives.** MinIO (AGPL, restricted community edition), a plain volume (not an object store), Iceberg (needs a catalog).
- **Reason.** S3 is a standard interface. Sequence-based names make a redelivered batch overwrite its own file.
- **Consequences.** The training data version is a SHA-256 hash in the MLflow parameters rather than a table format. Recent AWS SDKs send checksums as `aws-chunked` trailers that SeaweedFS stores as file content, so `k8s/config.env` sets `AWS_REQUEST_CHECKSUM_CALCULATION` and `AWS_RESPONSE_CHECKSUM_VALIDATION` to `when_required`.

## ADR-05 Data contract and quality gate

- **Context.** Contract validation at ingest, a DLQ with reasons, and at least 8 quality rules that decide pass, quarantine or drop.
- **Decision.** `contract.py` defines the contract (column count, types, period, hardware ranges) as a Pydantic model, which `parse_line` applies at ingest. Violations go to the DLQ as `R#:detail`. Whatever the database would refuse is handled here too, because one refused row stops its consumer for good: an `epoch` beyond 32 bits is rejected, values too small for `real` become zero, and a message with NUL bytes or invalid Unicode goes to the DLQ as `R1:bad_envelope`. Eleven ordered rules apply, and the first failing rule decides. Statistical rules (R5 to R11) live in `quality.py` and run in the scheduled flow with one hour of earlier context.
- **Alternatives.** Great Expectations or Pandera (extra concepts and dependencies for 11 rules).
- **Reason.** The rules are simple and should be readable. The contract uses hardware ranges, not plausible ranges, so readings from a dying battery still reach the model. R5 and R7 quarantine them.
- **Consequences.** Quarantined data is scored but never used for training. Thresholds change through code review, not configuration.

## ADR-06 Clean storage and features: PostgreSQL 18

- **Context.** Idempotent storage for readings, features, predictions, alerts and the truth log. MLflow and Prefect need metadata databases.
- **Decision.** One PostgreSQL StatefulSet with three databases: `labsense`, `mlflow`, `prefect`. Idempotency comes from primary keys and `INSERT ... ON CONFLICT`.
- **Alternatives.** TimescaleDB (some features under TSL), DuckDB (no concurrent writers), Feast as a feature store.
- **Reason.** Primary keys cover C08 deduplication and C11 reruns without custom code. The `alerts` table doubles as an outbox. DuckDB reads the dataset files and runs the table-shaped work (quality rules, feature aggregation, Parquet archive); NumPy handles arrays already in memory (model input, labels, drift statistics). DuckDB returns NumPy arrays directly, so neither pandas nor PyArrow is needed. The streamer is the exception: it reads its split line by line with `gzip`, because it replays one message at a time.
- **Consequences.** Features are stored as `jsonb` per mote and window. Columns can be added without a migration, but analytical queries are slower.

## ADR-07 Features: one definition for training and serving

- **Context.** 5 minute windows, at least 4 features including `temp_diff_nb`, one definition for training and serving, point-in-time correct.
- **Decision.** `features.build()` is the only definition, computed with DuckDB SQL over NumPy columns: `temp_mean`, `temp_std`, `temp_range`, `hum_mean`, `volt_mean`, `n_readings`, `temp_delta`, `temp_diff_nb`, `hum_diff_nb`. `temp_diff_nb` is the difference from the median of the 5 nearest neighbours reporting in the same window. The model uses only relative and behavioural features, no absolute levels.
- **Alternatives.** Distance-weighted mean (one faulty neighbour can pull the value), or the mean of the whole room.
- **Reason.** A median ignores one faulty neighbour. Silent neighbours are skipped, so C06 raises no alert. Without absolute levels, a warming room (C05) does not look like a fault. `build()` reads only the data it is given. Retraining filters readings with `ingested_at <= as_of` and logs `as_of` to MLflow.
- **Plausible neighbours.** A neighbour is used only if its mean temperature is within the R5 range (-10 to 60 °C) and at most 15 °C from the room median of that window. A sensor with a dead battery reads about 120 °C and would otherwise drag the median. The limit is relative, so it does not change when the whole room warms; 99.99% of healthy windows are within 12.6 °C of the median. Voltage is not used as a filter because late in the dataset most windows are below 2.4 V.
- **Consequences.** A late reading (C09) updates its own window on the next flow run. Serving waits for the watermark (`lateness`) before scoring a window.

## ADR-08 Orchestration: Prefect 3

- **Context.** Quality, features, drift, then retrain and promote. Every step must be idempotent, failures must notify, and data time runs 60x faster than wall time.
- **Decision.** One `pipeline` flow run by `flow.serve(interval=...)`. The data-time range `[start, end)` is a parameter, which on schedule starts at the `processed_until` watermark, or earlier when readings that arrived late have not been checked yet, and can be set by hand for a backfill. Quality, feature and drift tasks have `retries=2`. The `on_failure` and `on_crashed` hooks notify the webhook. A `fail_step` parameter drives C11.
- **Alternatives.** Airflow (heavy, logical dates based on wall time), Dagster (more concepts), Temporal (no data-run interface).
- **Reason.** A data-time parameter fits an accelerated stream, the drift branch is a plain `if`, and Prefect needs only two pods.
- **Consequences.** The watermark lives in `pipeline_state` and only moves forward. Retraining is limited by `retrain_cooldown` in data time. `flow.serve` uses `global_limit=1`, otherwise delayed runs train in parallel and run out of memory. `pause_on_shutdown=False` keeps the schedule active during a rolling restart.
- **Packages.** `pipeline` and `chaos` install only `prefect-client`; the server runs from `prefecthq/prefect:3.9.6-python3.14`. The client is pinned to `>=3.9.6,<3.10` so it is never newer than the server.

## ADR-09 Training and registry: scikit-learn and MLflow

- **Context.** Run tracking, candidate, production and archived states, and canary F1 as the promotion criterion.
- **Decision.** `HistGradientBoostingClassifier` with categorical `moteid`, native NaN support and scikit-learn's default hyperparameters, fed NumPy matrices from DuckDB. Only `random_state` is fixed, so a run can be repeated. Splits are read and contract checked with DuckDB `read_csv`. Labels come from injected synthetic faults (offset, spike, drift of at least 2 °C) and natural faults (`temp_mean` above 60 °C); room-wide shifts and noise are injected as negatives. The threshold maximises F1 on `val`. A model is promoted when canary F1 is at least max(0.6, champion F1 - 0.01). The registry uses the `production` and `candidate` aliases and a `status` tag.
- **Alternatives.** Isolation Forest or other unlabeled methods (they flag every rare pattern, including a room-wide change), deep learning (too much for 7 features).
- **Reason.** Time-based splits (train 28 Feb to 9 Mar, val 10 to 13 Mar, canary 14 to 16 Mar, stream 17 to 23 Mar) prevent leakage. Fixed injection seeds mean every model is judged on the same canary. Defaults are kept because a tuned set (300 iterations, L2 of 1.0) was not clearly better: over five injection seeds, mean canary F1 was 0.773 for the tuned set, 0.766 for the defaults with the same `random_state`, and 0.773 for the defaults averaged over three values of `random_state`.
- **Offline evaluation** (`uv run python scripts/evaluate.py`; five injection seeds, one fault per trial, the production alert rule). Offsets of 3 to 6 °C, spikes and drift are detected in 84 to 100% of trials on average, with almost no alerts from noise, room warming or silent sensors. Offsets of 1 to 2 °C, stuck values and noisy sensors are detected in only 13 to 21%. With nothing injected, sensors considered healthy still raise about 4 alerts a day on `canary` and 19 on `stream`; the data is unlabeled, so the share of false alerts is unknown. The F1 threshold varies from 0.06 to 0.58 between seeds. Sparser training injections and history features were tried and were not consistently better.
- **Consequences.** Old versions stay registered as `archived`, so a rollback moves one alias. MLflow 3.18 stores sklearn models as skops and loads them only when `MLFLOW_ALLOW_MODEL_CODE_EXECUTION` allows it, which `serve` and `scorer` set explicitly. The registry format (aliases, `status` tag, `threshold` parameter, `feature_stats.json`, `reference.json`) is read and written in one module, `common.registry`.
- **Packages.** Services use `mlflow-skinny`; pandas, scikit-learn and skops are an extra (`common[registry]`) installed only where a model is loaded. Artifacts go through the server proxy (`mlflow-artifacts:/`), so only the MLflow pod holds S3 credentials. The server image is built from the `mlflow-server` dependency group (`mlflow`, `psycopg[binary]`, `boto3`) and runs one worker. The official image lacks the Postgres driver and boto3, and `-full` adds extras the project does not use.

## ADR-10 Serving, scorer and alert rule

- **Context.** Return `fault_score` and `is_fault`, expose metrics, send webhook alerts with a full payload, and account for time compression.
- **Decision.** Two processes. `serve` is a stateless FastAPI app (`/predict`, `/healthz`, `/metrics`). `scorer` loops over closed windows that have readings but no prediction yet, stores predictions and creates alerts. Both load the model through `registry.ProductionModel` and keep checking the `production` alias (`serve` every 10 seconds, `scorer` before each batch), so promotion and rollback need no reload call. An alert needs 3 faulty windows in a row, with a 1 hour cooldown, both measured in data time. The payload holds `moteid`, location, time, `fault_score`, deviating features (|z| of 3 or more against training statistics) and model version. A batch's predictions and alerts are stored in one transaction, and each alert is resent until the webhook accepts it.
- **Alternatives.** Alertmanager with wall-time PromQL rules (their meaning changes with the speed-up), one process for API and loop (the API could not be replicated), a `/reload` endpoint called by the flow (the flow would need to know every consumer of the model), BentoML (see below), MLflow model serving (less control over the response, metrics and model reload), KServe (built for many models on a larger cluster).
- **Reason.** Data-time rules mean the same at 60x and at 600x (C10), and the outbox survives a webhook outage.
- **Why not BentoML.** Its features are already covered: FastAPI serves the single endpoint, the MLflow registry versions the model, and Kubernetes sets requests, memory limits and replicas. BentoML stores `cpu` and `memory` settings but [does not enforce them](https://github.com/bentoml/BentoML/blob/main/docs/source/reference/bentoml/configurations.rst) and refers to Docker or Kubernetes for that. Adaptive batching is not needed, since the model is a light scikit-learn model on CPU and one `/predict` request already carries many windows. BentoML becomes worthwhile with several models, GPU inference or many small concurrent requests.
- **Consequences.** The API is autoscaled from 1 to 4 replicas. `scorer` can run several replicas, each owning its partitions (ADR-15). A new model is used at most `model_poll` after promotion, about 10 minutes of data time at 60x.

## ADR-11 Drift detection and retraining

- **Context.** Drift triggers retraining, promotion goes only through the canary rule, and old models are kept for rollback.
- **Decision.** Features of the last 24 hours of data are compared per feature with the production model's reference sample (`reference.json`). A feature has drifted when PSI is above 0.2 and the KS statistic is above 0.1. Results go to `drift_reports`. On drift, the model is retrained on the last 3 days of data that passed quality checks, excluding windows flagged as faulty, then checked for promotion.
- **Alternatives.** Evidently or NannyML (large dependencies for two statistics), KS alone (too sensitive on large samples).
- **Reason.** PSI measures the size of a shift and KS confirms it is not chance. Absolute features such as `temp_mean` are monitored, so C05 shows up as drift although the model does not treat it as a fault.
- **Consequences.** Retraining is limited by `retrain_cooldown`. PSI and KS thresholds are set in `k8s/config.env`.

## ADR-12 Monitoring: Prometheus and Grafana

- **Context.** The pipeline exposes metrics and can be watched during the demo and chaos tests.
- **Decision.** Prometheus scrapes `ingest` (messages, DLQ by reason, lag), `scorer` (windows scored, faults per mote, alerts, scoring time, model version, watermark), `serve` (`/predict` latency, model version) and the NATS exporter. Grafana is provisioned from files with Prometheus and PostgreSQL data sources, the LabSense dashboard and two alert rules that post to the webhook: readings arrive but nothing is scored for 5 minutes, or the JetStream consumers are together more than 5,000 messages behind. A crash-looping service restarts quietly, so these watch the work instead of the process.
- **Alternatives.** The full Grafana LGTM stack (more than needed), a custom dashboard.
- **Reason.** Both are standard tools with declarative configuration.
- **Consequences.** Prometheus data is in `emptyDir` and is lost when the pod restarts.

## ADR-13 CI: GitLab CI

- **Context.** The repository is submitted in a GitLab group.
- **Decision.** Two stages. `check` runs `lint` (`ruff format --check`, `ruff check`, `ty check`) and `test` (`pytest`) after `uv sync --locked`. `build` builds one image per service in a matrix, plus the MLflow image, with Docker-in-Docker, and pushes from the default branch when the GitLab instance has a container registry. `gitlab-edu` has none, so there the images are only built.
- **Alternatives.** GitHub Actions (does not run where the repository is submitted), running `make lint` and `make test` by hand.
- **Reason.** `--locked` keeps `uv.lock` in step with every `pyproject.toml`, CI builds the same images as `make up`, and the matrix shows which service failed.
- **Consequences.** Tests that need infrastructure (NATS, Postgres, MLflow) run on the cluster with `make check`, not in CI.

## ADR-14 Packaging: uv workspace and one image per service

- **Context.** `webhook` needs only FastAPI and psycopg, `training` needs scikit-learn, DuckDB and MLflow, yet all must use the same library versions.
- **Decision.** A uv workspace with one `uv.lock`. The shared library `common` (contract, quality rules, features, shared SQL, configuration, registry format, sharding, watermark, streak rule) is used by eight service packages: `streamer`, `ingest`, `pipeline`, `training`, `scorer`, `serving`, `webhook`, `chaos`. Each lists only what it imports and is built with `uv sync --package <service> --frozen`. Services do not import each other, except `pipeline`, which calls `training.retrain`. The MLflow server has its own image. Inside a package, code that keeps a connection, a model or a position is a class (such as `Scorer`, `Validator`, `Loader` and `Replay`), and so are plain records. Calculations are plain functions without a database, in modules named after what they decide, and SQL used by several services is in `store`.
- **Alternatives.** One image for everything (every pod carries the ML libraries), or two images with dependency groups.
- **Reason.** Small images import faster and dependencies are visible per service. One lockfile keeps features identical in training and serving (ADR-07).
- **Consequences.** Nine images are built and imported. A change in `common` rebuilds every image that uses it.

## ADR-15 Scaling: per-sensor partitions and ownership locks

- **Context.** Per-sensor order is required, while replicas can change at any time and two pods can overlap during a rolling update.
- **Decision.** `validator`, `loader` and `scorer` are StatefulSets. Replica *i* of *n* owns partitions *i*, *i*+*n* and so on, and takes a PostgreSQL session advisory lock for each before working. `serve` is scaled by a HorizontalPodAutoscaler, `webhook` stores deliveries in PostgreSQL, and `streamer` uses the same kind of lock so a second replica only waits.
- **Alternatives.** Competing consumers with `AckExplicit` (order is lost), leader election with Kubernetes Leases (extra client and permissions), Kafka consumer groups (ADR-03).
- **Reason.** Partitions keep order, and a lock is released when its connection drops, so a replacement takes over without two owners. The scorer derives its work from the database rather than from a remembered position, because the partitions it inherits can be at different points and a stalled partition can deliver after its window has closed. The images stop on `SIGINT`, which Python handles even as process 1, so a handover does not wait for the 30 second grace period.
- **Consequences.** At most 6 replicas are useful, and changing the count restarts the StatefulSet. PostgreSQL, NATS, SeaweedFS and the Prefect server are single instances on one node. On a multi-node cluster the path is CloudNativePG, JetStream with 3 replicas and SeaweedFS replication.
- **Resources.** Requests and limits come from peak memory measured under the C05 and C10 loads. Only CPU requests are set, to avoid throttling. Training peaks at about 1.2 GiB, so the `init` Job and `flows` pod are limited to 2 GiB. The unused GenAI workers of the MLflow server are disabled, which keeps it near 0.5 GiB.

## ADR-16 Infrastructure as code: Terraform

- **Context.** Cluster, images and manifests must be reproducible, with replica counts declared.
- **Decision.** `infra/cluster` creates the k3d cluster and imports images. `infra/app` applies `k8s/` through the `kbst/kustomization` provider with replica variables. They are separate because the provider needs a kubeconfig that exists only after the cluster does.
- **Alternatives.** Only `kubectl apply -k` from `make`, the `hashicorp/kubernetes` provider (manifests rewritten in HCL), Helm.
- **Reason.** `k8s/` stays the single source of manifests, and every object is in state, so changes show in `terraform plan`. Image tags are fixed, so `infra/app` adds a source hash annotation to restart pods after code changes.
- **Consequences.** Terraform is under BSL, an exception to the otherwise open source stack; the HCL uses only features OpenTofu also has. The `kbst` provider is third party and pinned. k3d has no official provider, so it runs through `local-exec`. The provider deletes a Job without its pods, so `make deploy` first removes an unfinished `init` Job. Local state holds Secret values and is not committed.
