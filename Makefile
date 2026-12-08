# LabSense on a local k3d cluster. `make up` goes from a clean machine (Docker + k3d + kubectl) to a running
# loop with a served model; `make stream` starts the sensor replay.
CLUSTER := labsense
IMAGE   := labsense:local
MLFLOW  := labsense-mlflow:local
UV      := ghcr.io/astral-sh/uv:0.13.13-python3.14-trixie-slim
K       := kubectl -n labsense
CASE    ?= C01
# Throwaway container with the repo mounted; its venv stays inside the container, nothing touches the host.
UVRUN   := docker run --rm -v "$(CURDIR)":/app -w /app -e UV_PROJECT_ENVIRONMENT=/opt/venv $(UV)

.PHONY: up cluster image deploy wait urls stream stop session inject clear check c11 lock test lint down

up: cluster image deploy wait urls

cluster:
	k3d cluster list $(CLUSTER) >/dev/null 2>&1 || k3d cluster create $(CLUSTER) --image rancher/k3s:v1.37.3-k3s1 -p "8080:80@loadbalancer" --wait

image:
	docker build -t $(IMAGE) .
	docker build --target mlflow-server -t $(MLFLOW) .
	k3d image import $(IMAGE) $(MLFLOW) -c $(CLUSTER)

# First run: every change-me value in the example gets its own random password.
k8s/secrets.env:
	awk -F= -v OFS== '$$2 ~ /^change-me/ { "openssl rand -hex 16" | getline $$2; close("openssl rand -hex 16") } 1' \
		k8s/secrets.env.example > $@

deploy: k8s/secrets.env
	kubectl delete job init -n labsense --ignore-not-found
	kubectl apply -k k8s

wait:
	$(K) wait --for=condition=complete job/init --timeout=30m
	$(K) wait --for=condition=available deployment --all --timeout=10m

urls:
	@echo "Grafana     http://grafana.localhost:8080   (admin / GF_SECURITY_ADMIN_PASSWORD in k8s/secrets.env)"
	@echo "MLflow      http://mlflow.localhost:8080"
	@echo "Prefect     http://prefect.localhost:8080"
	@echo "Prometheus  http://prometheus.localhost:8080"
	@echo "Serving     http://serve.localhost:8080/docs"
	@echo "Webhook     http://webhook.localhost:8080/received"

stream:
	$(K) scale deployment/streamer --replicas=1
	$(K) rollout status deployment/streamer
	@sleep 5; $(K) logs deployment/streamer | grep -m1 session_id

stop:
	$(K) scale deployment/streamer --replicas=0

session:
	$(K) exec statefulset/postgres -- psql -U labsense -d labsense -c \
		"SELECT session_id, seed, start_line, start_event_ts, speedup, sent, started_at FROM sessions ORDER BY started_at DESC LIMIT 5"

# Hot reload: the streamer polls the file; write then rename so it never reads half a file.
inject:
	$(K) exec -i deployment/streamer -- sh -c 'cat > /tmp/scenario.tmp && mv /tmp/scenario.tmp /tmp/scenario.yaml' \
		< scenarios/$(CASE).yaml

clear:
	$(K) exec deployment/streamer -- rm -f /tmp/scenario.yaml

# make check SESSION=<id> [CASES="C01 C05"]
check:
	$(K) exec deployment/flows -- python -m labsense.chaos $(SESSION) $(CASES)

c11:
	$(MAKE) check SESSION=- CASES=C11

# Refresh uv.lock inside a container, so nothing is installed on the host.
lock:
	$(UVRUN) uv lock

test:
	$(UVRUN) sh -c 'uv sync --locked && uv run pytest'

lint:
	$(UVRUN) sh -c 'uv sync --locked && uv run ruff format --check . && uv run ruff check . && uv run ty check'

down:
	k3d cluster delete $(CLUSTER)
