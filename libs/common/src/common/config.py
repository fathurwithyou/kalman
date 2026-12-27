from datetime import timedelta
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="LABSENSE_", env_file=".env", extra="ignore"
    )

    nats_url: str = "nats://localhost:4222"
    raw_uri: str = "s3://raw/intel-lab"
    duckdb: dict[str, str | float | list[str]] = {}
    webhook_url: str = "http://localhost:8001"
    serve_url: str = "http://localhost:8000"
    prometheus_url: str = "http://localhost:9090"
    data_dir: Path = Path("data")
    model_name: str = "labsense-fault"
    metrics_port: int = 9100

    speedup: float = 60.0
    max_sleep: timedelta = timedelta(seconds=5)
    scenario_file: Path = Path("/tmp/scenario.yaml")

    replicas: int = 1
    ingest_batch: int = 500
    ingest_linger: timedelta = timedelta(seconds=2)
    lateness: timedelta = timedelta(minutes=10)
    idle_partition: timedelta = timedelta(minutes=30)

    alert_consecutive: int = 3
    alert_cooldown: timedelta = timedelta(hours=1)
    alert_deviation_z: float = 3.0
    score_poll: timedelta = timedelta(seconds=2)
    model_poll: timedelta = timedelta(seconds=10)

    f1_floor: float = 0.6
    f1_tolerance: float = 0.01
    retrain_days: int = 3
    fault_events: int = 300

    flow_interval: timedelta = timedelta(minutes=1)
    drift_window: timedelta = timedelta(hours=24)
    drift_min_windows: int = 500
    psi_threshold: float = 0.2
    ks_threshold: float = 0.1
    retrain_cooldown: timedelta = timedelta(hours=12)

    @property
    def splits_dir(self) -> Path:
        return self.data_dir / "splits"


settings = Settings()
