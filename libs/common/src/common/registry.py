from dataclasses import dataclass

import mlflow.artifacts
import mlflow.sklearn
import numpy as np
from mlflow import MlflowClient
from mlflow.entities import Run
from sklearn.ensemble import HistGradientBoostingClassifier

from common import features
from common.config import settings
from common.tables import Table

FEATURE_STATS = "feature_stats.json"
REFERENCE = "reference.json"


def _run(client: MlflowClient, name: str, version: str) -> Run:
    run_id = client.get_model_version(name, version).run_id
    if run_id is None:
        raise RuntimeError(f"{name} v{version} was registered without a training run")
    return client.get_run(run_id)


def promote(version: str) -> bool:
    client, name = MlflowClient(), settings.model_name
    champion = client.get_registered_model(name).aliases.get("production")
    new_f1, old_f1 = (
        _run(client, name, v).data.metrics["canary_f1"] if v else 0.0
        for v in (version, champion)
    )
    client.delete_registered_model_alias(name, "candidate")
    client.set_model_version_tag(
        name, version, "gate", f"challenger={new_f1:.3f} champion={old_f1:.3f}"
    )
    if new_f1 < max(settings.f1_floor, old_f1 - settings.f1_tolerance):
        client.set_model_version_tag(name, version, "status", "archived")
        return False
    client.set_registered_model_alias(name, "production", version)
    if champion:
        client.set_model_version_tag(name, champion, "status", "archived")
    client.set_model_version_tag(name, version, "status", "production")
    return True


@dataclass(frozen=True)
class ProductionModel:
    version: str
    estimator: HistGradientBoostingClassifier
    threshold: float
    stats: dict

    @classmethod
    def load(cls, version: str) -> ProductionModel:
        run = _run(MlflowClient(), settings.model_name, version)
        return cls(
            version=version,
            estimator=mlflow.sklearn.load_model(
                f"models:/{settings.model_name}/{version}"
            ),
            threshold=float(run.data.params["threshold"]),
            stats=mlflow.artifacts.load_dict(
                f"runs:/{run.info.run_id}/{FEATURE_STATS}"
            ),
        )

    def score(self, windows: Table) -> Table:
        x = features.model_input(windows)
        fault_score = self.estimator.predict_proba(x)[:, 1] if len(x) else np.empty(0)
        return {
            **windows,
            "fault_score": fault_score,
            "is_fault": fault_score >= self.threshold,
            "model_version": np.full(len(x), self.version, dtype=object),
        }


def follow_production(current: ProductionModel | None) -> ProductionModel | None:
    try:
        production = MlflowClient().get_model_version_by_alias(
            settings.model_name, "production"
        )
        if current and current.version == production.version:
            return current
        return ProductionModel.load(production.version)
    except Exception as exc:
        print(f"production model not refreshed: {exc}")
        return current
