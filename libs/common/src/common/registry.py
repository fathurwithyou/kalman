from dataclasses import dataclass

import mlflow.artifacts
import mlflow.sklearn
import pyarrow as pa
from mlflow import MlflowClient
from mlflow.entities import Run
from mlflow.exceptions import MlflowException
from sklearn.ensemble import HistGradientBoostingClassifier

from common import features
from common.config import settings

FEATURE_STATS = "feature_stats.json"
REFERENCE = "reference.json"


def _run(client: MlflowClient, name: str, version: str) -> Run:
    run_id = client.get_model_version(name, version).run_id
    if run_id is None:
        raise RuntimeError(f"{name} v{version} was registered without a training run")
    return client.get_run(run_id)


def gate(version: str) -> bool:
    """Promote the candidate if its canary F1 holds up against the champion.

    Older versions stay registered with status=archived: a rollback is one alias move.
    """
    client, name = MlflowClient(), settings.model_name
    challenger_f1 = _run(client, name, version).data.metrics["canary_f1"]
    try:
        champion = client.get_model_version_by_alias(name, "production")
        champion_f1 = _run(client, name, champion.version).data.metrics["canary_f1"]
    except MlflowException:
        champion, champion_f1 = None, 0.0
    passed = challenger_f1 >= max(
        settings.f1_floor, champion_f1 - settings.f1_tolerance
    )
    client.delete_registered_model_alias(name, "candidate")
    client.set_model_version_tag(
        name,
        version,
        "gate",
        f"challenger={challenger_f1:.3f} champion={champion_f1:.3f}",
    )
    if not passed:
        client.set_model_version_tag(name, version, "status", "archived")
        return False
    if champion:
        client.set_model_version_tag(name, champion.version, "status", "archived")
    client.set_registered_model_alias(name, "production", version)
    client.set_model_version_tag(name, version, "status", "production")
    return True


@dataclass(frozen=True)
class ProductionModel:
    """A model version with its decision threshold and training feature stats."""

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

    def score(self, f: pa.Table) -> pa.Table:
        if f.num_rows == 0:
            return (
                f.append_column("fault_score", pa.array([], type=pa.float64()))
                .append_column("is_fault", pa.array([], type=pa.bool_()))
                .append_column("model_version", pa.array([], type=pa.string()))
            )
        fault_score = self.estimator.predict_proba(features.model_input(f))[:, 1]
        return (
            f.append_column("fault_score", pa.array(fault_score, type=pa.float64()))
            .append_column(
                "is_fault", pa.array(fault_score >= self.threshold, type=pa.bool_())
            )
            .append_column(
                "model_version",
                pa.array([self.version] * f.num_rows, type=pa.string()),
            )
        )


def follow_production(current: ProductionModel | None) -> ProductionModel | None:
    """The model behind the `production` alias; reloads only when the alias moved.

    Serving and the scorer poll this, so the gate needs no list of consumers.
    """
    try:
        version = (
            MlflowClient()
            .get_model_version_by_alias(settings.model_name, "production")
            .version
        )
        return (
            current
            if current and current.version == version
            else ProductionModel.load(version)
        )
    except Exception as exc:
        print(f"production model not refreshed: {exc}")
        return current
