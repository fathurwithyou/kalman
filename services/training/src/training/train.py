import hashlib
import json
from datetime import datetime, timedelta
from typing import Any

import mlflow
import mlflow.sklearn
import numpy as np
import psycopg
import skops.io
from mlflow import MlflowClient
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import precision_recall_curve, precision_recall_fscore_support

from common import features, quality, registry, store, tables
from common.config import settings
from common.tables import Table
from training import labels, splits

EXPERIMENT = "labsense"
SEEDS = {"train": 1, "val": 2, "canary": 3}
REFERENCE_SIZE = 20_000


def new_model() -> HistGradientBoostingClassifier:
    return HistGradientBoostingClassifier(categorical_features=[0], random_state=0)


def best_f1_threshold(y: np.ndarray, score: np.ndarray) -> tuple[float, float]:
    precision, recall, thresholds = precision_recall_curve(y, score)
    f1 = 2 * precision * recall / np.maximum(precision + recall, 1e-9)
    return float(thresholds[np.argmax(f1[:-1])]), float(f1.max())


def labelled_split(name: str, locs: Table) -> tuple[np.ndarray, np.ndarray]:
    readings = splits.read(name)
    served = np.isin(readings["qc_status"], quality.SERVING)
    windows, y = labels.label_windows(tables.where(readings, served), SEEDS[name], locs)
    return features.model_input(windows), y


def evaluate(
    model: HistGradientBoostingClassifier, locs: Table
) -> tuple[float, dict[str, float]]:
    x_val, y_val = labelled_split("val", locs)
    threshold, val_f1 = best_f1_threshold(y_val, model.predict_proba(x_val)[:, 1])
    x_canary, y_canary = labelled_split("canary", locs)
    precision, recall, f1, _ = precision_recall_fscore_support(
        y_canary,
        model.predict_proba(x_canary)[:, 1] >= threshold,
        average="binary",
        zero_division=0,
    )
    return threshold, {
        "val_f1": val_f1,
        "canary_f1": float(f1),
        "canary_precision": float(precision),
        "canary_recall": float(recall),
        "canary_fault_rate": float(y_canary.mean()),
    }


def feature_stats(windows: Table) -> dict[str, dict[str, float]]:
    x, names = features.model_input(windows)[:, 1:], features.MODEL_FEATURES[1:]
    mean, std = np.nanmean(x, axis=0), np.nanstd(x, axis=0, ddof=1)
    return {
        "mean": dict(zip(names, mean.tolist(), strict=True)),
        "std": dict(zip(names, std.tolist(), strict=True)),
    }


def drift_reference(windows: Table) -> dict[str, list[float]]:
    total = len(windows["moteid"])
    sample = np.random.default_rng(0).choice(
        total, size=min(total, REFERENCE_SIZE), replace=False
    )
    return {
        name: np.ma.compressed(windows[name][sample]).tolist()
        for name in features.FEATURES
    }


def data_version(readings: Table) -> str:
    identity = ("moteid", "event_ts", "temperature")
    content = b"".join(readings[name].tobytes() for name in identity)
    return hashlib.sha256(content).hexdigest()[:16]


def train_and_register(
    readings: Table, source: str, as_of: datetime | None = None
) -> str:
    locs = features.load_mote_locs()
    passed = tables.where(readings, readings["qc_status"] == "pass")
    windows, y = labels.label_windows(passed, SEEDS["train"], locs)
    model = new_model().fit(features.model_input(windows), y)
    threshold, metrics = evaluate(model, locs)
    clean = features.build(passed, locs)

    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run() as run:
        mlflow.log_params(
            {
                **model.get_params(),
                "threshold": threshold,
                "source": source,
                "as_of": as_of.isoformat() if as_of else None,
                "features": features.MODEL_FEATURES,
                "train_windows": len(y),
                "data_version": data_version(passed),
            }
        )
        mlflow.log_metrics(metrics)
        mlflow.log_dict(feature_stats(clean), registry.FEATURE_STATS)
        mlflow.log_dict(drift_reference(clean), registry.REFERENCE)
        info = mlflow.sklearn.log_model(
            model,
            name="model",
            registered_model_name=settings.model_name,
            skops_trusted_types=skops.io.get_untrusted_types(
                data=skops.io.dumps(model)
            ),
        )
    name, version = settings.model_name, str(info.registered_model_version)
    client = MlflowClient()
    client.set_model_version_tag(name, version, "status", "candidate")
    client.set_registered_model_alias(name, "candidate", version)
    print(f"registered {name} v{version} from run {run.info.run_id}")
    return version


def retrain(end: datetime) -> dict[str, Any]:
    span = timedelta(days=settings.retrain_days)
    with psycopg.connect() as conn:
        as_of = store.scalar(conn, "SELECT now()")
        recent = store.load_readings(
            conn,
            end - span,
            end,
            quality.TRAINING,
            as_of,
            skip_flagged=True,
        )
    seen = recent["event_ts"]
    covered = np.ptp(seen).item() if len(seen) else timedelta(0)
    manifest = json.loads((settings.splits_dir / "manifest.json").read_text())
    train_end = datetime.fromisoformat(manifest["train"]["to"])
    history = splits.read("train", since=train_end - (span - covered))
    recent["qc_status"] = np.full(len(seen), "pass", dtype=object)
    readings = {
        c: np.concatenate([history[c], recent[c]])
        for c in recent.keys() & history.keys()
    }
    version = train_and_register(readings, f"retrain@{end:%Y-%m-%dT%H:%M}", as_of)
    return {"version": version, "promoted": registry.promote(version)}
