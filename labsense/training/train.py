import gzip
import hashlib
import json
from datetime import datetime, timedelta

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
import psycopg
import skops.io
from mlflow import MlflowClient
from pandas.util import hash_pandas_object
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import (
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
)

from labsense import features, registry
from labsense.config import settings
from labsense.contract import apply_quality, parse_line
from labsense.training.labels import labelled_windows

EXPERIMENT = "labsense"
PARAMS = {
    "learning_rate": 0.1,
    "max_iter": 300,
    "max_leaf_nodes": 31,
    "l2_regularization": 1.0,
}
SEEDS = {"train": 1, "val": 2, "canary": 3}


def read_split(name: str, since: datetime | None = None) -> pd.DataFrame:
    """Contract-valid readings of a split from `since` on, with their qc_status.

    Lines start with an ISO timestamp, so the cut is a string comparison before
    parsing: a retrain needing the last hours of `train` skips its million lines.
    """
    cutoff = since.isoformat(sep=" ") if since else ""
    with gzip.open(settings.data_dir / "splits" / f"{name}.txt.gz", "rt") as fh:
        rows = [
            reading
            for reading, _ in map(parse_line, (line for line in fh if line >= cutoff))
            if reading
        ]
    return apply_quality(pd.DataFrame(rows))


def train_and_register(readings: pd.DataFrame, source: str) -> str:
    """Train on passed readings, tune on val, score canary, register a candidate."""
    locs = features.load_mote_locs()
    passed = readings[readings["qc_status"].eq("pass")]
    val, canary = read_split("val"), read_split("canary")
    f_train, y_train = labelled_windows(passed, SEEDS["train"], locs)
    f_val, y_val = labelled_windows(
        val[val["qc_status"].isin(features.SERVING_STATUSES)], SEEDS["val"], locs
    )
    f_can, y_can = labelled_windows(
        canary[canary["qc_status"].isin(features.SERVING_STATUSES)],
        SEEDS["canary"],
        locs,
    )

    model = HistGradientBoostingClassifier(
        **PARAMS, categorical_features="from_dtype", random_state=0
    )
    model.fit(features.model_input(f_train), y_train)

    val_score = model.predict_proba(features.model_input(f_val))[:, 1]
    precision, recall, thresholds = precision_recall_curve(y_val, val_score)
    f1 = 2 * precision * recall / np.maximum(precision + recall, 1e-9)
    threshold = float(thresholds[np.argmax(f1[:-1])])
    canary_pred = model.predict_proba(features.model_input(f_can))[:, 1] >= threshold

    clean = features.build(passed, locs)
    keys = passed[["moteid", "event_ts", "temperature"]].sort_values(
        ["moteid", "event_ts"]
    )
    data_version = hashlib.sha256(
        hash_pandas_object(keys, index=False).to_numpy()  # ty: ignore[not-callable]
    ).hexdigest()[:16]
    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run() as run:
        mlflow.log_params(
            {
                **PARAMS,
                "threshold": threshold,
                "source": source,
                "features": features.MODEL_FEATURES,
                "train_windows": len(f_train),
                "data_version": data_version,
            }
        )
        mlflow.log_metrics(
            {
                "val_f1": float(f1.max()),
                "canary_f1": f1_score(y_can, canary_pred),
                "canary_precision": precision_score(
                    y_can, canary_pred, zero_division=0
                ),
                "canary_recall": recall_score(y_can, canary_pred),
                "canary_fault_rate": float(y_can.mean()),
            }
        )
        stats = clean[features.MODEL_FEATURES[1:]]
        mlflow.log_dict(
            {"mean": stats.mean().to_dict(), "std": stats.std().to_dict()},
            registry.FEATURE_STATS,
        )
        sample = clean.sample(min(len(clean), 20_000), random_state=0)
        mlflow.log_dict(
            {c: sample[c].dropna().tolist() for c in features.FEATURES},
            registry.REFERENCE,
        )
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


def retrain(end: datetime) -> tuple[str, bool]:
    """Retrain on the last `retrain_days` of passed data up to `end`.

    While the stream is younger than that, the end of the train split tops it up.
    Windows production flagged as faulty are left out.
    """
    span = timedelta(days=settings.retrain_days)
    with psycopg.connect() as conn:
        recent = features.load_readings(
            conn, end - span, end, features.TRAINING_STATUSES
        )
        flagged = set(
            conn.execute(
                """SELECT moteid, window_start FROM predictions
                   WHERE is_fault AND window_start >= %s AND window_start < %s""",
                (end - span, end),
            ).fetchall()
        )
    window = recent["event_ts"].dt.floor(features.WINDOW)
    recent = recent[
        [key not in flagged for key in zip(recent["moteid"], window, strict=True)]
    ]

    covered = (
        (recent["event_ts"].max() - recent["event_ts"].min()).to_pytimedelta()
        if len(recent)
        else timedelta(0)
    )
    manifest = json.loads((settings.data_dir / "splits" / "manifest.json").read_text())
    history = read_split(
        "train",
        since=datetime.fromisoformat(manifest["train"]["to"]) - (span - covered),
    )
    readings = pd.concat([history, recent.assign(qc_status="pass")], ignore_index=True)
    version = train_and_register(readings, source=f"retrain@{end:%Y-%m-%dT%H:%M}")
    return version, registry.gate(version)
