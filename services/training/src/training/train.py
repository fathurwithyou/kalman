import hashlib
import json
from datetime import datetime, timedelta

import duckdb
import mlflow
import mlflow.sklearn
import numpy as np
import psycopg
import pyarrow as pa
import pyarrow.compute as pc
import skops.io
from mlflow import MlflowClient
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import (
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
)

from common import features, registry
from common.config import settings
from common.contract import CONTRACT_RANGE, PERIOD, apply_quality
from training.labels import labelled_windows

EXPERIMENT = "labsense"
PARAMS = {
    "learning_rate": 0.1,
    "max_iter": 300,
    "max_leaf_nodes": 31,
    "l2_regularization": 1.0,
}
SEEDS = {"train": 1, "val": 2, "canary": 3}

TRAINING_READINGS_SCHEMA = pa.schema(
    [
        ("moteid", pa.int64()),
        ("event_ts", pa.timestamp("us")),
        ("epoch", pa.int64()),
        ("temperature", pa.float64()),
        ("humidity", pa.float64()),
        ("voltage", pa.float64()),
        ("qc_status", pa.string()),
        ("qc_reason", pa.string()),
    ]
)


def read_split(name: str, since: datetime | None = None) -> pa.Table:
    """Contract-valid readings of a split from `since` on, with their qc_status.

    DuckDB streams directly from the gzipped split file and filters before parsing.
    """
    path = str(settings.data_dir / "splits" / f"{name}.txt.gz")
    cutoff = since.isoformat(sep=" ") if since else ""
    t_lo, t_hi = CONTRACT_RANGE["temperature"]
    h_lo, h_hi = CONTRACT_RANGE["humidity"]
    l_lo, l_hi = CONTRACT_RANGE["light"]
    v_lo, v_hi = CONTRACT_RANGE["voltage"]
    p_lo, p_hi = PERIOD[0].isoformat(sep=" "), PERIOD[1].isoformat(sep=" ")

    with duckdb.connect() as con:
        raw = con.sql(
            f"""
            WITH lines AS (
                SELECT string_split(rtrim(line, chr(13)), ' ') AS p
                FROM read_csv(
                    ?,
                    delim=chr(0),
                    header=false,
                    quote='',
                    escape='',
                    columns={{'line': 'VARCHAR'}}
                )
                WHERE line >= ?
            ),
            parsed AS (
                SELECT
                    TRY_CAST(p[4] AS BIGINT) AS moteid,
                    CASE
                        WHEN contains(p[2], '+') OR contains(p[2], '-') THEN NULL
                        ELSE TRY_CAST(p[1] || ' ' || p[2] AS TIMESTAMP)
                    END AS event_ts,
                    TRY_CAST(p[3] AS BIGINT) AS epoch,
                    TRY_CAST(p[5] AS DOUBLE) AS temperature,
                    TRY_CAST(p[6] AS DOUBLE) AS humidity,
                    CASE
                        WHEN p[7] = '' THEN NULL
                        ELSE TRY_CAST(p[7] AS DOUBLE)
                    END AS light,
                    (p[7] = '') AS light_empty,
                    TRY_CAST(p[8] AS DOUBLE) AS voltage
                FROM lines
                WHERE len(p) = 8
                  AND p[1] <> '' AND p[2] <> '' AND p[3] <> '' AND p[4] <> ''
                  AND p[5] <> '' AND p[6] <> '' AND p[8] <> ''
            )
            SELECT moteid, event_ts, epoch, temperature, humidity, voltage
            FROM parsed
            WHERE event_ts IS NOT NULL
              AND event_ts >= TIMESTAMP '{p_lo}'
              AND event_ts < TIMESTAMP '{p_hi}'
              AND moteid BETWEEN 1 AND 54
              AND epoch IS NOT NULL
              AND temperature BETWEEN {t_lo} AND {t_hi}
              AND humidity BETWEEN {h_lo} AND {h_hi}
              AND voltage BETWEEN {v_lo} AND {v_hi}
              AND (
                  light_empty
                  OR (light IS NOT NULL AND light BETWEEN {l_lo} AND {l_hi})
              )
            """,
            params=[path, cutoff],
        ).to_arrow_table()
    return apply_quality(raw)


def _data_version(passed: pa.Table) -> str:
    with duckdb.connect() as con:
        con.register("passed_in", passed)
        ordered = con.sql(
            """
            SELECT moteid, event_ts, temperature
            FROM passed_in
            ORDER BY moteid, event_ts
            """
        ).to_arrow_table()
    h = hashlib.sha256()
    for name in ("moteid", "event_ts", "temperature"):
        arr = ordered[name].combine_chunks()
        h.update(arr.to_numpy(zero_copy_only=False).tobytes())
    return h.hexdigest()[:16]


def _feature_stats(clean: pa.Table) -> dict[str, dict[str, float]]:
    means: dict[str, float] = {}
    stds: dict[str, float] = {}
    for col in features.MODEL_FEATURES[1:]:
        arr = clean[col].cast(pa.float64()).to_numpy(zero_copy_only=False)
        valid = arr[~np.isnan(arr)]
        means[col] = float(np.mean(valid)) if len(valid) else float("nan")
        stds[col] = float(np.std(valid, ddof=1)) if len(valid) > 1 else float("nan")
    return {"mean": means, "std": stds}


def _reference_sample(clean: pa.Table) -> dict[str, list[float]]:
    n = clean.num_rows
    if n > 20_000:
        idx = np.random.default_rng(0).choice(n, size=20_000, replace=False)
        sample = clean.take(idx)
    else:
        sample = clean
    ref: dict[str, list[float]] = {}
    for col in features.FEATURES:
        arr = sample[col].cast(pa.float64()).to_numpy(zero_copy_only=False)
        ref[col] = arr[~np.isnan(arr)].tolist()
    return ref


def train_and_register(readings: pa.Table, source: str) -> str:
    """Train on passed readings, tune on val, score canary, register a candidate."""
    locs = features.load_mote_locs()
    passed = readings.filter(pc.field("qc_status") == "pass")
    f_train, y_train = labelled_windows(passed, SEEDS["train"], locs)
    train_windows = f_train.num_rows

    model = HistGradientBoostingClassifier(
        **PARAMS, categorical_features=[0], random_state=0
    )
    model.fit(features.model_input(f_train), y_train)
    del f_train, y_train

    val = read_split("val")
    val_serving = val.filter(pc.field("qc_status").isin(features.SERVING_STATUSES))
    f_val, y_val = labelled_windows(val_serving, SEEDS["val"], locs)
    del val, val_serving
    val_score = model.predict_proba(features.model_input(f_val))[:, 1]
    precision, recall, thresholds = precision_recall_curve(y_val, val_score)
    f1 = 2 * precision * recall / np.maximum(precision + recall, 1e-9)
    threshold = float(thresholds[np.argmax(f1[:-1])])
    val_f1 = float(f1.max())
    del f_val, y_val, val_score

    canary = read_split("canary")
    canary_serving = canary.filter(
        pc.field("qc_status").isin(features.SERVING_STATUSES)
    )
    f_can, y_can = labelled_windows(canary_serving, SEEDS["canary"], locs)
    del canary, canary_serving
    canary_pred = model.predict_proba(features.model_input(f_can))[:, 1] >= threshold
    del f_can

    clean = features.build(passed, locs)
    data_version = _data_version(passed)
    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run() as run:
        mlflow.log_params(
            {
                **PARAMS,
                "threshold": threshold,
                "source": source,
                "features": features.MODEL_FEATURES,
                "train_windows": train_windows,
                "data_version": data_version,
            }
        )
        mlflow.log_metrics(
            {
                "val_f1": val_f1,
                "canary_f1": float(f1_score(y_can, canary_pred)),
                "canary_precision": float(
                    precision_score(y_can, canary_pred, zero_division=0)
                ),
                "canary_recall": float(recall_score(y_can, canary_pred)),
                "canary_fault_rate": float(y_can.mean()),
            }
        )
        mlflow.log_dict(_feature_stats(clean), registry.FEATURE_STATS)
        mlflow.log_dict(_reference_sample(clean), registry.REFERENCE)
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

    if recent.num_rows > 0 and flagged:
        keep = [
            (int(m), features.floor_dt(ts, features.WINDOW)) not in flagged
            for m, ts in zip(
                recent["moteid"].to_pylist(),
                recent["event_ts"].to_pylist(),
                strict=True,
            )
        ]
        recent = recent.filter(pa.array(keep, type=pa.bool_()))

    if recent.num_rows > 0:
        ts = recent["event_ts"].to_pylist()
        covered = max(ts) - min(ts)
    else:
        covered = timedelta(0)

    manifest = json.loads((settings.data_dir / "splits" / "manifest.json").read_text())
    history = read_split(
        "train",
        since=datetime.fromisoformat(manifest["train"]["to"]) - (span - covered),
    )

    recent_aligned = pa.table(
        {
            "moteid": recent["moteid"],
            "event_ts": recent["event_ts"],
            "epoch": recent["epoch"],
            "temperature": recent["temperature"],
            "humidity": recent["humidity"],
            "voltage": recent["voltage"],
            "qc_status": pa.array(["pass"] * recent.num_rows, type=pa.string()),
            "qc_reason": pa.array([None] * recent.num_rows, type=pa.string()),
        },
        schema=TRAINING_READINGS_SCHEMA,
    )
    history_aligned = history.select(TRAINING_READINGS_SCHEMA.names).cast(
        TRAINING_READINGS_SCHEMA
    )
    readings = pa.concat_tables([history_aligned, recent_aligned])
    version = train_and_register(readings, source=f"retrain@{end:%Y-%m-%dT%H:%M}")
    return version, registry.gate(version)
