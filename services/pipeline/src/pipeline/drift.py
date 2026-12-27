from datetime import datetime

import mlflow.artifacts
import numpy as np
import psycopg
from mlflow import MlflowClient
from prefect import task
from scipy.special import rel_entr
from scipy.stats import ks_2samp

from common import registry
from common.config import settings


def psi(reference: np.ndarray, current: np.ndarray) -> float:
    edges = np.unique(np.quantile(reference, np.linspace(0, 1, 11)))
    shares = [
        np.histogram(np.clip(x, edges[0], edges[-1]), edges)[0] / len(x)
        for x in (reference, current)
    ]
    expected, actual = np.clip(shares, 1e-4, None)
    return float((rel_entr(actual, expected) + rel_entr(expected, actual)).sum())


@task(retries=2, retry_delay_seconds=5)
def check_drift(end: datetime) -> bool:
    client, name = MlflowClient(), settings.model_name
    version = client.get_registered_model(name).aliases.get("production")
    if version is None:
        return False
    run_id = client.get_model_version(name, version).run_id
    reference = mlflow.artifacts.load_dict(f"runs:/{run_id}/{registry.REFERENCE}")
    start = end - settings.drift_window
    with psycopg.connect() as conn, conn.cursor() as cur:
        served = cur.execute(
            t"""SELECT key, array_agg(value::float8)
                FROM features, jsonb_each_text(data)
                WHERE window_start >= {start} AND window_start < {end}
                  AND value IS NOT NULL
                GROUP BY key"""
        ).fetchall()
        if max((len(v) for _, v in served), default=0) < settings.drift_min_windows:
            return False
        report = [
            (
                start,
                end,
                feature,
                shift := psi(np.array(reference[feature]), np.array(values)),
                ks := float(ks_2samp(reference[feature], values).statistic),
                shift > settings.psi_threshold and ks > settings.ks_threshold,
            )
            for feature, values in served
        ]
        cur.executemany(
            """INSERT INTO drift_reports
                   (window_from, window_to, feature, psi, ks, drifted)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            report,
        )
    return any(drifted for *_, drifted in report)
