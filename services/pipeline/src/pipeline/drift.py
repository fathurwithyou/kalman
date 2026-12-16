from datetime import datetime

import mlflow.artifacts
import numpy as np
import psycopg
from mlflow import MlflowClient
from prefect import task
from scipy.stats import ks_2samp

from common import features, registry
from common.config import settings


@task(retries=2, retry_delay_seconds=5)
def check_drift(end: datetime) -> bool:
    """Per feature: PSI on reference deciles, confirmed by the KS statistic.

    Compares the last `drift_window` of served features with the production model's
    training sample.
    """
    run_id = (
        MlflowClient()
        .get_model_version_by_alias(settings.model_name, "production")
        .run_id
    )
    reference = mlflow.artifacts.load_dict(f"runs:/{run_id}/{registry.REFERENCE}")
    start = end - settings.drift_window
    with psycopg.connect() as conn:
        rows = conn.execute(
            "SELECT data FROM features WHERE window_start >= %s AND window_start < %s",
            (start, end),
        ).fetchall()
        if len(rows) < settings.drift_min_windows:
            return False
        dicts = [data for (data,) in rows]
        report = []
        for name in features.FEATURES:
            ref = np.asarray(reference[name], dtype=float)
            cur = np.asarray(
                [d[name] for d in dicts if d.get(name) is not None], dtype=float
            )
            edges = np.unique(np.quantile(ref, np.linspace(0, 1, 11)))
            shares = [
                np.histogram(np.clip(x, edges[0], edges[-1]), edges)[0] / len(x)
                for x in (ref, cur)
            ]
            expected, actual = np.clip(shares, 1e-4, None)
            psi = float(np.sum((actual - expected) * np.log(actual / expected)))
            ks = float(ks_2samp(ref, cur).statistic)
            report.append(
                (
                    start,
                    end,
                    name,
                    psi,
                    ks,
                    psi > settings.psi_threshold and ks > settings.ks_threshold,
                )
            )
        conn.cursor().executemany(
            """INSERT INTO drift_reports
                   (window_from, window_to, feature, psi, ks, drifted)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            report,
        )
    return any(drifted for *_, drifted in report)
