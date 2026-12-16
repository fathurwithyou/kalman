from datetime import datetime, timedelta

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from sklearn.ensemble import HistGradientBoostingClassifier

from common import features, registry
from serving import app as serving_app
from training.labels import labelled_windows
from training.train import PARAMS, read_split


def test_floor_dt_aligns_windows_and_hours():
    dt = datetime(2004, 3, 17, 10, 17, 42, 500000)
    assert features.floor_dt(dt, features.WINDOW) == datetime(2004, 3, 17, 10, 15)
    assert features.floor_dt(dt, timedelta(hours=1)) == datetime(2004, 3, 17, 10, 0)


def test_duckdb_read_split_respects_since_cutoff_and_quality():
    cutoff = datetime(2004, 3, 16, 22, 0)
    tbl = read_split("canary", since=cutoff)
    assert tbl.num_rows > 0
    assert set(tbl.column_names) == {
        "moteid",
        "event_ts",
        "epoch",
        "temperature",
        "humidity",
        "voltage",
        "qc_status",
        "qc_reason",
    }
    assert min(tbl["event_ts"].to_pylist()) >= cutoff
    assert set(tbl["qc_status"].to_pylist()) <= {"pass", "quarantine", "drop"}


def test_labelled_windows_and_model_score_end_to_end():
    locs = features.load_mote_locs()
    cutoff = datetime(2004, 3, 16, 12, 0)
    tbl = read_split("canary", since=cutoff)
    passed = tbl.filter(pc.field("qc_status") == "pass")
    f, y = labelled_windows(passed, seed=7, locs=locs)
    assert f.num_rows == len(y)
    assert f.num_rows > 0
    assert set(np.unique(y)) <= {0, 1}

    est = HistGradientBoostingClassifier(
        **{**PARAMS, "max_iter": 20}, categorical_features=[0], random_state=0
    )
    est.fit(features.model_input(f), y)
    pm = registry.ProductionModel(
        version="1", estimator=est, threshold=0.5, stats={"mean": {}, "std": {}}
    )
    scored = pm.score(f.slice(0, 10))
    assert scored.num_rows == 10
    scores = scored["fault_score"].to_numpy(zero_copy_only=False)
    assert np.all((scores >= 0.0) & (scores <= 1.0))

    prev = serving_app.model
    serving_app.model = pm
    try:
        resp = serving_app.predict(
            [
                serving_app.Window(
                    moteid=29,
                    window_start=datetime(2004, 3, 18, 10, 0),
                    values={
                        "temp_std": 0.4,
                        "temp_range": 1.1,
                        "temp_delta": None,
                        "temp_diff_nb": 4.0,
                        "hum_diff_nb": 0.5,
                        "volt_mean": 2.6,
                    },
                )
            ]
        )
    finally:
        serving_app.model = prev
    assert len(resp) == 1
    assert resp[0]["moteid"] == 29
    assert resp[0]["model_version"] == "1"
    assert isinstance(resp[0]["is_fault"], bool)
    assert 0.0 <= resp[0]["fault_score"] <= 1.0
    assert pa.Table.from_pylist(resp).num_rows == 1
