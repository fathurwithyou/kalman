from datetime import datetime

import duckdb
import numpy as np
from fastapi.testclient import TestClient

from common import features, registry, tables
from common.config import settings
from ingest.validate import write_archive
from serving.app import app
from training import labels, splits
from training.train import new_model


def test_duckdb_read_split_respects_since_cutoff_and_quality():
    cutoff = datetime(2004, 3, 16, 22, 0)
    tbl = splits.read("canary", since=cutoff)
    assert len(tbl["moteid"]) > 0
    assert set(tbl.keys()) == {
        "moteid",
        "event_ts",
        "epoch",
        "temperature",
        "humidity",
        "voltage",
        "qc_status",
        "qc_reason",
    }
    assert min(tbl["event_ts"].tolist()) >= cutoff
    assert set(tbl["qc_status"].tolist()) <= {"pass", "quarantine", "drop"}


def test_duckdb_hive_parquet_archive_round_trip(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "raw_uri", str(tmp_path))
    write_archive(
        [
            ("s-1", 1, None, "now", "raw-1", datetime(2004, 3, 17, 1, 5)),
            ("s-2", 2, None, "now", "raw-2", None),
        ]
    )
    with duckdb.connect() as con:
        rows = con.sql(
            f"""SELECT msg_id, line, event_date, event_hour
                FROM read_parquet('{tmp_path}/**/*.parquet', hive_types_autocast=false)
                ORDER BY stream_seq"""
        ).fetchall()
    assert rows == [
        ("s-1", "raw-1", "2004-03-17", "01"),
        ("s-2", "raw-2", "unknown", "unknown"),
    ]


def test_a_trained_model_answers_the_prediction_api():
    locs = features.load_mote_locs()
    readings = splits.read("canary", since=datetime(2004, 3, 16, 12, 0))
    passed = tables.where(readings, readings["qc_status"] == "pass")
    windows, y = labels.label_windows(passed, seed=7, locs=locs)
    assert len(windows["moteid"]) == len(y) > 0
    assert set(np.unique(y)) <= {0, 1}

    client = TestClient(app)
    app.state.model = None
    assert client.get("/healthz").status_code == 503
    app.state.model = registry.ProductionModel(
        version="1",
        estimator=new_model().fit(features.model_input(windows), y),
        threshold=0.5,
        stats={"mean": {}, "std": {}},
    )
    window = {
        "moteid": 29,
        "window_start": "2004-03-18T10:00:00",
        "values": {"temp_std": 0.4, "temp_range": 1.1, "temp_delta": None},
    }
    (prediction,) = client.post("/predict", json=[window]).json()
    assert client.get("/healthz").json() == {"model_version": "1"}
    assert prediction["moteid"] == 29 and prediction["model_version"] == "1"
    assert prediction["is_fault"] == (prediction["fault_score"] >= 0.5)
    assert client.post("/predict", json=[]).json() == []
