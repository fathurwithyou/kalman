from datetime import datetime, timedelta

import duckdb
import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier

from common import features, registry
from common.config import settings
from ingest.validate import _write_archive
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
    assert features.nrows(tbl) > 0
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
    assert min(features.to_py(tbl["event_ts"])) >= cutoff
    assert set(features.to_py(tbl["qc_status"])) <= {"pass", "quarantine", "drop"}


def test_duckdb_hive_parquet_archive_round_trip(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "raw_uri", str(tmp_path))
    _write_archive(
        [
            {
                "msg_id": "sess1-1",
                "stream_seq": 1,
                "sent_at": "2004-03-17T00:00:00+00:00",
                "received_at": "2004-03-17T00:00:01+00:00",
                "line": "raw-1",
                "event_date": "2004-03-17",
                "event_hour": "00",
            },
            {
                "msg_id": "sess1-2",
                "stream_seq": 2,
                "sent_at": "2004-03-17T01:00:00+00:00",
                "received_at": "2004-03-17T01:00:01+00:00",
                "line": "raw-2",
                "event_date": "2004-03-17",
                "event_hour": "01",
            },
        ]
    )
    with duckdb.connect() as con:
        ((count,),) = con.sql(
            f"""
            SELECT count(DISTINCT msg_id)
            FROM read_parquet('{tmp_path}/**/*.parquet', hive_partitioning=true)
            WHERE starts_with(msg_id, 'sess1-')
            """
        ).fetchall()
    assert count == 2


def test_labelled_windows_and_model_score_end_to_end():
    locs = features.load_mote_locs()
    cutoff = datetime(2004, 3, 16, 12, 0)
    tbl = read_split("canary", since=cutoff)
    passed = features.filter_table(tbl, tbl["qc_status"] == "pass")
    f, y = labelled_windows(passed, seed=7, locs=locs)
    assert features.nrows(f) == len(y)
    assert features.nrows(f) > 0
    assert set(np.unique(y)) <= {0, 1}

    est = HistGradientBoostingClassifier(
        **{**PARAMS, "max_iter": 20}, categorical_features=[0], random_state=0
    )
    est.fit(features.model_input(f), y)
    pm = registry.ProductionModel(
        version="1", estimator=est, threshold=0.5, stats={"mean": {}, "std": {}}
    )
    sample = {k: v[:10] for k, v in f.items()}
    scored = pm.score(sample)
    assert features.nrows(scored) == 10
    scores = scored["fault_score"]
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
