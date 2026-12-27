from datetime import datetime, timedelta

import numpy as np

from common import features, tables
from common.tables import Table

LOCS = features.load_mote_locs()
LOC_MOTES = LOCS["moteid"].tolist()
LOC_X = LOCS["x"]
LOC_Y = LOCS["y"]


def room(
    minutes: int = 30,
    offsets: dict[int, float] | None = None,
    silent: tuple[int, ...] = (),
) -> Table:
    start = datetime(2004, 3, 17)
    ts = [start + timedelta(seconds=30 * k) for k in range(minutes * 2)]
    motes = [m for m in LOC_MOTES if m not in silent]
    offsets = offsets or {}
    mote_col, ts_col, temp_col = [], [], []
    for m in motes:
        t_val = 20.0 + offsets.get(m, 0.0)
        for t in ts:
            mote_col.append(m)
            ts_col.append(t)
            temp_col.append(t_val)
    n = len(mote_col)
    return {
        "moteid": np.array(mote_col, dtype=np.int64),
        "event_ts": np.array(ts_col, dtype="datetime64[us]"),
        "temperature": np.array(temp_col, dtype=np.float64),
        "humidity": np.full(n, 40.0, dtype=np.float64),
        "voltage": np.full(n, 2.6, dtype=np.float64),
    }


def nearest(moteid: int) -> int:
    i = LOC_MOTES.index(moteid)
    distance = np.hypot(LOC_X - LOC_X[i], LOC_Y - LOC_Y[i])
    return int(LOC_MOTES[int(np.argsort(distance)[1])])


def mean_by_mote(windows: Table, col: str) -> dict[int, float]:
    buckets: dict[int, list[float]] = {}
    for m, v in zip(windows["moteid"].tolist(), windows[col].tolist(), strict=True):
        if v is not None:
            buckets.setdefault(int(m), []).append(float(v))
    return {m: float(np.mean(vs)) for m, vs in buckets.items()}


def test_one_window_per_mote_and_window():
    windows = features.build(room(minutes=30), LOCS)
    assert len(windows["moteid"]) == len(LOCS["moteid"]) * 6
    assert list(windows.keys()) == ["moteid", "window_start", *features.FEATURES]
    assert np.all(windows["n_readings"] == 10)


def test_point_in_time_later_data_never_changes_earlier_windows():
    r = room(minutes=30, offsets={12: 4.0})
    cutoff = np.datetime64(datetime(2004, 3, 17, 0, 15), "us")
    early = features.build(tables.where(r, r["event_ts"] < cutoff), LOCS)
    full = features.build(r, LOCS)
    full_before = tables.where(full, full["window_start"] < cutoff)
    assert list(early.keys()) == list(full_before.keys())
    assert len(early["moteid"]) == len(full_before["moteid"])
    for col in early:
        if np.issubdtype(early[col].dtype, np.floating):
            assert np.allclose(
                tables.to_float(early[col]),
                tables.to_float(full_before[col]),
                equal_nan=True,
            )
        else:
            assert early[col].tolist() == full_before[col].tolist()


def test_temp_delta_needs_the_previous_window():
    r = room(minutes=15)
    gap = tables.where(
        r,
        (r["event_ts"] < np.datetime64(datetime(2004, 3, 17, 0, 5), "us"))
        | (r["event_ts"] >= np.datetime64(datetime(2004, 3, 17, 0, 10), "us")),
    )
    windows = features.build(gap, LOCS)
    by_key = {
        (int(m), w): d
        for m, w, d in zip(
            windows["moteid"].tolist(),
            windows["window_start"].tolist(),
            windows["temp_delta"].tolist(),
            strict=True,
        )
    }
    assert by_key[(1, datetime(2004, 3, 17, 0, 10))] is None


def test_faulty_sensor_stands_out_but_does_not_drag_its_neighbours():
    means = mean_by_mote(features.build(room(offsets={12: 4.0}), LOCS), "temp_diff_nb")
    assert means[12] == 4.0
    assert means[nearest(12)] == 0.0


def test_implausible_neighbour_is_not_a_reference():
    means = mean_by_mote(
        features.build(room(offsets={12: 100.0}), LOCS), "temp_diff_nb"
    )
    assert means[12] == 100.0
    assert all(v == 0.0 for m, v in means.items() if m != 12)


def test_warmer_room_keeps_the_same_neighbour_references():
    i = LOC_MOTES.index(12)
    dist2 = (LOC_X - LOC_X[i]) ** 2 + (LOC_Y - LOC_Y[i]) ** 2
    broken = [LOC_MOTES[int(j)] for j in np.argsort(dist2)[1:4]]
    r = room(offsets=dict.fromkeys(broken, 37.0))
    cool = features.build(r, LOCS)
    warm = features.build({**r, "temperature": r["temperature"] + 5.0}, LOCS)
    assert np.allclose(
        tables.to_float(cool["temp_diff_nb"]),
        tables.to_float(warm["temp_diff_nb"]),
        equal_nan=True,
    )
    mote12 = cool["temp_diff_nb"][cool["moteid"] == 12].tolist()
    assert all(v == 0.0 for v in mote12)


def test_silent_neighbour_is_skipped_not_counted_as_missing():
    silent = nearest(12)
    means = mean_by_mote(
        features.build(room(offsets={12: 4.0}, silent=(silent,)), LOCS), "temp_diff_nb"
    )
    assert silent not in means
    assert means[12] == 4.0


def test_model_input_has_expected_shape_and_dtype():
    windows = features.build(room(minutes=5), LOCS)
    x = features.model_input(windows)
    assert x.shape == (len(windows["moteid"]), len(features.MODEL_FEATURES))
    assert x.dtype == np.float64
    assert set(x[:, 0].astype(int)) == set(LOC_MOTES)
