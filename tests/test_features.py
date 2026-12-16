from datetime import datetime, timedelta

import numpy as np

from common import features
from common.contract import Table

LOCS = features.load_mote_locs()
LOC_MOTES = features.to_py(LOCS["moteid"])
LOC_X = LOCS["x"]
LOC_Y = LOCS["y"]


def room(
    minutes: int = 30,
    offsets: dict[int, float] | None = None,
    silent: tuple[int, ...] = (),
) -> Table:
    """Every mote reading 20 C (+ its offset) and 40 % every 30 s."""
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


def mean_by_mote(f: Table, col: str) -> dict[int, float]:
    buckets: dict[int, list[float]] = {}
    for m, v in zip(features.to_py(f["moteid"]), features.to_py(f[col]), strict=True):
        if v is not None:
            buckets.setdefault(int(m), []).append(float(v))
    return {m: float(np.mean(vs)) for m, vs in buckets.items()}


def test_one_window_per_mote_and_window():
    f = features.build(room(minutes=30), LOCS)
    assert features.nrows(f) == features.nrows(LOCS) * 6
    assert list(f.keys()) == ["moteid", "window_start", *features.FEATURES]
    assert np.all(f["n_readings"] == 10)


def test_point_in_time_later_data_never_changes_earlier_windows():
    r = room(minutes=30, offsets={12: 4.0})
    cutoff = np.datetime64(datetime(2004, 3, 17, 0, 15), "us")
    early = features.build(features.filter_table(r, r["event_ts"] < cutoff), LOCS)
    full = features.build(r, LOCS)
    full_before = features.filter_table(full, full["window_start"] < cutoff)
    assert list(early.keys()) == list(full_before.keys())
    assert features.nrows(early) == features.nrows(full_before)
    for col in early:
        if np.issubdtype(early[col].dtype, np.floating):
            assert np.allclose(
                features.to_float(early[col]),
                features.to_float(full_before[col]),
                equal_nan=True,
            )
        else:
            assert features.to_py(early[col]) == features.to_py(full_before[col])


def test_temp_delta_needs_the_previous_window():
    r = room(minutes=15)
    gap = features.filter_table(
        r,
        (r["event_ts"] < np.datetime64(datetime(2004, 3, 17, 0, 5), "us"))
        | (r["event_ts"] >= np.datetime64(datetime(2004, 3, 17, 0, 10), "us")),
    )
    f = features.build(gap, LOCS)
    by_key = {
        (int(m), w): d
        for m, w, d in zip(
            features.to_py(f["moteid"]),
            features.to_py(f["window_start"]),
            features.to_py(f["temp_delta"]),
            strict=True,
        )
    }
    assert by_key[(1, datetime(2004, 3, 17, 0, 10))] is None


def test_faulty_sensor_stands_out_but_does_not_drag_its_neighbours():
    f = mean_by_mote(features.build(room(offsets={12: 4.0}), LOCS), "temp_diff_nb")
    assert f[12] == 4.0
    assert f[nearest(12)] == 0.0


def test_implausible_neighbour_is_not_a_reference():
    f = mean_by_mote(features.build(room(offsets={12: 100.0}), LOCS), "temp_diff_nb")
    assert f[12] == 100.0
    assert all(v == 0.0 for m, v in f.items() if m != 12)


def test_warmer_room_keeps_the_same_neighbour_references():
    i = LOC_MOTES.index(12)
    dist2 = (LOC_X - LOC_X[i]) ** 2 + (LOC_Y - LOC_Y[i]) ** 2
    broken = [LOC_MOTES[int(j)] for j in np.argsort(dist2)[1:4]]
    r = room(offsets=dict.fromkeys(broken, 37.0))
    cool = features.build(r, LOCS)
    warm = features.build({**r, "temperature": r["temperature"] + 5.0}, LOCS)
    assert np.allclose(
        features.to_float(cool["temp_diff_nb"]),
        features.to_float(warm["temp_diff_nb"]),
        equal_nan=True,
    )
    mote12 = features.to_py(cool["temp_diff_nb"][cool["moteid"] == 12])
    assert all(v == 0.0 for v in mote12)


def test_silent_neighbour_is_skipped_not_counted_as_missing():
    silent = nearest(12)
    f = mean_by_mote(
        features.build(room(offsets={12: 4.0}, silent=(silent,)), LOCS), "temp_diff_nb"
    )
    assert silent not in f
    assert f[12] == 4.0


def test_model_input_has_expected_shape_and_dtype():
    f = features.build(room(minutes=5), LOCS)
    x = features.model_input(f)
    assert x.shape == (features.nrows(f), len(features.MODEL_FEATURES))
    assert x.dtype == np.float64
    assert set(x[:, 0].astype(int)) == set(LOC_MOTES)
