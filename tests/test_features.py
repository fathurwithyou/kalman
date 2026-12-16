from datetime import datetime, timedelta

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from common import features

LOCS = features.load_mote_locs()
LOC_MOTES = LOCS["moteid"].to_pylist()
LOC_X = LOCS["x"].to_numpy(zero_copy_only=False)
LOC_Y = LOCS["y"].to_numpy(zero_copy_only=False)


def room(
    minutes: int = 30,
    offsets: dict[int, float] | None = None,
    silent: tuple[int, ...] = (),
) -> pa.Table:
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
    return pa.table(
        {
            "moteid": pa.array(mote_col, type=pa.int64()),
            "event_ts": pa.array(ts_col, type=pa.timestamp("us")),
            "temperature": pa.array(temp_col, type=pa.float64()),
            "humidity": pa.array([40.0] * n, type=pa.float64()),
            "voltage": pa.array([2.6] * n, type=pa.float64()),
        }
    )


def nearest(moteid: int) -> int:
    i = LOC_MOTES.index(moteid)
    distance = np.hypot(LOC_X - LOC_X[i], LOC_Y - LOC_Y[i])
    return int(LOC_MOTES[int(np.argsort(distance)[1])])


def mean_by_mote(f: pa.Table, col: str) -> dict[int, float]:
    buckets: dict[int, list[float]] = {}
    for m, v in zip(f["moteid"].to_pylist(), f[col].to_pylist(), strict=True):
        if v is not None:
            buckets.setdefault(int(m), []).append(float(v))
    return {m: float(np.mean(vs)) for m, vs in buckets.items()}


def test_one_window_per_mote_and_window():
    f = features.build(room(minutes=30), LOCS)
    assert f.num_rows == LOCS.num_rows * 6
    assert f.column_names == ["moteid", "window_start", *features.FEATURES]
    assert all(n == 10 for n in f["n_readings"].to_pylist())


def test_point_in_time_later_data_never_changes_earlier_windows():
    r = room(minutes=30, offsets={12: 4.0})
    cutoff = datetime(2004, 3, 17, 0, 15)
    early = features.build(r.filter(pc.field("event_ts") < cutoff), LOCS)
    full = features.build(r, LOCS)
    full_before = full.filter(pc.field("window_start") < cutoff)
    assert early.column_names == full_before.column_names
    assert early.num_rows == full_before.num_rows
    for col in early.column_names:
        if pa.types.is_floating(early.schema.field(col).type):
            a = early[col].to_numpy(zero_copy_only=False)
            b = full_before[col].to_numpy(zero_copy_only=False)
            assert np.allclose(a, b, equal_nan=True)
        else:
            assert early[col].to_pylist() == full_before[col].to_pylist()


def test_temp_delta_needs_the_previous_window():
    r = room(minutes=15)
    gap = r.filter(
        (pc.field("event_ts") < datetime(2004, 3, 17, 0, 5))
        | (pc.field("event_ts") >= datetime(2004, 3, 17, 0, 10))
    )
    f = features.build(gap, LOCS)
    by_key = {
        (int(m), w): d
        for m, w, d in zip(
            f["moteid"].to_pylist(),
            f["window_start"].to_pylist(),
            f["temp_delta"].to_pylist(),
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
    warm_temp = pa.array(
        r["temperature"].to_numpy(zero_copy_only=False) + 5.0, type=pa.float64()
    )
    warm = features.build(
        r.set_column(r.schema.get_field_index("temperature"), "temperature", warm_temp),
        LOCS,
    )
    assert np.allclose(
        cool["temp_diff_nb"].to_numpy(zero_copy_only=False),
        warm["temp_diff_nb"].to_numpy(zero_copy_only=False),
        equal_nan=True,
    )
    mote12 = cool.filter(pc.field("moteid") == 12)["temp_diff_nb"].to_pylist()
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
    assert x.shape == (f.num_rows, len(features.MODEL_FEATURES))
    assert x.dtype == np.float64
    assert set(x[:, 0].astype(int)) == set(LOC_MOTES)
