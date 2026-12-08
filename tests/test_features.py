import numpy as np
import pandas as pd

from labsense import features

LOCS = features.load_mote_locs()


def room(
    minutes: int = 30,
    offsets: dict[int, float] | None = None,
    silent: tuple[int, ...] = (),
) -> pd.DataFrame:
    """Every mote reading 20 C (+ its offset) and 40 % every 30 s."""
    ts = pd.date_range("2004-03-17", periods=minutes * 2, freq="30s")
    motes = [m for m in LOCS.index if m not in silent]
    r = pd.DataFrame(
        [(m, t) for m in motes for t in ts], columns=["moteid", "event_ts"]
    )
    r["temperature"] = 20.0 + r["moteid"].map(offsets or {}).fillna(0.0)
    return r.assign(humidity=40.0, voltage=2.6)


def nearest(moteid: int) -> int:
    distance = np.hypot(*(LOCS[["x", "y"]] - LOCS.loc[moteid, ["x", "y"]]).to_numpy().T)
    return int(LOCS.index[np.argsort(distance)[1]])


def test_one_window_per_mote_and_window():
    f = features.build(room(minutes=30), LOCS)
    assert len(f) == len(LOCS) * 6
    assert list(f.columns) == ["moteid", "window_start", *features.FEATURES]
    assert (f["n_readings"] == 10).all()


def test_point_in_time_later_data_never_changes_earlier_windows():
    r = room(minutes=30, offsets={12: 4.0})
    cutoff = pd.Timestamp("2004-03-17 00:15")
    early = features.build(r[r["event_ts"] < cutoff], LOCS)
    full = features.build(r, LOCS)
    pd.testing.assert_frame_equal(
        early, full[full["window_start"] < cutoff].reset_index(drop=True)
    )


def test_temp_delta_needs_the_previous_window():
    r = room(minutes=15)
    gap = r[
        (r["event_ts"] < "2004-03-17 00:05") | (r["event_ts"] >= "2004-03-17 00:10")
    ]
    f = features.build(gap, LOCS).set_index(["moteid", "window_start"])["temp_delta"]
    assert pd.isna(f[(1, pd.Timestamp("2004-03-17 00:10"))])


def test_faulty_sensor_stands_out_but_does_not_drag_its_neighbours():
    f = (
        features.build(room(offsets={12: 4.0}), LOCS)
        .groupby("moteid")["temp_diff_nb"]
        .mean()
    )
    assert f[12] == 4.0
    assert f[nearest(12)] == 0.0


def test_implausible_neighbour_is_not_a_reference():
    f = (
        features.build(room(offsets={12: 100.0}), LOCS)
        .groupby("moteid")["temp_diff_nb"]
        .mean()
    )
    assert f[12] == 100.0
    assert (f.drop(12) == 0.0).all()


def test_warmer_room_keeps_the_same_neighbour_references():
    xy = LOCS[["x", "y"]]
    broken = ((xy - xy.loc[12]) ** 2).sum(axis=1).sort_values().index[1:4]
    r = room(offsets=dict.fromkeys(broken, 37.0))  # 57 C, crosses 60 C when warmed
    cool = features.build(r, LOCS)
    warm = features.build(r.assign(temperature=r["temperature"] + 5.0), LOCS)
    pd.testing.assert_series_equal(cool["temp_diff_nb"], warm["temp_diff_nb"])
    assert (cool.set_index("moteid").loc[12, "temp_diff_nb"] == 0.0).all()


def test_silent_neighbour_is_skipped_not_counted_as_missing():
    silent = nearest(12)
    f = (
        features.build(room(offsets={12: 4.0}, silent=(silent,)), LOCS)
        .groupby("moteid")["temp_diff_nb"]
        .mean()
    )
    assert silent not in f.index
    assert f[12] == 4.0


def test_model_input_has_fixed_categories():
    x = features.model_input(features.build(room(minutes=5), LOCS))
    assert list(x.columns) == features.MODEL_FEATURES
    assert list(x["moteid"].cat.categories) == list(range(1, 55))
