import json
import warnings
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import psycopg

from labsense.config import settings
from labsense.contract import PLAUSIBLE_TEMPERATURE

WINDOW = timedelta(minutes=5)
K_NEIGHBOURS = 5
# Healthy motes stayed within 12.6 C of the room median in 99.99 % of windows.
MAX_NEIGHBOUR_SPREAD = 15.0
FEATURES = [
    "temp_mean",
    "temp_std",
    "temp_range",
    "hum_mean",
    "volt_mean",
    "n_readings",
    "temp_delta",
    "temp_diff_nb",
    "hum_diff_nb",
]
MODEL_FEATURES = [
    "moteid",
    "temp_diff_nb",
    "hum_diff_nb",
    "temp_std",
    "temp_range",
    "temp_delta",
    "volt_mean",
]
SERVING_STATUSES = ("pending", "pass", "quarantine")
TRAINING_STATUSES = ("pass",)


def load_mote_locs() -> pd.DataFrame:
    return pd.read_csv(
        settings.data_dir / "mote_locs.txt",
        sep=" ",
        names=["moteid", "x", "y"],
        index_col="moteid",
    ).sort_index()


def build(readings: pd.DataFrame, locs: pd.DataFrame) -> pd.DataFrame:
    """One row per (moteid, window_start), from the given readings only.

    Callers choose the readings, so they control point-in-time correctness.
    """
    r = readings.assign(window_start=readings["event_ts"].dt.floor(WINDOW))
    f = (
        r.groupby(["moteid", "window_start"])
        .agg(
            temp_mean=("temperature", "mean"),
            temp_std=("temperature", "std"),
            temp_min=("temperature", "min"),
            temp_max=("temperature", "max"),
            hum_mean=("humidity", "mean"),
            volt_mean=("voltage", "mean"),
            n_readings=("temperature", "size"),
        )
        .reset_index()
    )
    f["temp_std"] = f["temp_std"].fillna(0.0)
    f["temp_range"] = f["temp_max"] - f["temp_min"]

    previous = f.groupby("moteid")[["window_start", "temp_mean"]].shift()
    consecutive = previous["window_start"].eq(f["window_start"] - WINDOW)
    f["temp_delta"] = (f["temp_mean"] - previous["temp_mean"]).where(consecutive)

    plausible = f["temp_mean"].between(*PLAUSIBLE_TEMPERATURE)
    room = (
        f["temp_mean"].where(plausible).groupby(f["window_start"]).transform("median")
    )
    # Relative to the room, so a warmer room (C05) keeps the same references.
    reference = plausible & (f["temp_mean"] - room).abs().le(MAX_NEIGHBOUR_SPREAD)
    f["temp_diff_nb"] = f["temp_mean"] - _neighbour_median(
        f, "temp_mean", reference, locs
    )
    f["hum_diff_nb"] = f["hum_mean"] - _neighbour_median(f, "hum_mean", reference, locs)
    return f[["moteid", "window_start", *FEATURES]]


def _neighbour_median(
    f: pd.DataFrame, column: str, reference: pd.Series, locs: pd.DataFrame
) -> pd.Series:
    """Median of `column` over the K nearest motes with a `reference` value.

    Silent (C06) and outlying motes are skipped for the next nearest one; the median
    keeps one broken neighbour from dragging the others' features.
    """
    wide = (
        f.assign(value=f[column].where(reference))
        .pivot(index="window_start", columns="moteid", values="value")
        .reindex(columns=locs.index)
    )
    values = wide.to_numpy()
    xy = locs[["x", "y"]].to_numpy()
    distance = np.linalg.norm(xy[:, None, :] - xy[None, :, :], axis=-1)
    median = np.full_like(values, np.nan)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        for i in range(len(locs)):
            nb = values[:, np.argsort(distance[i])[1:]]
            present = ~np.isnan(nb)
            nb = np.where(
                present & (present.cumsum(axis=1) <= K_NEIGHBOURS), nb, np.nan
            )
            median[:, i] = np.nanmedian(nb, axis=1)
    long = pd.DataFrame(median, index=wide.index, columns=wide.columns).reset_index()
    long = long.melt(id_vars="window_start", var_name="moteid", value_name="nb")
    return f[["window_start", "moteid"]].merge(long, how="left")["nb"].set_axis(f.index)


def load_readings(
    conn: psycopg.Connection,
    start: datetime,
    end: datetime,
    statuses: tuple[str, ...],
    as_of: datetime | None = None,
) -> pd.DataFrame:
    """Readings with event_ts in [start, end) already ingested at `as_of`."""
    cur = conn.execute(
        """SELECT msg_id, moteid, event_ts, epoch, temperature, humidity, voltage
           FROM readings
           WHERE event_ts >= %s AND event_ts < %s AND qc_status = ANY(%s)
             AND ingested_at <= coalesce(%s, now())""",
        (start, end, list(statuses), as_of),
    )
    return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description or []])


def compute(
    conn: psycopg.Connection,
    start: datetime,
    end: datetime,
    statuses: tuple[str, ...] = SERVING_STATUSES,
    as_of: datetime | None = None,
) -> pd.DataFrame:
    """Features for windows starting in [start, end).

    Reads one extra window back for temp_delta.
    """
    readings = load_readings(conn, start - WINDOW, end, statuses, as_of)
    if readings.empty:
        return pd.DataFrame(columns=["moteid", "window_start", *FEATURES])
    f = build(readings, load_mote_locs())
    return f[f["window_start"] >= start].reset_index(drop=True)


def upsert(conn: psycopg.Connection, f: pd.DataFrame) -> None:
    values = f[FEATURES].astype(object).where(f[FEATURES].notna(), None)
    rows = [
        (int(m), ts.to_pydatetime(), json.dumps(v))
        for m, ts, v in zip(
            f["moteid"], f["window_start"], values.to_dict("records"), strict=True
        )
    ]
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO features (moteid, window_start, data) VALUES (%s, %s, %s)
               ON CONFLICT (moteid, window_start)
               DO UPDATE SET data = EXCLUDED.data, computed_at = now()""",
            rows,
        )


def model_input(f: pd.DataFrame) -> pd.DataFrame:
    """MODEL_FEATURES with moteid as a fixed categorical, as models expect."""
    x = f[MODEL_FEATURES].copy()
    x["moteid"] = pd.Categorical(x["moteid"], categories=range(1, 55))
    return x.astype({c: "float64" for c in MODEL_FEATURES if c != "moteid"})
