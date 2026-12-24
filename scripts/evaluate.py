"""Offline evaluation of fault detectors, judged on alerts as production raises them.

Run: uv run python scripts/evaluate.py

- False alerts are counted on the real data with nothing injected.
- Detection is measured with one isolated fault at a time (the spec's C01-C05),
  plus two fault kinds that training never injects (stuck and noisy sensor).
  For C06 a sensor goes silent and alerts it causes on others are counted.
- An alert counts for a fault only if the untouched data does not raise it too.
- Every detector gets two thresholds, both chosen on val only: the deployed one
  (best F1 on injected val) and one allowing a single false alert a day.
- Models are trained with five injection seeds; tables show mean (min-max).
- The plain rule is tuned on healthy motes, or dying ones would set its cut.
- A mote is judged until a day before it first reads above 60 C (dying battery).
"""

from collections import Counter
from collections.abc import Callable
from datetime import datetime, timedelta
from functools import cache
from typing import NamedTuple

import duckdb
import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import precision_recall_curve

from common import alerting, features
from common.config import settings
from common.contract import Table
from training.labels import NATURAL_FAULT_TEMP, labelled_windows
from training.train import PARAMS, SEEDS, read_split

TRAIN_SEEDS = (1, 11, 21, 31, 41)
PRODUCTION = {"train": None, "val": None}  # settings.fault_events per split
SPARSE = {"train": 5.0, "val": 5.0}  # injected events per day
FALSE_ALERT_BUDGET = 1.0  # per day, whole fleet
PERIODS = {"canary": 4, "stream": 2}  # test split: passes over it per fault kind
POINTS = ("deployed", "budget")  # the two thresholds of a detector
SLOT = timedelta(hours=6)  # one fault per slot
FAULT_HOURS = 3
HOUR = np.timedelta64(1, "h")

Alert = tuple[int, datetime]
# (readings, affected mask, hours since onset, rng) -> new temperature of the mask
Fault = Callable[[Table, np.ndarray, np.ndarray, np.random.Generator], np.ndarray]
Score = Callable[["Windows"], np.ndarray]


def shifted(low: float, high: float) -> Fault:
    def apply(r, mask, hours, rng):
        sign = rng.choice([-1, 1])
        return r["temperature"][mask] + sign * rng.uniform(low, high)

    return apply


def spikes(r, mask, hours, rng):
    hit = rng.random(mask.sum()) < 0.3
    return r["temperature"][mask] + hit * rng.uniform(8, 20)


def drift(r, mask, hours, rng):
    return r["temperature"][mask] + rng.uniform(4, 8) * hours / FAULT_HOURS


def stuck(r, mask, hours, rng):
    return np.full(mask.sum(), r["temperature"][mask][0])


def noisy(r, mask, hours, rng):
    return r["temperature"][mask] + rng.normal(0, rng.uniform(2, 4), mask.sum())


def room_shift(r, mask, hours, rng):
    return r["temperature"][mask] + rng.uniform(3, 7)


def room_noise(r, mask, hours, rng):
    return r["temperature"][mask] + rng.normal(0, 0.5, mask.sum())


SENSOR_FAULTS: dict[str, Fault] = {
    "offset 3-6 C (C01)": shifted(3, 6),
    "spikes (C02)": spikes,
    "drift (C03)": drift,
    "offset 1-2 C": shifted(1, 2),
    "stuck value (unseen)": stuck,
    "noisy sensor (unseen)": noisy,
}
SILENT = "silent sensor (C06)"
ROOM_CHANGES: dict[str, Fault] = {
    "noise everywhere (C04)": room_noise,
    "room warms (C05)": room_shift,
}


class Windows(NamedTuple):
    base: np.ndarray  # the model input used in production
    history: np.ndarray  # base plus past-only context
    mote: np.ndarray
    start: np.ndarray
    temp: np.ndarray
    diff: np.ndarray


class Trial(NamedTuple):
    mote: int | None  # None: the whole room
    onset: datetime


class Detector(NamedTuple):
    score: Score
    deployed: float
    budget: float


@cache
def readings(split: str) -> Table:
    statuses = (
        features.TRAINING_STATUSES if split == "train" else features.SERVING_STATUSES
    )
    table = read_split(split)
    table = features.filter_table(table, np.isin(table["qc_status"], statuses))
    table["temperature"] = features.to_float(table["temperature"])
    return table


@cache
def dying_from() -> dict[int, datetime]:
    """A day before each mote's first reading above 60 C, over the test splits."""
    out: dict[int, datetime] = {}
    for split in ("val", *PERIODS):
        r = readings(split)
        hot = r["temperature"] > NATURAL_FAULT_TEMP
        for mote, ts in zip(
            r["moteid"][hot].tolist(), r["event_ts"][hot].tolist(), strict=True
        ):
            out[mote] = min(out.get(mote, ts), ts - timedelta(days=1))
    return out


def healthy(mote: int, at: datetime) -> bool:
    return mote not in dying_from() or at < dying_from()[mote]


def healthy_mask(w: Windows) -> np.ndarray:
    return np.array(
        [healthy(m, s) for m, s in zip(w.mote.tolist(), w.start.tolist(), strict=True)]
    )


def history(f: Table) -> np.ndarray:
    """Per mote, from past windows only: last 30 minutes and last day."""
    with duckdb.connect() as con:
        con.register(
            "t",
            {
                "m": f["moteid"],
                "w": f["window_start"],
                "d": features.to_float(f["temp_diff_nb"]),
                "h": features.to_float(f["hum_diff_nb"]),
            },
        )
        columns = con.sql(
            """SELECT avg(d) OVER short, max(abs(d)) OVER short,
                      d - median(d) OVER long, h - median(h) OVER long
               FROM t
               WINDOW short AS (PARTITION BY m ORDER BY w ROWS 5 PRECEDING),
                      long AS (PARTITION BY m ORDER BY w ROWS 288 PRECEDING)
               ORDER BY m, w"""
        ).fetchnumpy()
    return np.column_stack(
        [np.ma.filled(c.astype(float), np.nan) for c in columns.values()]
    )


def windows(f: Table) -> Windows:
    base = features.model_input(f)
    return Windows(
        base=base,
        history=np.hstack([base, history(f)]),
        mote=np.asarray(f["moteid"]),
        start=np.asarray(f["window_start"], dtype="datetime64[us]"),
        temp=features.to_float(f["temp_mean"]),
        diff=np.abs(np.nan_to_num(features.to_float(f["temp_diff_nb"]))),
    )


def build(table: Table) -> Windows:
    return windows(features.build(table, features.load_mote_locs()))


def alerts(w: Windows, flag: np.ndarray, cooldown: bool = True) -> list[Alert]:
    """Production's alert rule over flagged windows of healthy motes."""
    scored = {"moteid": w.mote, "window_start": w.start, "is_fault": flag}
    sent: list[Alert] = []
    last: dict[int, datetime] = {}
    for mote, start in alerting.streak_ends(scored):
        if not healthy(mote, start):
            continue
        if cooldown and mote in last and start - last[mote] < settings.alert_cooldown:
            continue
        sent.append((mote, start))
        last[mote] = start
    return sent


def days(w: Windows) -> float:
    return len(np.unique(w.start.astype("datetime64[h]"))) / 24


def plan_trials(split: str, seed: int, room: bool) -> list[Trial]:
    """One pass: a fault in every slot, on a healthy mote that is reporting then."""
    r = readings(split)
    rng = np.random.default_rng(seed)
    at = r["event_ts"].min().astype(datetime) + timedelta(hours=1)
    end = r["event_ts"].max().astype(datetime) - SLOT
    out: list[Trial] = []
    while at < end:
        onset = at + timedelta(minutes=int(rng.integers(0, 120)))
        lo = np.datetime64(onset, "us")
        during = (r["event_ts"] >= lo) & (r["event_ts"] < lo + FAULT_HOURS * HOUR)
        motes, counts = np.unique(r["moteid"][during], return_counts=True)
        usable = [
            int(m)
            for m, n in zip(motes, counts, strict=True)
            if n >= 100 and healthy(int(m), onset + timedelta(hours=FAULT_HOURS))
        ]
        if usable:
            out.append(Trial(None if room else int(rng.choice(usable)), onset))
        at += SLOT
    return out


def silence(r: Table, plan: list[Trial]) -> Table:
    """C06: the trial's sensor sends nothing while the fault would last."""
    keep = np.ones(len(r["moteid"]), dtype=bool)
    for trial in plan:
        lo = np.datetime64(trial.onset, "us")
        during = (r["event_ts"] >= lo) & (r["event_ts"] < lo + FAULT_HOURS * HOUR)
        keep &= ~(during & (r["moteid"] == trial.mote))
    return features.filter_table(r, keep)


def inject(r: Table, plan: list[Trial], fault: Fault, seed: int) -> Table:
    rng = np.random.default_rng(seed)
    temperature = r["temperature"].copy()
    for trial in plan:
        lo = np.datetime64(trial.onset, "us")
        mask = (r["event_ts"] >= lo) & (r["event_ts"] < lo + FAULT_HOURS * HOUR)
        if trial.mote is not None:
            mask &= r["moteid"] == trial.mote
        hours = (r["event_ts"][mask] - lo) / HOUR
        temperature[mask] = fault(r, mask, hours, rng)
    return {**r, "temperature": temperature}


def in_trial(alert: Alert, trial: Trial) -> bool:
    mote, start = alert
    end = trial.onset + timedelta(hours=FAULT_HOURS) + alerting.STREAK
    return trial.mote in (None, mote) and trial.onset - features.WINDOW < start <= end


def detections(
    w: Windows, flag: np.ndarray, clean: set[Alert], plan: list[Trial]
) -> list[float | None]:
    """Minutes from onset to the first alert the fault caused, or None."""
    new = sorted(set(alerts(w, flag, cooldown=False)) - clean, key=lambda a: a[1])
    out: list[float | None] = []
    for trial in plan:
        first = next((s for m, s in new if in_trial((m, s), trial)), None)
        out.append(
            None
            if first is None
            else (first + features.WINDOW - trial.onset) / timedelta(minutes=1)
        )
    return out


def labelled(
    split: str, seed: int, per_day: float | None = None
) -> tuple[Windows, np.ndarray]:
    f, y = labelled_windows(
        readings(split), seed, features.load_mote_locs(), per_day=per_day
    )
    return windows(f), y


def best_f1_threshold(y: np.ndarray, score: np.ndarray) -> float:
    precision, recall, thresholds = precision_recall_curve(y, score)
    f1 = 2 * precision * recall / np.maximum(precision + recall, 1e-9)
    return float(thresholds[np.argmax(f1[:-1])])


def budget_threshold(w: Windows, score: np.ndarray) -> float:
    """Lowest threshold keeping the untouched val within the false-alert budget."""
    tail = 1 - np.geomspace(0.3, 1e-5, 200)
    for threshold in np.unique(np.quantile(score[healthy_mask(w)], tail)):
        if len(alerts(w, score >= threshold)) / days(w) <= FALSE_ALERT_BUDGET:
            return float(threshold)
    return float(score.max())


def detector(
    score: Score, val: tuple[Windows, np.ndarray], clean_val: Windows
) -> Detector:
    return Detector(
        score,
        deployed=best_f1_threshold(val[1], score(val[0])),
        budget=budget_threshold(clean_val, score(clean_val)),
    )


def train_detectors(seed: int, clean_val: Windows) -> dict[str, Detector]:
    out = {}
    recipes = (
        ("production", PRODUCTION, "base"),
        ("sparse injection", SPARSE, "base"),
        ("sparse + history", SPARSE, "history"),
    )
    for name, per_day, columns in recipes:
        train, y = labelled("train", seed, per_day["train"])
        model = HistGradientBoostingClassifier(
            **PARAMS, categorical_features=[0], random_state=0
        ).fit(getattr(train, columns), y)

        def score(w, model=model, columns=columns):
            return model.predict_proba(getattr(w, columns))[:, 1]

        val = labelled("val", SEEDS["val"], per_day["val"])
        out[name] = detector(score, val, clean_val)
    w, y = labelled("val", SEEDS["val"], SPARSE["val"])
    keep = healthy_mask(w)
    out["rule: abs(temp_diff_nb)"] = Detector(
        score=lambda d: d.diff,
        deployed=best_f1_threshold(y[keep], w.diff[keep]),
        budget=budget_threshold(clean_val, clean_val.diff),
    )
    return out


def moved_windows(w: Windows, clean: Windows) -> np.ndarray:
    """What a perfect detector would flag: windows the fault visibly moved."""
    keys = zip(clean.mote.tolist(), clean.start.tolist(), strict=True)
    before = dict(zip(keys, clean.temp.tolist(), strict=True))
    return np.array(
        [
            abs(temp - before.get((mote, start), temp)) >= 0.5
            for mote, start, temp in zip(
                w.mote.tolist(), w.start.tolist(), w.temp.tolist(), strict=True
            )
        ]
    )


class Results(NamedTuple):
    false_per_day: dict  # (detector, point) -> one value per model seed
    noisiest: dict  # (detector, point) -> share of those from five motes
    faults: dict  # (fault, detector, point, seed) -> delay or None, per trial
    rooms: dict  # (fault, detector, point, seed) -> alerts caused, per trial
    ceiling: dict  # fault -> delay or None, per trial


def run_trials(split: str, detectors: list[dict[str, Detector]]) -> Results:
    clean = build(readings(split))
    keys = [(name, point) for name in detectors[0] for point in POINTS]
    out = Results({k: [] for k in keys}, {k: [] for k in keys}, {}, {}, {})
    untouched = {}
    for seed, models in enumerate(detectors):
        for name, point in keys:
            d = models[name]
            flag = d.score(clean) >= getattr(d, point)
            untouched[seed, name, point] = set(alerts(clean, flag, cooldown=False))
            sent = alerts(clean, flag)
            out.false_per_day[name, point].append(len(sent) / days(clean))
            top = Counter(mote for mote, _ in sent).most_common(5)
            share = sum(n for _, n in top) / max(len(sent), 1)
            out.noisiest[name, point].append(share)

    for kind, fault in (SENSOR_FAULTS | ROOM_CHANGES).items():
        room = kind in ROOM_CHANGES
        for p in range(PERIODS[split]):
            plan = plan_trials(split, 100 + p, room)
            w = build(inject(readings(split), plan, fault, 200 + p))
            if not room:
                found = detections(w, moved_windows(w, clean), set(), plan)
                out.ceiling.setdefault(kind, []).extend(found)
            for seed, models in enumerate(detectors):
                for name, point in keys:
                    d = models[name]
                    flag = d.score(w) >= getattr(d, point)
                    before = untouched[seed, name, point]
                    key = kind, name, point, seed
                    if room:
                        new = set(alerts(w, flag)) - before
                        caused = [sum(in_trial(a, t) for a in new) for t in plan]
                        out.rooms.setdefault(key, []).extend(caused)
                    else:
                        found = detections(w, flag, before, plan)
                        out.faults.setdefault(key, []).extend(found)
    for p in range(PERIODS[split]):
        plan = plan_trials(split, 100 + p, room=False)
        w = build(silence(readings(split), plan))
        for seed, models in enumerate(detectors):
            for name, point in keys:
                d = models[name]
                flag = d.score(w) >= getattr(d, point)
                new = set(alerts(w, flag)) - untouched[seed, name, point]
                anyone = [Trial(None, t.onset) for t in plan]
                caused = [sum(in_trial(a, t) for a in new) for t in anyone]
                out.rooms.setdefault((SILENT, name, point, seed), []).extend(caused)
    return out


def spread(values: list[float], unit: str = "") -> str:
    mean, low, high = np.mean(values), min(values), max(values)
    digits = 0 if unit else 1
    return f"{mean:.{digits}f}{unit} ({low:.{digits}f}-{high:.{digits}f})"


def row(label: str, cells: list[str]) -> None:
    print("| " + " | ".join([label, *cells]) + " |")


def report(split: str, names: list[str], out: Results) -> None:
    seeds = range(len(TRAIN_SEEDS))
    for point in POINTS:
        print(f"\n### {split}, threshold: {point}\n")
        row("measure", [*names, "ceiling"])
        print("|---" * (len(names) + 2) + "|")
        cells = [spread(out.false_per_day[name, point]) for name in names]
        row("false alerts/day, nothing injected", [*cells, "0"])
        for kind, top in out.ceiling.items():
            cells = [
                spread(
                    [
                        100 * np.mean([x is not None for x in out.faults[k]])
                        for k in [(kind, name, point, seed) for seed in seeds]
                    ],
                    "%",
                )
                for name in names
            ]
            ceiling = f"{np.mean([x is not None for x in top]):.0%}"
            row(f"detected: {kind}, n={len(top)}", [*cells, ceiling])
        cells = []
        for name in names:
            delays = [
                x
                for kind in out.ceiling
                for seed in seeds
                for x in out.faults[kind, name, point, seed]
                if x is not None
            ]
            cells.append(f"{np.median(delays):.0f}" if delays else "-")
        row("median minutes to alert", [*cells, ""])
        row(
            "share of those from 5 noisiest motes",
            [f"{np.mean(out.noisiest[n, point]):.0%}" for n in names] + [""],
        )
        for kind in (*ROOM_CHANGES, SILENT):
            cells = [
                f"{np.mean([out.rooms[kind, name, point, seed] for seed in seeds]):.1f}"
                for name in names
            ]
            row(f"false alerts per {kind}", [*cells, "0"])


def main() -> None:
    clean_val = build(readings("val"))
    detectors = [train_detectors(seed, clean_val) for seed in TRAIN_SEEDS]
    for name in detectors[0]:
        used = [(d[name].deployed, d[name].budget) for d in detectors]
        print(f"{name}: thresholds (deployed, budget) {np.round(used, 3).tolist()}")
    for split in PERIODS:
        report(split, list(detectors[0]), run_trials(split, detectors))


if __name__ == "__main__":
    main()
