import itertools
from collections import Counter
from collections.abc import Callable
from datetime import datetime, timedelta
from functools import cache
from typing import NamedTuple

import duckdb
import numpy as np

from common import features, quality, streaks, tables
from common.tables import Table
from scorer.alerts import outside_cooldown
from training import labels, splits
from training.train import SEEDS, best_f1_threshold, new_model

TRAIN_SEEDS = (1, 11, 21, 31, 41)
PRODUCTION = {"train": None, "val": None}
SPARSE = {"train": 5.0, "val": 5.0}
FALSE_ALERT_BUDGET = 1.0
PERIODS = {"canary": 4, "stream": 2}
POINTS = ("deployed", "budget")
SLOT = timedelta(hours=6)
FAULT_HOURS = 3
HOUR = np.timedelta64(1, "h")

Alert = tuple[int, datetime]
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
    base: np.ndarray
    history: np.ndarray
    mote: np.ndarray
    start: np.ndarray
    temp: np.ndarray
    diff: np.ndarray

    def ids(self) -> list[Alert]:
        return list(zip(self.mote.tolist(), self.start.tolist(), strict=True))


class Trial(NamedTuple):
    mote: int | None
    onset: datetime


class Detector(NamedTuple):
    score: Score
    deployed: float
    budget: float


@cache
def readings(split: str) -> Table:
    statuses = quality.TRAINING if split == "train" else quality.SERVING
    table = splits.read(split)
    table = tables.where(table, np.isin(table["qc_status"], statuses))
    table["temperature"] = tables.to_float(table["temperature"])
    return table


@cache
def dying_from() -> dict[int, datetime]:
    splits = [readings(split) for split in ("val", *PERIODS)]
    hot = {
        c: np.concatenate(
            [r[c][r["temperature"] > labels.NATURAL_FAULT_TEMP] for r in splits]
        )
        for c in ("moteid", "event_ts")
    }
    with duckdb.connect() as con:
        con.register("hot", hot)
        return dict(
            con.sql(
                "SELECT moteid, min(event_ts) - INTERVAL 1 DAY FROM hot GROUP BY moteid"
            ).fetchall()
        )


def healthy(mote: int, at: datetime) -> bool:
    return mote not in dying_from() or at < dying_from()[mote]


def healthy_mask(w: Windows) -> np.ndarray:
    return np.array([healthy(*window) for window in w.ids()])


def history(table: Table) -> np.ndarray:
    with duckdb.connect() as con:
        con.register(
            "t",
            {
                "m": table["moteid"],
                "w": table["window_start"],
                "d": tables.to_float(table["temp_diff_nb"]),
                "h": tables.to_float(table["hum_diff_nb"]),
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
    return np.column_stack([tables.to_float(c) for c in columns.values()])


def windows(table: Table) -> Windows:
    base = features.model_input(table)
    return Windows(
        base=base,
        history=np.hstack([base, history(table)]),
        mote=np.asarray(table["moteid"]),
        start=np.asarray(table["window_start"], dtype="datetime64[us]"),
        temp=tables.to_float(table["temp_mean"]),
        diff=np.abs(np.nan_to_num(tables.to_float(table["temp_diff_nb"]))),
    )


def build(table: Table) -> Windows:
    return windows(features.build(table, features.load_mote_locs()))


def alerts(w: Windows, flag: np.ndarray, cooldown: bool = True) -> list[Alert]:
    faulty = itertools.compress(w.ids(), flag)
    ends = [end for end in streaks.ends(faulty) if healthy(*end)]
    return outside_cooldown(ends, {}) if cooldown else ends


def days(w: Windows) -> float:
    return len(np.unique(w.start.astype("datetime64[h]"))) / 24


def during(r: Table, onset: datetime) -> np.ndarray:
    lo = np.datetime64(onset, "us")
    return (r["event_ts"] >= lo) & (r["event_ts"] < lo + FAULT_HOURS * HOUR)


def plan_trials(split: str, seed: int, room: bool) -> list[Trial]:
    r = readings(split)
    rng = np.random.default_rng(seed)
    at = r["event_ts"].min().astype(datetime) + timedelta(hours=1)
    end = r["event_ts"].max().astype(datetime) - SLOT
    out: list[Trial] = []
    while at < end:
        onset = at + timedelta(minutes=int(rng.integers(0, 120)))
        motes, counts = np.unique(r["moteid"][during(r, onset)], return_counts=True)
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
    silent = [(r["moteid"] == trial.mote) & during(r, trial.onset) for trial in plan]
    return tables.where(r, ~np.any(silent, axis=0))


def inject(r: Table, plan: list[Trial], fault: Fault, seed: int) -> Table:
    rng = np.random.default_rng(seed)
    temperature = r["temperature"].copy()
    for trial in plan:
        mask = during(r, trial.onset)
        if trial.mote is not None:
            mask &= r["moteid"] == trial.mote
        hours = (r["event_ts"][mask] - np.datetime64(trial.onset, "us")) / HOUR
        temperature[mask] = fault(r, mask, hours, rng)
    return {**r, "temperature": temperature}


def in_trial(alert: Alert, trial: Trial) -> bool:
    mote, start = alert
    end = trial.onset + timedelta(hours=FAULT_HOURS) + streaks.LENGTH
    return trial.mote in (None, mote) and trial.onset - features.WINDOW < start <= end


def detections(
    w: Windows, flag: np.ndarray, clean: set[Alert], plan: list[Trial]
) -> list[float | None]:
    new = sorted(set(alerts(w, flag, cooldown=False)) - clean, key=lambda a: a[1])
    firsts = [
        next((s for m, s in new if in_trial((m, s), trial)), None) for trial in plan
    ]
    return [
        (first + features.WINDOW - trial.onset) / timedelta(minutes=1)
        if first
        else None
        for first, trial in zip(firsts, plan, strict=True)
    ]


def labelled(
    split: str, seed: int, per_day: float | None = None
) -> tuple[Windows, np.ndarray]:
    table, y = labels.label_windows(
        readings(split), seed, features.load_mote_locs(), per_day=per_day
    )
    return windows(table), y


def budget_threshold(w: Windows, score: np.ndarray) -> float:
    tail = 1 - np.geomspace(0.3, 1e-5, 200)
    candidates = np.unique(np.quantile(score[healthy_mask(w)], tail))
    within = (
        float(t)
        for t in candidates
        if len(alerts(w, score >= t)) / days(w) <= FALSE_ALERT_BUDGET
    )
    return next(within, float(score.max()))


def train_detectors(seed: int, clean_val: Windows) -> dict[str, Detector]:
    out = {}
    recipes = (
        ("production", PRODUCTION, "base"),
        ("sparse injection", SPARSE, "base"),
        ("sparse + history", SPARSE, "history"),
    )
    for name, per_day, columns in recipes:
        train, y = labelled("train", seed, per_day["train"])
        model = new_model().fit(getattr(train, columns), y)

        def score(w, model=model, columns=columns):
            return model.predict_proba(getattr(w, columns))[:, 1]

        val = labelled("val", SEEDS["val"], per_day["val"])
        out[name] = Detector(
            score,
            deployed=best_f1_threshold(val[1], score(val[0]))[0],
            budget=budget_threshold(clean_val, score(clean_val)),
        )
    w, y = labelled("val", SEEDS["val"], SPARSE["val"])
    keep = healthy_mask(w)
    out["rule: abs(temp_diff_nb)"] = Detector(
        score=lambda d: d.diff,
        deployed=best_f1_threshold(y[keep], w.diff[keep])[0],
        budget=budget_threshold(clean_val, clean_val.diff),
    )
    return out


def moved_windows(w: Windows, clean: Windows) -> np.ndarray:
    before = dict(zip(clean.ids(), clean.temp.tolist(), strict=True))
    moved = zip(w.ids(), w.temp.tolist(), strict=True)
    return np.array([abs(temp - before.get(key, temp)) >= 0.5 for key, temp in moved])


class Results(NamedTuple):
    false_per_day: dict
    noisiest: dict
    faults: dict
    rooms: dict
    ceiling: dict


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
        delays = {
            name: [
                delay
                for kind in out.ceiling
                for seed in seeds
                for delay in out.faults[kind, name, point, seed]
                if delay is not None
            ]
            for name in names
        }
        cells = [f"{np.median(d):.0f}" if d else "-" for d in delays.values()]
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
