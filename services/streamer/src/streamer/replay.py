import asyncio
import gzip
import heapq
import itertools
import json
import random
import signal
import time
import uuid
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from datetime import datetime

import nats
import psycopg
from psycopg.rows import class_row

from common import sharding
from common.config import settings
from streamer.publisher import Publisher, event_meta
from streamer.scenario import MUTATING, Injection, ScenarioFile


@dataclass(frozen=True)
class Session:
    seed: int
    start_line: int
    speedup: float
    source: str
    session_id: str = field(default_factory=lambda: uuid.uuid4().hex[:8])

    @classmethod
    def new(cls, source: str, seed: int | None, speedup: float) -> Session:
        manifest = json.loads((settings.splits_dir / "manifest.json").read_text())
        seed = random.SystemRandom().randrange(2**31) if seed is None else seed
        start_line = random.Random(seed).randrange(manifest[source]["rows"])
        return cls(seed, start_line, speedup, source)

    @classmethod
    async def repeat(cls, db: psycopg.AsyncConnection, session_id: str) -> Session:
        cur = await db.cursor(row_factory=class_row(cls)).execute(
            t"""SELECT seed, start_line, speedup, source FROM sessions
                WHERE session_id = {session_id}"""
        )
        if session := await cur.fetchone():
            return session
        raise SystemExit(f"unknown session {session_id}")


class Replay:
    def __init__(self, publisher: Publisher, speedup: float) -> None:
        self.publisher, self.speedup = publisher, speedup
        self.scenarios = ScenarioFile(settings.scenario_file)
        self.now: datetime | None = None
        self.due = self.last_tick = time.monotonic()
        self.held: list[tuple[datetime, int, tuple]] = []
        self.order = itertools.count()

    async def run(self, lines: Iterable[str], stop: asyncio.Event) -> None:
        try:
            for line in lines:
                if stop.is_set():
                    break
                await self.step(line.rstrip("\r\n"))
            while self.held:
                await self.release()
        finally:
            await self.publisher.flush()

    async def step(self, line: str) -> None:
        if time.monotonic() - self.last_tick > 1:
            self.last_tick = time.monotonic()
            self.scenarios.refresh(self.now)
            await self.publisher.flush()
        ts, moteid = event_meta(line)
        if ts is None:
            await self.publisher.emit(line, line, [], self.scenarios.current.id)
            return
        active = [i for i in self.scenarios.current.injections if i.active(ts)]
        await self.pace(ts, active)
        while self.held and self.held[0][0] <= ts:
            await self.release()
        await self.inject(line, ts, moteid, active)

    async def pace(self, ts: datetime, active: list[Injection]) -> None:
        burst = max((i.magnitude for i in active if i.kind == "burst"), default=1.0)
        gap = (ts - (self.now or ts)).total_seconds() / (self.speedup * burst)
        self.due += min(max(gap, 0.0), settings.max_sleep.total_seconds())
        await asyncio.sleep(max(0.0, self.due - time.monotonic()))
        self.now = ts

    async def release(self) -> None:
        _, _, message = heapq.heappop(self.held)
        await self.publisher.emit(*message)

    async def inject(
        self,
        line: str,
        ts: datetime,
        moteid: int | None,
        active: list[Injection],
    ) -> None:
        scenario = self.scenarios.current.id
        for injection in active:
            if injection.kind == "duplicate" and injection.fire_once():
                for old in list(self.publisher.recent)[-int(injection.magnitude) :]:
                    await self.publisher.emit(old, old, ["duplicate"], scenario)
        mutating = [i for i in active if i.kind in MUTATING]
        versions = list(
            itertools.accumulate(
                mutating,
                lambda parts, i: parts and i.apply(parts, ts, moteid),
                initial=line.split(" "),
            )
        )
        kinds: list[str] = [
            injection.kind
            for injection, (before, after) in zip(
                mutating, itertools.pairwise(versions), strict=True
            )
            if before != after
        ]
        injected = " ".join(versions[-1]) if versions[-1] else None
        delays = [i.late_delay(moteid) for i in active if i.kind == "late"]
        if injected and any(delays):
            message = (line, injected, [*kinds, "late"], scenario)
            due = ts + max(filter(None, delays))
            heapq.heappush(self.held, (due, next(self.order), message))
        else:
            await self.publisher.emit(line, injected, kinds, scenario)


async def run(
    source: str, seed: int | None, speedup: float, replay: str | None
) -> None:
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    async with (
        await psycopg.AsyncConnection.connect(autocommit=True) as db,
        await nats.connect(settings.nats_url) as nc,
    ):
        await db.execute(sharding.lock_query("streamer", [0]))
        session = (
            await Session.repeat(db, replay)
            if replay
            else Session.new(source, seed, speedup)
        )
        with gzip.open(settings.splits_dir / f"{session.source}.txt.gz", "rt") as fh:
            lines = itertools.islice(fh, session.start_line, None)
            first = next(lines)
            await db.execute(
                t"""INSERT INTO sessions (session_id, seed, start_line, start_event_ts,
                                          speedup, source)
                    VALUES ({session.session_id}, {session.seed}, {session.start_line},
                            {event_meta(first)[0]}, {session.speedup},
                            {session.source})"""
            )
            print(json.dumps(asdict(session)))
            publisher = Publisher(nc.jetstream(), db, session.session_id)
            await Replay(publisher, session.speedup).run(
                itertools.chain([first], lines), stop
            )
        print(f"session {session.session_id} finished: {publisher.sent} sent")
        await stop.wait()
