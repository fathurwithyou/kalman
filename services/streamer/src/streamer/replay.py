import asyncio
import gzip
import heapq
import itertools
import json
import random
import signal
import time
import uuid
from collections import deque
from datetime import UTC, datetime

import nats
import nats.errors
import nats.js.errors
import psycopg
import yaml
from pydantic import ValidationError

from common import sharding
from common.config import settings
from streamer.scenario import MOTEID, MUTATING, Scenario


def event_meta(line: str) -> tuple[datetime | None, int | None]:
    """Lenient event time and moteid for pacing and targeting; ingest validates."""
    parts = line.split(" ")
    try:
        ts = datetime.fromisoformat(f"{parts[0]} {parts[1]}").replace(tzinfo=None)
    except ValueError, IndexError:
        ts = None
    return ts, int(parts[MOTEID]) if len(parts) > MOTEID and parts[
        MOTEID
    ].isdigit() else None


class Streamer:
    """Publishes lines to JetStream and keeps the truth log of everything it altered."""

    def __init__(self, js, db: psycopg.AsyncConnection, session_id: str) -> None:
        self.js, self.db, self.session_id = js, db, session_id
        self.seq = 0
        self.truth: list[tuple] = []
        self.recent: deque[str] = deque(maxlen=10_000)

    async def send(self, line: str) -> str:
        self.seq += 1
        msg_id = f"{self.session_id}-{self.seq}"
        _, moteid = event_meta(line)
        payload = json.dumps(
            {"msg_id": msg_id, "sent_at": datetime.now(UTC).isoformat(), "line": line}
        ).encode()
        subject = f"sensors.raw.{sharding.partition_of(moteid)}.{moteid or 'unknown'}"
        for attempt in range(6):
            try:
                await self.js.publish(
                    subject,
                    payload,
                    headers={"Nats-Msg-Id": msg_id},
                )
                break
            except nats.errors.TimeoutError, nats.js.errors.APIError:
                if attempt == 5:
                    raise
                await asyncio.sleep(0.2 * 2**attempt)
        self.recent.append(line)
        return msg_id

    def log(
        self,
        msg_id: str | None,
        scenario: str,
        kind: str,
        original: str,
        injected: str | None,
    ) -> None:
        ts, moteid = event_meta(original)
        self.truth.append(
            (self.session_id, msg_id, scenario, kind, moteid, ts, original, injected)
        )

    async def flush(self) -> None:
        async with self.db.cursor() as cur:
            await cur.executemany(
                """INSERT INTO truth_log (session_id, msg_id, scenario, kind,
                                        moteid, event_ts, original, injected)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                self.truth,
            )
            await cur.execute(
                "UPDATE sessions SET sent = %s WHERE session_id = %s",
                (self.seq, self.session_id),
            )
        self.truth.clear()


async def run(
    source: str, seed: int | None, speedup: float, replay: str | None
) -> None:
    db = await psycopg.AsyncConnection.connect(autocommit=True)
    await db.execute(sharding.LOCK, ("streamer", 0))
    start_line = None
    if replay:
        cur = await db.execute(
            """SELECT seed, start_line, speedup, source FROM sessions
               WHERE session_id = %s""",
            (replay,),
        )
        row = await cur.fetchone()
        if row is None:
            raise SystemExit(f"unknown session {replay}")
        seed, start_line, speedup, source = row
    split_path = settings.data_dir / "splits" / f"{source}.txt.gz"
    if start_line is None:
        manifest_path = settings.data_dir / "splits" / "manifest.json"
        if manifest_path.exists() and source in (
            manifest := json.loads(manifest_path.read_text())
        ):
            total_lines = int(manifest[source]["rows"])
        else:
            with gzip.open(split_path, "rt") as fh:
                total_lines = sum(1 for _ in fh)
        seed = random.SystemRandom().randrange(2**31) if seed is None else seed
        start_line = random.Random(seed).randrange(total_lines)
    session_id = uuid.uuid4().hex[:8]
    with gzip.open(split_path, "rt") as fh:
        stream_iter = itertools.islice(fh, start_line, None)
        first_raw = next(stream_iter, None)
        if first_raw is None:
            raise SystemExit(f"start_line {start_line} past end of {source}")
        first_line = first_raw.rstrip("\r\n")
        start_ts, _ = event_meta(first_line)
        await db.execute(
            """INSERT INTO sessions
                   (session_id, seed, start_line, start_event_ts, speedup, source)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            (session_id, seed, start_line, start_ts, speedup, source),
        )
        print(
            json.dumps(
                {
                    "session_id": session_id,
                    "seed": seed,
                    "start_line": start_line,
                    "speedup": speedup,
                }
            )
        )

        nc = await nats.connect(settings.nats_url)
        streamer = Streamer(nc.jetstream(), db, session_id)
        scenario, scenario_mtime = Scenario(), None
        held: list[tuple[datetime, int, str, str]] = []
        now = previous = start_ts or datetime.min
        due = last_check = time.monotonic()
        stop = asyncio.Event()
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)

        for raw_line in itertools.chain([first_line], stream_iter):
            if stop.is_set():
                break
            line = raw_line.rstrip("\r\n")
            ts, moteid = event_meta(line)
            active = [i for i in scenario.injections if i.active(ts)]
            if ts:
                rate = speedup * max(
                    (i.magnitude for i in active if i.kind == "burst"), default=1.0
                )
                gap = max((ts - previous).total_seconds(), 0.0) / rate
                due += min(gap, settings.max_sleep.total_seconds())
                await asyncio.sleep(max(0.0, due - time.monotonic()))
                now = previous = ts

            if time.monotonic() - last_check > 1:
                last_check = time.monotonic()
                mtime = (
                    settings.scenario_file.stat().st_mtime
                    if settings.scenario_file.exists()
                    else None
                )
                if mtime != scenario_mtime:
                    scenario_mtime = mtime
                    try:
                        text = settings.scenario_file.read_text() if mtime else "{}"
                        scenario = Scenario.model_validate(yaml.safe_load(text))
                        for injection in scenario.injections:
                            injection.arm(now)
                        print(f"scenario {scenario.id} armed at data time {now}")
                    except (yaml.YAMLError, ValidationError) as exc:
                        print(
                            f"scenario file rejected, keeping the previous one: {exc}"
                        )
                await streamer.flush()

            while held and held[0][0] <= now:
                _, _, late_line, late_scenario = heapq.heappop(held)
                streamer.log(
                    await streamer.send(late_line),
                    late_scenario,
                    "late",
                    late_line,
                    late_line,
                )

            parts, delay, applied = line.split(" "), None, []
            for injection in active:
                if injection.kind == "duplicate" and injection.fire_once():
                    for old in list(streamer.recent)[-int(injection.magnitude) :]:
                        streamer.log(
                            await streamer.send(old),
                            scenario.id,
                            "duplicate",
                            old,
                            old,
                        )
                elif injection.kind == "late":
                    delay = injection.late_delay(moteid) or delay
                elif injection.kind in MUTATING:
                    assert ts, "an injection is only active on a line with a timestamp"
                    altered = injection.apply(parts, ts, moteid)
                    if altered != parts:
                        applied.append(injection.kind)
                    if altered is None:
                        break
                    parts = altered

            if "stop" in applied:
                streamer.log(None, scenario.id, "stop", line, None)
            elif delay:
                heapq.heappush(
                    held, (now + delay, len(held), " ".join(parts), scenario.id)
                )
            else:
                msg_id = await streamer.send(" ".join(parts))
                if applied:
                    streamer.log(
                        msg_id, scenario.id, "+".join(applied), line, " ".join(parts)
                    )

        for _, _, late_line, late_scenario in sorted(held):
            streamer.log(
                await streamer.send(late_line),
                late_scenario,
                "late",
                late_line,
                late_line,
            )
        await streamer.flush()
        print(f"session {session_id} finished: {streamer.seq} messages sent")
        await nc.drain()
        await stop.wait()
