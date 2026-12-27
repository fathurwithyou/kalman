import asyncio
import json
from collections import deque
from datetime import UTC, datetime

import nats.errors
import psycopg
from nats.js import JetStreamContext

from common import sharding
from streamer.scenario import MOTEID


def event_meta(line: str) -> tuple[datetime | None, int | None]:
    parts = line.split(" ")
    try:
        ts = datetime.fromisoformat(f"{parts[0]} {parts[1]}").replace(tzinfo=None)
    except ValueError, IndexError:
        ts = None
    try:
        moteid = int(parts[MOTEID])
    except ValueError, IndexError:
        moteid = None
    return ts, moteid


class Publisher:
    def __init__(
        self, js: JetStreamContext, db: psycopg.AsyncConnection, session_id: str
    ) -> None:
        self.js, self.db, self.session_id = js, db, session_id
        self.sent = 0
        self.truth: list[tuple] = []
        self.recent: deque[str] = deque(maxlen=10_000)

    async def publish(self, line: str) -> str:
        self.sent += 1
        msg_id = f"{self.session_id}-{self.sent}"
        _, moteid = event_meta(line)
        subject = f"sensors.raw.{sharding.partition_of(moteid)}.{moteid or 'unknown'}"
        body = {"msg_id": msg_id, "sent_at": datetime.now(UTC).isoformat()}
        payload = json.dumps(body | {"line": line}).encode()
        for attempt in range(6):
            try:
                await self.js.publish(subject, payload, headers={"Nats-Msg-Id": msg_id})
                break
            except nats.errors.Error:
                if attempt == 5:
                    raise
                await asyncio.sleep(0.2 * 2**attempt)
        self.recent.append(line)
        return msg_id

    async def emit(
        self, original: str, injected: str | None, kinds: list[str], scenario: str
    ) -> None:
        msg_id = None if injected is None else await self.publish(injected)
        if kinds:
            ts, moteid = event_meta(original)
            self.truth.append(
                (
                    self.session_id,
                    msg_id,
                    scenario,
                    "+".join(kinds),
                    moteid,
                    ts,
                    original,
                    injected,
                )
            )

    async def flush(self) -> None:
        async with self.db.transaction(), self.db.cursor() as cur:
            await cur.executemany(
                """INSERT INTO truth_log (session_id, msg_id, scenario, kind,
                                          moteid, event_ts, original, injected)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                self.truth,
            )
            await cur.execute(
                t"""UPDATE sessions SET sent = {self.sent}
                    WHERE session_id = {self.session_id}"""
            )
        self.truth.clear()
