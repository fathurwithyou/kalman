import asyncio
import json
from dataclasses import dataclass
from typing import LiteralString

import nats
import psycopg
from nats.aio.msg import Msg

from common import sharding
from common.config import settings
from ingest import streams

INSERT_READING = """
    INSERT INTO readings
        (moteid, event_ts, epoch, temperature, humidity, light, voltage, msg_id)
    VALUES (
        %(moteid)s, %(event_ts)s, %(epoch)s, %(temperature)s,
        %(humidity)s, %(light)s, %(voltage)s, %(msg_id)s
    )
    ON CONFLICT (moteid, event_ts) DO NOTHING"""
INSERT_DLQ = """
    INSERT INTO dlq (msg_id, reason, line) VALUES (%(msg_id)s, %(reason)s, %(line)s)
    ON CONFLICT (msg_id) DO NOTHING"""


@dataclass(frozen=True)
class Loader:
    db: psycopg.AsyncConnection
    insert: LiteralString

    async def handle(self, msgs: list[Msg]) -> None:
        async with self.db.cursor() as cur:
            await cur.executemany(self.insert, [json.loads(msg.data) for msg in msgs])


async def run() -> None:
    nc = await nats.connect(settings.nats_url, allow_reconnect=False)
    db = await psycopg.AsyncConnection.connect(autocommit=True)
    partitions = sharding.owned()
    await db.execute(sharding.lock_query("loader", partitions))
    readings, rejects = Loader(db, INSERT_READING), Loader(db, INSERT_DLQ)
    jobs = [
        streams.consume(nc, db, "CLEAN", "loader", readings.handle, p)
        for p in partitions
    ]
    if 0 in partitions:
        await db.execute(sharding.lock_query("dlq-loader", [0]))
        jobs.append(streams.consume(nc, db, "DLQ", "dlq-loader", rejects.handle))
    await asyncio.gather(*jobs or [asyncio.Event().wait()])
