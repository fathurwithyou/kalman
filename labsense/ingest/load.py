import asyncio
import json
import socket
from functools import partial
from typing import LiteralString

import nats
import psycopg

from labsense import sharding
from labsense.config import settings
from labsense.ingest.streams import consume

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


async def load() -> None:
    # A reconnect can lose deliveries in flight; exit instead, the restart rewinds.
    nc = await nats.connect(settings.nats_url, allow_reconnect=False)
    db = await psycopg.AsyncConnection.connect(autocommit=True)

    async def store(msgs, sql: LiteralString) -> None:
        async with db.cursor() as cur:
            await cur.executemany(sql, [json.loads(m.data) for m in msgs])

    # Lock and writes share one session: a lost lock also means no more writes.
    partitions = sharding.owned(socket.gethostname())
    for p in partitions:
        await db.execute(sharding.LOCK, ("loader", p))
    jobs = [
        consume(nc, db, "CLEAN", "loader", partial(store, sql=INSERT_READING), p)
        for p in partitions
    ]
    if 0 in partitions:
        await db.execute(sharding.LOCK, ("dlq-loader", 0))
        dlq = partial(store, sql=INSERT_DLQ)
        jobs.append(consume(nc, db, "DLQ", "dlq-loader", dlq))
    # An extra replica owns nothing and must stay up instead of crash-looping.
    await asyncio.gather(*jobs, *([] if jobs else [asyncio.Event().wait()]))
