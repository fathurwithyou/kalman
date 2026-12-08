import asyncio
import json
from functools import partial
from typing import LiteralString

import nats
import psycopg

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
    nc = await nats.connect(settings.nats_url)
    js = nc.jetstream()
    db = await psycopg.AsyncConnection.connect(autocommit=True)

    async def store(msgs, sql: LiteralString) -> None:
        async with db.cursor() as cur:
            await cur.executemany(sql, [json.loads(m.data) for m in msgs])

    await asyncio.gather(
        consume(js, "CLEAN", "loader", partial(store, sql=INSERT_READING)),
        consume(js, "DLQ", "dlq-loader", partial(store, sql=INSERT_DLQ)),
    )
