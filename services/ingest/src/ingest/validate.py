import asyncio
import json
from dataclasses import dataclass
from datetime import UTC, datetime

import duckdb
import nats
import numpy as np
import psycopg
from nats.aio.msg import Msg
from nats.js import JetStreamContext
from prometheus_client import Counter
from pydantic import BaseModel, Field, ValidationError

from common import contract, sharding
from common.config import settings
from ingest import streams

DLQ_REASONS = Counter(
    "labsense_dlq_messages_total", "Messages sent to the DLQ", ["reason"]
)

ARCHIVE = [
    ("msg_id", "object"),
    ("stream_seq", "int64"),
    ("sent_at", "object"),
    ("received_at", "object"),
    ("line", "object"),
    ("event_ts", "datetime64[us]"),
]


class Envelope(BaseModel):
    msg_id: str = Field(pattern=r"^[\x21-\x7e]+$")
    line: str = Field(pattern=r"^[^\x00]*$")
    sent_at: str | None = None


def parse_message(msg: Msg) -> tuple[Envelope, dict | None, str | None]:
    try:
        envelope = Envelope.model_validate_json(msg.data)
    except ValidationError:
        body = msg.data.decode(errors="replace").replace("\0", "\ufffd")
        envelope = Envelope(msg_id=f"seq-{msg.metadata.sequence.stream}", line=body)
        return envelope, None, "R1:bad_envelope"
    return envelope, *contract.parse_line(envelope.line)


def write_archive(rows: list[tuple]) -> None:
    batch = np.array(rows, dtype=ARCHIVE)
    first, last = batch["stream_seq"][[0, -1]]
    with duckdb.connect(config=settings.duckdb) as con:
        con.register("batch", {name: batch[name] for name, _ in ARCHIVE})
        con.execute(
            f"""COPY (
                    SELECT
                        * EXCLUDE (event_ts),
                        coalesce(strftime(event_ts, '%Y-%m-%d'), 'unknown')
                            AS event_date,
                        coalesce(strftime(event_ts, '%H'), 'unknown') AS event_hour
                    FROM batch
                ) TO '{settings.raw_uri}' (
                    FORMAT PARQUET,
                    PARTITION_BY (event_date, event_hour),
                    FILENAME_PATTERN 'part-{first}-{last}-',
                    OVERWRITE_OR_IGNORE
                )"""
        )


@dataclass(frozen=True)
class Validator:
    js: JetStreamContext

    async def handle(self, msgs: list[Msg]) -> None:
        parsed = [parse_message(msg) for msg in msgs]
        await asyncio.gather(*(self.route(*verdict) for verdict in parsed))
        received_at = datetime.now(UTC).isoformat()
        rows = [
            (
                envelope.msg_id,
                msg.metadata.sequence.stream,
                envelope.sent_at,
                received_at,
                envelope.line,
                reading and reading["event_ts"],
            )
            for msg, (envelope, reading, _) in zip(msgs, parsed, strict=True)
        ]
        await asyncio.to_thread(write_archive, rows)

    async def route(
        self, envelope: Envelope, reading: dict | None, reason: str | None
    ) -> None:
        if reading:
            moteid = reading["moteid"]
            subject = f"sensors.clean.{sharding.partition_of(moteid)}.{moteid}"
            body = reading | {"event_ts": reading["event_ts"].isoformat()}
        else:
            subject = f"dlq.{str(reason).split(':')[0]}"
            body = {"reason": reason, "line": envelope.line}
            DLQ_REASONS.labels(str(reason).split("=")[0]).inc()
        await self.js.publish(
            subject,
            json.dumps(body | {"msg_id": envelope.msg_id}).encode(),
            headers={"Nats-Msg-Id": envelope.msg_id},
        )


async def run() -> None:
    nc = await nats.connect(settings.nats_url, allow_reconnect=False)
    db = await psycopg.AsyncConnection.connect(autocommit=True)
    partitions = sharding.owned()
    await db.execute(sharding.lock_query("validator", partitions))
    validator = Validator(nc.jetstream())
    jobs = [
        streams.consume(nc, db, "RAW", "validator", validator.handle, p)
        for p in partitions
    ]
    await asyncio.gather(*jobs or [asyncio.Event().wait()])
