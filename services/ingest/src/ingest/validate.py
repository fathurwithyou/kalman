import asyncio
import json
import socket
from datetime import UTC, datetime

import nats
import numpy as np
import psycopg
from prometheus_client import Counter

from common import sharding
from common.config import s3_connect, settings
from common.contract import parse_line
from ingest.streams import consume

DLQ_REASONS = Counter(
    "labsense_dlq_messages_total", "Messages sent to the DLQ", ["reason"]
)


def _write_archive(rows: list[dict]) -> None:
    cols = {
        "msg_id": np.array([r["msg_id"] for r in rows], dtype=object),
        "stream_seq": np.array([r["stream_seq"] for r in rows], dtype=np.int64),
        "sent_at": np.array([r["sent_at"] for r in rows], dtype=object),
        "received_at": np.array([r["received_at"] for r in rows], dtype=object),
        "line": np.array([r["line"] for r in rows], dtype=object),
        "event_date": np.array([r["event_date"] for r in rows], dtype=object),
        "event_hour": np.array([r["event_hour"] for r in rows], dtype=object),
    }
    pattern = f"part-{rows[0]['stream_seq']}-{rows[-1]['stream_seq']}-"
    con, raw_base = s3_connect(settings.raw_uri)
    with con:
        con.register("archive_in", cols)
        con.execute(
            f"""
            COPY archive_in TO '{raw_base}' (
                FORMAT PARQUET,
                PARTITION_BY (event_date, event_hour),
                FILENAME_PATTERN '{pattern}',
                OVERWRITE_OR_IGNORE true
            )
            """
        )


async def validate() -> None:
    nc = await nats.connect(settings.nats_url, allow_reconnect=False)
    js = nc.jetstream()

    async def handle(msgs) -> None:
        received_at = datetime.now(UTC).isoformat()
        archive = []
        publishes = []
        for msg in msgs:
            try:
                envelope = json.loads(msg.data)
                reading, reason = parse_line(envelope["line"])
            except ValueError, KeyError:
                envelope = {
                    "msg_id": f"seq-{msg.metadata.sequence.stream}",
                    "line": msg.data.decode(errors="replace"),
                }
                reading, reason = None, "R1:bad_envelope"
            ts = reading["event_ts"] if reading else None
            archive.append(
                {
                    "msg_id": envelope["msg_id"],
                    "stream_seq": msg.metadata.sequence.stream,
                    "sent_at": envelope.get("sent_at"),
                    "received_at": received_at,
                    "line": envelope["line"],
                    "event_date": ts.date().isoformat() if ts else "unknown",
                    "event_hour": f"{ts.hour:02d}" if ts else "unknown",
                }
            )
            if reading:
                moteid = reading["moteid"]
                subject = f"sensors.clean.{sharding.partition_of(moteid)}.{moteid}"
                body = {
                    **reading,
                    "event_ts": reading["event_ts"].isoformat(),
                    "msg_id": envelope["msg_id"],
                }
            else:
                assert reason, "parse_line gives a reason whenever it rejects"
                subject = f"dlq.{reason.split(':')[0]}"
                body = {
                    "msg_id": envelope["msg_id"],
                    "reason": reason,
                    "line": envelope["line"],
                }
            publishes.append(
                js.publish(
                    subject,
                    json.dumps(body).encode(),
                    headers={"Nats-Msg-Id": envelope["msg_id"]},
                )
            )
            if reason:
                DLQ_REASONS.labels(reason.split("=")[0]).inc()
        await asyncio.gather(*publishes)
        await asyncio.to_thread(_write_archive, archive)

    lock = await psycopg.AsyncConnection.connect(autocommit=True)
    partitions = sharding.owned(socket.gethostname())
    for p in partitions:
        await lock.execute(sharding.LOCK, ("validator", p))
    jobs = [consume(nc, lock, "RAW", "validator", handle, p) for p in partitions]
    await asyncio.gather(*jobs, *([] if jobs else [asyncio.Event().wait()]))
