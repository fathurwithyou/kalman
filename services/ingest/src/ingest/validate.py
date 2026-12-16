import asyncio
import json
import socket
from datetime import UTC, datetime

import nats
import psycopg
import pyarrow as pa
import pyarrow.dataset as ds
from prometheus_client import Counter
from pyarrow import fs

from common import sharding
from common.config import settings
from common.contract import parse_line
from ingest.streams import consume

DLQ_REASONS = Counter(
    "labsense_dlq_messages_total", "Messages sent to the DLQ", ["reason"]
)


async def validate() -> None:
    nc = await nats.connect(settings.nats_url, allow_reconnect=False)
    js = nc.jetstream()
    raw_fs, raw_path = fs.FileSystem.from_uri(settings.raw_uri)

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
        await asyncio.to_thread(
            ds.write_dataset,
            pa.Table.from_pylist(archive),
            raw_path,
            filesystem=raw_fs,
            format="parquet",
            partitioning=["event_date", "event_hour"],
            partitioning_flavor="hive",
            basename_template=(
                f"part-{archive[0]['stream_seq']}-{archive[-1]['stream_seq']}"
                "-{i}.parquet"
            ),
            existing_data_behavior="overwrite_or_ignore",
        )

    lock = await psycopg.AsyncConnection.connect(autocommit=True)
    partitions = sharding.owned(socket.gethostname())
    for p in partitions:
        await lock.execute(sharding.LOCK, ("validator", p))
    jobs = [consume(nc, lock, "RAW", "validator", handle, p) for p in partitions]
    await asyncio.gather(*jobs, *([] if jobs else [asyncio.Event().wait()]))
