import json
import time

import nats
import nats.errors
import psycopg
from nats.js.api import (
    AckPolicy,
    ConsumerConfig,
    DiscardPolicy,
    StorageType,
    StreamConfig,
)
from prometheus_client import Counter, Gauge

from labsense.config import settings

STREAMS = {"RAW": "sensors.raw.>", "CLEAN": "sensors.clean.>", "DLQ": "dlq.>"}
MESSAGES = Counter("labsense_ingest_messages_total", "Messages acked", ["consumer"])
PENDING = Gauge(
    "labsense_consumer_pending",
    "Messages delivered or waiting but not yet acked (lag)",
    ["consumer", "partition"],
)


async def setup() -> None:
    nc = await nats.connect(settings.nats_url)
    for name, subject in STREAMS.items():
        await nc.jetstream().add_stream(
            StreamConfig(
                name=name,
                subjects=[subject],
                storage=StorageType.FILE,
                discard=DiscardPolicy.NEW,
                max_age=7 * 24 * 3600,
                max_bytes=2 * 1024**3,
                duplicate_window=120,
            )
        )
    await nc.close()


async def consume(
    nc: nats.NATS,
    lock: psycopg.AsyncConnection,
    stream: str,
    name: str,
    handle,
    partition: int | None = None,
) -> None:
    """Fetch, handle(batch), ack, forever. `handle` may see a batch twice.

    One consumer per partition; `lock` must already hold (name, partition or 0).
    """
    subject, durable = STREAMS[stream], name
    if partition is not None:
        subject, durable = f"{subject[:-1]}{partition}.*", f"{name}-{partition}"
    pending = PENDING.labels(name, partition or 0)
    js = nc.jetstream()
    config = ConsumerConfig(
        ack_policy=AckPolicy.ALL, max_ack_pending=settings.ingest_batch, ack_wait=60
    )
    sub = await js.pull_subscribe(
        subject, durable=durable, stream=stream, config=config
    )
    # A previous owner may have died holding a batch. AckAll on anything newer would
    # ack that batch unseen, so rewind to the ack floor first (server 2.14+, no
    # nats-py method): https://github.com/nats-io/nats-architecture-and-design ADR-60
    reply = await nc.request(f"$JS.API.CONSUMER.RESET.{stream}.{durable}", b"")
    if error := json.loads(reply.data).get("error"):
        raise RuntimeError(f"reset of {durable} failed: {error}")
    while True:
        # Losing this connection loses the lock, so it must stop the process.
        await lock.execute("SELECT 1")
        msgs, deadline = [], time.monotonic() + settings.ingest_linger.total_seconds()
        while (
            len(msgs) < settings.ingest_batch
            and (left := deadline - time.monotonic()) > 0
        ):
            try:
                msgs += await sub.fetch(settings.ingest_batch - len(msgs), timeout=left)
            except nats.errors.TimeoutError:
                break
        if msgs:
            await handle(msgs)
            # Ack after storing: a crash redelivers the batch, never drops it (ADR-03).
            await msgs[-1].ack()
            MESSAGES.labels(name).inc(len(msgs))
        info = await sub.consumer_info()
        pending.set((info.num_pending or 0) + (info.num_ack_pending or 0))
