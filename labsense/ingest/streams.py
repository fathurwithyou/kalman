import time

import nats
import nats.errors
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
    ["consumer"],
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


async def consume(js, stream: str, durable: str, handle) -> None:
    """Fetch, handle(batch), ack, forever. `handle` may see a batch twice."""
    config = ConsumerConfig(
        ack_policy=AckPolicy.ALL, max_ack_pending=settings.ingest_batch, ack_wait=60
    )
    sub = await js.pull_subscribe(
        STREAMS[stream], durable=durable, stream=stream, config=config
    )
    while True:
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
            MESSAGES.labels(durable).inc(len(msgs))
        info = await sub.consumer_info()
        PENDING.labels(durable).set(info.num_pending + info.num_ack_pending)
