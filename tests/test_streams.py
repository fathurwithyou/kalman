import asyncio
import json
from types import SimpleNamespace
from typing import Any, cast

import pytest
from nats.js.errors import APIError

from ingest import validate
from ingest.streams import consume


class Stop(Exception):
    pass


class FakeNats:
    def __init__(self, reset_error: Exception | None = None) -> None:
        self.calls: list[str] = []
        self.reset_error = reset_error

    def jetstream(self):
        return self

    async def pull_subscribe(self, subject, durable, stream, config):
        self.calls.append(f"subscribe {durable} {subject}")
        return self

    async def reset_consumer(self, stream, consumer):
        self.calls.append(f"reset {stream} {consumer}")
        if self.reset_error:
            raise self.reset_error

    async def fetch(self, batch, timeout):
        self.calls.append("fetch")
        raise Stop

    async def execute(self, sql):
        pass


def run(nc: FakeNats) -> None:
    asyncio.run(
        consume(cast(Any, nc), cast(Any, nc), "RAW", "validator", cast(Any, None), 3)
    )


def test_rewinds_before_the_first_fetch():
    nc = FakeNats()
    with pytest.raises(Stop):
        run(nc)
    assert nc.calls == [
        "subscribe validator-3 sensors.raw.3.*",
        "reset RAW validator-3",
        "fetch",
    ]


def test_a_refused_rewind_stops_the_consumer():
    nc = FakeNats(APIError(description="nope"))
    with pytest.raises(APIError, match="nope"):
        run(nc)
    assert "fetch" not in nc.calls


def test_malformed_envelopes_go_to_the_dlq_instead_of_crashing(monkeypatch):
    bodies = [
        b"5",
        b"[]",
        b"not json",
        b'{"line": "x"}',
        b'{"msg_id": "a", "line": 5}',
        b'{"msg_id": "a\\nb", "line": "x"}',
        b'{"msg_id": "a", "line": "x\\u0000"}',
        b'{"msg_id": "a", "line": "x\\ud800"}',
    ]
    published, archived = [], []

    class Broker:
        def jetstream(self):
            return self

        async def publish(self, subject, payload, headers):
            published.append((subject, json.loads(payload)["reason"]))

        async def execute(self, sql):
            pass

    async def connect(*args, **kwargs):
        return Broker()

    async def consume_once(nc, lock_holder, stream, name, handle, partition):
        if partition == 0:
            await handle(
                [
                    SimpleNamespace(
                        data=body,
                        metadata=SimpleNamespace(sequence=SimpleNamespace(stream=i)),
                    )
                    for i, body in enumerate(bodies)
                ]
            )

    monkeypatch.setattr(validate.nats, "connect", connect)
    monkeypatch.setattr(validate.psycopg.AsyncConnection, "connect", connect)
    monkeypatch.setattr(validate.streams, "consume", consume_once)
    monkeypatch.setattr(validate, "write_archive", archived.extend)
    asyncio.run(validate.run())
    assert published == [("dlq.R1", "R1:bad_envelope")] * len(bodies)
    assert [row[0] for row in archived] == [f"seq-{i}" for i in range(8)]
