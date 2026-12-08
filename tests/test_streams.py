import asyncio
import json
from types import SimpleNamespace

import pytest

from labsense.ingest.streams import consume


class Stop(Exception):
    pass


class FakeNats:
    """Records the calls `consume` makes, in order, and stops at the first fetch."""

    def __init__(self, reply: dict) -> None:
        self.calls: list[str] = []
        self.reply = reply

    def jetstream(self):
        return self

    async def pull_subscribe(self, subject, durable, stream, config):
        self.calls.append(f"subscribe {durable} {subject}")
        return self

    async def request(self, subject, payload):
        self.calls.append(subject)
        return SimpleNamespace(data=json.dumps(self.reply).encode())

    async def fetch(self, batch, timeout):
        self.calls.append("fetch")
        raise Stop

    async def execute(self, sql):
        pass


def run(nc: FakeNats) -> None:
    asyncio.run(consume(nc, nc, "RAW", "validator", None, 3))  # ty: ignore[invalid-argument-type]


def test_rewinds_before_the_first_fetch():
    nc = FakeNats({})
    with pytest.raises(Stop):
        run(nc)
    assert nc.calls == [
        "subscribe validator-3 sensors.raw.3.*",
        "$JS.API.CONSUMER.RESET.RAW.validator-3",
        "fetch",
    ]


def test_a_refused_rewind_stops_the_consumer():
    nc = FakeNats({"error": {"description": "nope"}})
    with pytest.raises(RuntimeError, match="nope"):
        run(nc)
    assert "fetch" not in nc.calls
