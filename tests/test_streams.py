import asyncio

import pytest
from nats.js.errors import APIError

from ingest.streams import consume


class Stop(Exception):
    pass


class FakeNats:
    """Records the calls `consume` makes, in order, and stops at the first fetch."""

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
    asyncio.run(consume(nc, nc, "RAW", "validator", None, 3))  # ty: ignore[invalid-argument-type]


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
