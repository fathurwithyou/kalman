import pytest

from labsense import sharding
from labsense.config import settings


@pytest.mark.parametrize("replicas", range(1, sharding.PARTITIONS + 1))
def test_every_partition_has_exactly_one_owner(replicas, monkeypatch):
    monkeypatch.setattr(settings, "replicas", replicas)
    hosts = [f"loader-{i}" for i in range(replicas)]
    taken = [p for host in hosts for p in sharding.owned(host)]
    assert sorted(taken) == list(range(sharding.PARTITIONS))


def test_replica_beyond_the_configured_count_owns_nothing(monkeypatch):
    monkeypatch.setattr(settings, "replicas", 2)
    assert sharding.owned("loader-2") == []


def test_one_mote_always_lands_in_the_same_partition():
    assert sharding.partition_of(29) == 29 % sharding.PARTITIONS
    assert sharding.partition_of(None) == 0
