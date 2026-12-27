import socket
from string.templatelib import Template

from common.config import settings

PARTITIONS = 6


def partition_of(moteid: int | None) -> int:
    return (moteid or 0) % PARTITIONS


def owned(hostname: str = socket.gethostname()) -> list[int]:
    replicas = settings.replicas
    ordinal = int(hostname.rsplit("-", 1)[1]) if replicas > 1 else 0
    return list(range(ordinal, PARTITIONS, replicas)) if ordinal < replicas else []


def lock_query(role: str, partitions: list[int]) -> Template:
    return t"""SELECT pg_advisory_lock(hashtext({role}), p)
               FROM unnest({partitions}::int[]) AS p"""
