from labsense.config import settings

PARTITIONS = 6

LOCK = "SELECT pg_advisory_lock(hashtext(%s), %s)"

WATERMARK = f"""
    SELECT min(newest) FROM (
        SELECT max(event_ts) AS newest FROM readings
        WHERE event_ts > (SELECT max(event_ts) FROM readings) - %s
        GROUP BY moteid %% {PARTITIONS}
    ) AS partitions"""


def partition_of(moteid: int | None) -> int:
    """Lines without a readable moteid go to partition 0."""
    return (moteid or 0) % PARTITIONS


def owned(hostname: str) -> list[int]:
    """Partitions of this replica; empty for a replica beyond the configured count.

    With more than one replica the hostname must end in the StatefulSet ordinal.
    """
    replicas = settings.replicas
    ordinal = int(hostname.rsplit("-", 1)[1]) if replicas > 1 else 0
    return list(range(ordinal, PARTITIONS, replicas)) if ordinal < replicas else []
