"""Version-one partition hashing: unsigned big-endian first 64 SHA-256 bits."""

from bisect import bisect_left
from collections.abc import Collection, Mapping
from hashlib import sha256

from elasticcrawler.urls import normalize_host

HASH_VERSION = "sha256-64be-v1"


def _point(value: str) -> int:
    return int.from_bytes(sha256(value.encode("utf-8")).digest()[:8], "big")


def host_partition(host: str, count: int = 64) -> int:
    return _point(normalize_host(host)) % count


def assign(nodes: Collection[str], partitions: int = 64, vnodes: int = 128) -> dict[int, str]:
    if partitions <= 0 or vnodes <= 0:
        raise ValueError("partitions and virtual node count must be positive")
    # The tie order includes the full node name and replica index.
    ring = sorted(
        (_point(f"node:{node}:{v}"), node, v) for node in set(nodes) for v in range(vnodes)
    )
    if not ring:
        return {}
    points = [p for p, _, _ in ring]
    return {
        p: ring[bisect_left(points, _point(f"partition:{p}")) % len(ring)][1]
        for p in range(partitions)
    }


def modulo(nodes: Collection[str], partitions: int = 64) -> dict[int, str]:
    ordered = sorted(set(nodes))
    return {p: ordered[p % len(ordered)] for p in range(partitions)} if ordered else {}


def changes(
    before: Mapping[int, str], after: Mapping[int, str]
) -> dict[int, tuple[str | None, str | None]]:
    """Changed partitions with their previous and next desired owners."""
    return {
        p: (before.get(p), after.get(p))
        for p in sorted(before.keys() | after.keys())
        if before.get(p) != after.get(p)
    }
