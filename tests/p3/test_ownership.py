"""Control-plane protocol tests use independent real Redis connections and server time."""

import json
import os
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from redis import Redis
from redis.exceptions import ResponseError

from elasticcrawler.distributed import ring
from elasticcrawler.distributed.ownership import Ownership
from elasticcrawler.distributed.streams import Streams


@pytest.fixture
def plane():
    """Isolate the control plane from HTTP and the data-plane admission algorithm."""
    run_id = "p3-control-" + uuid.uuid4().hex
    with Redis.from_url(os.environ["EC_REDIS_URL"]) as client:
        streams = Streams(client, run_id)
        client.hset(streams.meta, mapping={"status": "running", "partition_count": 64})
        yield Ownership(streams)


def test_host_hash_vector_and_process_independence():
    assert ring.host_partition("EXAMPLE.COM.") == ring.host_partition("example.com") == 37
    assert ring.host_partition("bücher.example") == ring.host_partition("xn--bcher-kva.example")
    for seed in ("1", "314159"):
        raw = subprocess.check_output(
            [
                sys.executable,
                "-c",
                "from elasticcrawler.distributed.ring import host_partition; print(host_partition('Example.com'))",
            ],
            env={**os.environ, "PYTHONHASHSEED": seed},
            text=True,
        )
        assert int(raw) == 37


@pytest.mark.parametrize("vnodes", [1, 16, 128])
def test_ring_minimal_movement(vnodes):
    members = ["fixture-1", "fixture-2", "fixture-3", "fixture-4"]
    before = ring.assign(members, vnodes=vnodes)
    after = ring.assign(["new", *reversed(members)], vnodes=vnodes)
    assert before == ring.assign(list(reversed(members)), vnodes=vnodes)
    assert set(before) == set(after) == set(range(64))
    assert all(new == "new" for _, new in ring.changes(before, after).values())
    assert all(old == "new" for old, _ in ring.changes(after, before).values())
    assert ring.assign([], vnodes=vnodes) == {}
    assert set(ring.assign(["solo"], vnodes=vnodes).values()) == {"solo"}
    assert len(ring.changes(ring.modulo(members), ring.modulo(members + ["new"]))) == 48


def test_ring_collision_has_fixed_owner(monkeypatch):
    monkeypatch.setattr(ring, "_point", lambda _: 5)
    assert set(ring.assign(["z", "a"], partitions=8, vnodes=4).values()) == {"a"}
    assert ring.assign(["z", "a"]) == ring.assign(["a", "z"])


def test_generation_cas_restart_and_snapshot_expiry(plane):
    plane.setup(member_ttl_ms=180)
    assert plane.register("a", "a-1") and plane.heartbeat("a", "a-1")
    assert plane.register("a", "a-1") and not plane.register("a", "other")
    version, generation, _, nodes = plane.membership()
    assert nodes == ["a"]
    assert plane.register("b", "b-1")
    assert plane.commit_assignment(version, generation, ring.assign(nodes)) == -1
    restart = Ownership(Streams(plane.client, plane.prefix.split("{")[1][:-1]))
    threads = 4
    version, generation, _, nodes = plane.membership()
    mapping = ring.assign(nodes)
    barrier = threading.Barrier(threads)

    def writer(_):
        barrier.wait(timeout=5)
        return restart.commit_assignment(version, generation, mapping)

    with ThreadPoolExecutor(threads) as pool:
        results = list(pool.map(writer, range(threads)))
    assert results.count(generation + 1) == 1
    assert results.count(-1) == threads - 1
    assert plane.coordinate() == restart.coordinate() == generation + 1
    s = plane.snapshot()
    assert s["active_members"] == 2 and s["desired"] == {str(k): v for k, v in mapping.items()}
    version, generation, _, nodes = plane.membership()
    time.sleep(0.20)
    # Even without an expiry sweep between snapshot and commit, a delayed coordinator loses.
    assert restart.commit_assignment(version, generation, ring.assign(nodes)) == -1
    assert restart.coordinate() == generation + 1
    s = restart.snapshot()
    assert s["desired"] == {} and s["members"]["a"]["status"] == "EXPIRED"
    assert not plane.heartbeat("a", "a-1") and not plane.register("a", "a-1")
    assert plane.register("a", "a-2") and not plane.heartbeat("a", "a-1")
    with pytest.raises(ResponseError, match="immutable"):
        plane.setup(member_ttl_ms=300)


def test_lease_competition_graceful_handoff_and_idempotent_grant(plane):
    plane.setup()
    assert plane.register("A", "session-A")
    plane.coordinate()
    _, _, held = plane.sync("A", "session-A", {})
    assert len(held) == 64
    assert plane.register("B", "session-B")
    plane.coordinate()
    p = next(k for k, v in ring.assign(["A", "B"]).items() if v == "B")
    old = held[p]
    assert plane.validate(p, "A", "session-A", old) and not plane.validate(
        p, "A", "session-A", old, reading=True
    )
    assert plane.acquire(p, "B", "session-B") is None
    assert plane.renew(p, "A", "session-A", old)
    assert not plane.renew(p, "B", "session-B", old)
    assert not plane.release(p, "B", "session-B", old)
    assert plane.release(p, "A", "session-A", old)
    barrier = threading.Barrier(8)

    def competitor(i):
        node = "A" if i % 2 else "B"
        with Redis.from_url(os.environ["EC_REDIS_URL"]) as client:
            other = Ownership(Streams(client, plane.prefix.split("{")[1][:-1]))
            barrier.wait(timeout=5)
            return node, other.acquire(p, node, "session-" + node)

    with ThreadPoolExecutor(8) as pool:
        grants = list(pool.map(competitor, range(8)))
    assert {token for node, token in grants if node == "A"} == {None}
    assert {token for node, token in grants if node == "B"} == {old + 1}
    assert plane.renew(p, "B", "session-B", old + 1)
    assert plane.renew(p, "B", "session-B", old + 1)
    assert not plane.release(p, "A", "session-A", old)
    assert plane.validate(p, "B", "session-B", old + 1, reading=True)
    s = plane.snapshot()
    moved = next(e for e in s["events"] if e["kind"] == "moved" and e["partition"] == p)
    assert moved["from_node"] == "A" and moved["to_node"] == "B" and moved["wait_ms"] >= 0
    assert s["leases"][str(p)]["token"] == old + 1
    print("P3_LEASE_COMPETITION", json.dumps({"partition": p, "grants": grants, "handoff": moved}))


def test_lease_expiry_and_same_name_restart(plane):
    plane.setup(member_ttl_ms=2000, lease_ttl_ms=100, drain_ms=200)
    plane.register("stable", "old")
    plane.coordinate()
    old = plane.acquire(1, "stable", "old")
    assert old == 1
    time.sleep(0.13)
    assert not plane.renew(1, "stable", "old", old)
    assert not plane.validate(1, "stable", "old", old)
    new = plane.acquire(1, "stable", "old")
    assert new == old + 1
    assert plane.drain("stable", "old")
    assert plane.heartbeat("stable", "old")
    assert plane.acquire(2, "stable", "old") is None
    assert not plane.validate(1, "stable", "old", new, reading=True)
    assert plane.validate(1, "stable", "old", new)
    assert plane.release(1, "stable", "old", new)
    assert plane.leave("stable", "old")
    assert plane.register("stable", "new")
    plane.coordinate()
    latest = plane.acquire(1, "stable", "new")
    assert latest == new + 1
    assert not plane.renew(1, "stable", "old", latest)
    assert not plane.release(1, "stable", "old", latest)
    assert plane.validate(1, "stable", "new", latest)
    assert not plane.heartbeat("stable", "old")


def test_drain_deadline_renewal_and_run_isolation(plane):
    plane.setup(lease_ttl_ms=1000, drain_ms=90)
    plane.register("node", "original")
    plane.coordinate()
    _, _, held = plane.sync("node", "original", {})
    assert plane.drain("node", "original")
    plane.coordinate()
    _, expected, renewed = plane.sync("node", "original", held)
    assert not expected and held == renewed
    other_run = "p3-other-" + uuid.uuid4().hex
    s = Streams(plane.client, other_run)
    plane.client.hset(s.meta, mapping={"status": "running", "partition_count": 64})
    other = Ownership(s)
    other.setup()
    other.register("node", "different")
    other.coordinate()
    assert other.acquire(0, "node", "different") == 1
    time.sleep(0.11)
    assert not plane.renew(0, "node", "original", held[0])
    assert other.validate(0, "node", "different", 1)
    assert not other.validate(0, "node", "original", 1)
    assert plane.snapshot()["leases"]["0"]["valid"] is False
