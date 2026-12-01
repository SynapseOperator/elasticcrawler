"""Real Redis partition admission, fenced delivery and global BFS barriers."""

import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pytest
from redis import Redis, ResponseError

from elasticcrawler.distributed.contracts import Page
from elasticcrawler.distributed.ownership import Ownership
from elasticcrawler.distributed.ring import host_partition
from elasticcrawler.distributed.streams import LeaseLost, Streams
from elasticcrawler.fetch import FetchResult

HOSTS = [f"site-{n:03}.sim" for n in range(1, 17)]
URLS = [f"http://{host}/seed" for host in HOSTS]
REDIS_URL = os.environ.get("EC_REDIS_URL", "redis://redis:6379/0")


@pytest.fixture
def stream():
    with Redis.from_url(REDIS_URL, protocol=2) as client:
        job = Streams(client, "partitions-" + uuid.uuid4().hex)
        job.init("test-profile", allowed_hosts=HOSTS, partition_count=64)
        yield job


def fetched(task, session):
    url = task.canonical_url
    return Page.from_fetch(
        task, FetchResult(url, url, 200, "text/html", b"\x00hello", 1, 0.03), session
    )


def test_partition_batch_preflight_and_concurrent_replay(stream):
    partitions = [host_partition(host) for host in HOSTS]
    last = stream.frontier(0, partitions[-1])
    stream.client.set(last, "wrong type")
    with pytest.raises(ResponseError, match="unexpected type"):
        stream.admit(URLS)
    assert stream.snapshot()["admitted"] == 0
    assert not stream.client.exists(
        stream.prefix + ":frontiers", stream.prefix + ":partition_admitted"
    )
    # Only this fixture's deliberately invalid key is removed.
    stream.client.delete(last)
    gate = threading.Barrier(4)

    def submit(_):
        with Redis.from_url(REDIS_URL, protocol=2) as client:
            replica = Streams(client, stream.run_id)
            gate.wait(timeout=10)
            return replica.admit(URLS + URLS)

    with ThreadPoolExecutor(4) as pool:
        assert sum(pool.map(submit, range(4))) == len(HOSTS)
    assert stream.admit(URLS) == 0
    snapshot = stream.snapshot()
    assert snapshot["frontier_lag"] == snapshot["outstanding"] == len(HOSTS)
    assert len(snapshot["partitions"]) == 64
    for p in set(partitions):
        rows = stream.client.xrange(stream.frontier(0, p))
        assert {r[b"canonical_url"].decode() for _, r in rows} == {
            url for url, partition in zip(URLS, partitions, strict=True) if partition == p
        }
        assert (
            snapshot["partitions"][p]["admitted"] == snapshot["partitions"][p]["lag"] == len(rows)
        )
    with pytest.raises(ResponseError, match="mismatch"):
        stream.init("test-profile", allowed_hosts=HOSTS, partition_count=1)
    with pytest.raises(ValueError, match="lease"):
        stream.read_frontier("legacy-reader")


def test_same_message_id_in_two_streams_and_global_barrier(stream):
    host_a, host_b = HOSTS[:2]
    a, b = map(host_partition, (host_a, host_b))
    assert a != b
    authority = Ownership(stream)
    authority.setup()
    assert authority.register("node", "session")
    authority.coordinate()
    leases = {p: authority.acquire(p, "node", "session") for p in (a, b)}
    stream.admit(URLS[:2])
    stream.seal()
    # One server-side admission creates both streams at the same Redis command time.
    (m1, t1), (m2, t2) = stream.read_owned("node", "session", leases, 2)
    assert m1 == m2 and t1.frontier_stream != t2.frontier_stream
    page = fetched(t1, "session")
    with pytest.raises(ResponseError, match="message identity"):
        stream.publish_owned(m2, replace(page, partition=b), "node", "session", leases[b])
    for wrong in (
        replace(page, frontier_stream=t2.frontier_stream),
        replace(page, canonical_url=t2.canonical_url),
    ):
        with pytest.raises(ResponseError, match="authorized source"):
            stream.publish_owned(m1, wrong, "node", "session", leases[a])
    assert stream.client.xlen(stream.pages) == 0
    assert stream.pending_owned(b, "session") == stream.pending_owned(a, "session") == 1
    assert stream.publish_owned(m1, page, "node", "session", leases[a])
    ((pid, delivered),) = stream.read_pages("parser")
    child = f"http://{host_b}/child"
    assert stream.admit([child], t1.canonical_url, 1) == 1
    stream.finish(pid, delivered, True)
    assert stream.advance(0) == "running" and stream.snapshot()["depth"] == 0
    assert not stream.read_owned("node", "session", leases)
    stream.publish_owned(m2, fetched(t2, "session"), "node", "session", leases[b])
    ((pid, delivered),) = stream.read_pages("parser")
    assert stream.admit([child], t2.canonical_url, 1) == 0
    stream.finish(pid, delivered, True)
    assert stream.advance(0) == "running" and stream.snapshot()["depth"] == 1
    ((mid, task),) = stream.read_owned("node", "session", leases)
    assert task.canonical_url == child and task.depth == 1 and task.partition == b
    stream.publish_owned(mid, fetched(task, "session"), "node", "session", leases[b])
    ((pid, delivered),) = stream.read_pages("parser")
    stream.finish(pid, delivered, True)
    # Even with zero logical work, an undelivered historical-partition entry blocks closure.
    history = stream.frontier(0, a)
    _, fields = stream.client.xrange(history)[0]
    stream.client.xadd(history, fields)
    assert stream.advance(0) == "running" and stream.snapshot()["frontier_lag"] == 1


def test_old_fetch_context_cannot_ack_and_authorized_pages_survive_transfer(stream):
    p = host_partition(HOSTS[0])
    urls = [URLS[0] + suffix for suffix in ("/1", "/2", "/3")]
    auth = Ownership(stream)
    auth.setup(member_ttl_ms=400, lease_ttl_ms=350)
    assert auth.register("A", "old")
    auth.coordinate()
    first = auth.acquire(p, "A", "old")
    assert first is not None
    stream.admit(urls)
    stream.seal()
    (m1, t1), (m2, t2) = stream.read_owned("A", "old", {p: first}, 2)
    assert stream.publish_owned(m1, fetched(t1, "old"), "A", "old", first)
    paused_result = fetched(t2, "old")
    time.sleep(0.45)
    assert auth.register("B", "new")
    auth.coordinate()
    second = auth.acquire(p, "B", "new")
    assert second > first
    assert not auth.renew(p, "A", "old", first)
    assert not stream.read_owned("A", "old", {p: first})
    with pytest.raises(LeaseLost):
        stream.publish_owned(m2, paused_result, "A", "old", first)
    assert not auth.release(p, "A", "old", first)
    assert stream.pending_owned(p, "old") == 1
    with pytest.raises(LeaseLost, match="pending entry"):
        stream.publish_owned(m2, fetched(t2, "new"), "B", "new", second)
    before = stream.snapshot()
    assert before["status"] == "running" and before["frontier_lag"] == 1
    assert before["pages_lag"] == before["frontier_pending"] == 1
    ((pid, page),) = stream.read_pages("parser")
    assert page.owner_node == "A" and page.fetch_session == "old" and page.fencing_token == first
    assert (page.frontier_stream, page.frontier_id) == (stream.frontier(0, p), m1)
    assert stream.finish(pid, page, True)
    # The former task handler has exited; the operator explicitly nominates its PEL.
    assert stream.read_owned("B", "new", {p: second}, old_consumer="old") == [(m2, t2)]
    assert stream.publish_owned(m2, fetched(t2, "new"), "B", "new", second)
    assert not stream.publish_owned(m2, fetched(t2, "new"), "B", "new", second)
    ((mid, task),) = stream.read_owned("B", "new", {p: second})
    assert stream.publish_owned(mid, fetched(task, "new"), "B", "new", second)
    for mid, page in stream.read_pages("parser", count=2):
        assert page.fencing_token == second
        assert stream.finish(mid, page, True)
    assert stream.advance(0) == "completed"
    final = stream.snapshot()
    assert final["frontier_pending"] == final["pages_pending"] == final["outstanding"] == 0
    assert final["partitions"][p]["completed"] == 3
    assert {
        event["operation"] for event in auth.snapshot()["events"] if event["kind"] == "denied"
    } >= {"read", "publish", "pending_owner"}


def test_same_session_new_epoch_requires_redelivery(stream):
    partition = host_partition(HOSTS[0])
    auth = Ownership(stream)
    auth.setup(member_ttl_ms=10000, lease_ttl_ms=400)
    assert auth.register("A", "first-session")
    auth.coordinate()
    token = auth.acquire(partition, "A", "first-session")
    assert token is not None
    stream.admit([URLS[0]])
    stream.seal()
    binding_key = stream.prefix + ":delivery_epochs"
    stream.client.set(binding_key, "wrong type")
    with pytest.raises(ResponseError, match="unexpected type"):
        stream.read_owned("A", "first-session", {partition: token})
    assert stream.pending_owned(partition, "first-session") == 0
    stream.client.delete(binding_key)  # This test's injected key in its unique run.
    ((mid, task),) = stream.read_owned("A", "first-session", {partition: token})
    response = fetched(task, "first-session")

    # The session outlives its lease and still owns the original PEL entry.
    time.sleep(0.45)
    newer = auth.acquire(partition, "A", "first-session")
    assert newer > token
    with pytest.raises(LeaseLost, match="delivery epoch"):
        stream.publish_owned(mid, response, "A", "first-session", newer)
    assert stream.pending_owned(partition, "first-session") == 1
    assert stream.client.xlen(stream.pages) == 0

    # Stop this session before its successor explicitly claims the retained entry.
    assert auth.release(partition, "A", "first-session", newer)
    assert auth.leave("A", "first-session")
    assert auth.register("A", "successor")
    auth.coordinate()
    last = auth.acquire(partition, "A", "successor")
    assert last > newer
    ((claimed_id, delivered),) = stream.read_owned(
        "A", "successor", {partition: last}, old_consumer="first-session"
    )
    assert (claimed_id, delivered) == (mid, task)
    fresh = fetched(delivered, "successor")
    assert stream.publish_owned(mid, fresh, "A", "successor", last)
    assert not stream.client.exists(binding_key)
    assert not stream.publish_owned(mid, fresh, "A", "successor", last)
    ((pid, page),) = stream.read_pages("parser")
    assert page.fencing_token == last and page.fetch_session == "successor"
    assert stream.finish(pid, page, True)
    assert stream.advance(0) == "completed"
