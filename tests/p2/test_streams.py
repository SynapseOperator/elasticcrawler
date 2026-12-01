"""P2 atomicity and delivery assertions against the project's Redis service."""

import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from redis import Redis, ResponseError

from elasticcrawler.distributed.contracts import Frontier, Page, task_id
from elasticcrawler.distributed.streams import Streams
from elasticcrawler.fetch import FetchResult

HOST = "site-001.sim"
SITE = f"http://{HOST}"
URL = os.environ.get("EC_REDIS_URL", "redis://redis:6379/0")


def fresh(**config):
    client = Redis.from_url(URL)
    streams = Streams(client, "test-" + uuid.uuid4().hex)
    streams.init("config-v1", allowed_hosts=[HOST], **config)
    return streams


def fetched(task, body=b"<html>\x00\xff\xc3</html>"):
    return Page.from_fetch(
        task,
        FetchResult(task.canonical_url, task.canonical_url, 200, "text/html", body, 1, 0.03),
        "test-fetcher",
    )


def test_concurrent_independent_clients_and_namespace():
    job = fresh()
    urls = [f"{SITE}/p/{n}" for n in range(32)]
    gate = threading.Barrier(6)

    def submit(i):
        with Redis.from_url(URL) as client:
            replica = Streams(client, job.run_id)
            gate.wait(timeout=10)
            return replica.admit(urls + urls)

    with ThreadPoolExecutor(6) as pool:
        assert sum(pool.map(submit, range(6))) == len(urls)
    other = fresh()
    assert other.admit(urls[:1]) == 1
    state = job.snapshot()
    assert state["outstanding"] == state["admitted"] == state["frontier_lag"] == len(urls)
    assert state["duplicates"] == 6 * 64 - 32
    rows = job.client.xrange(job.frontier(0))
    assert {row[b"task_id"].decode() for mid, row in rows} == {
        task_id(job.run_id, url) for url in urls
    }
    assert len(rows) == job.client.scard(job.prefix + ":admitted") == 32
    assert other.snapshot()["outstanding"] == 1
    print(
        f"atomic admission: 6 independent clients, 384 candidates, {len(rows)} frontier rows, "
        f"{state['duplicates']} duplicate discoveries, {state['outstanding']} outstanding"
    )


def test_wrong_type_and_invalid_counter_fail_before_writes():
    job = fresh()
    k = job.prefix + ":host_counts"
    # A single, isolated fault-injection namespace; no service-wide cleanup.
    job.client.set(k, "wrong-type")
    with pytest.raises(ResponseError, match="unexpected type"):
        job.admit([SITE + "/bad"])
    assert job.client.xlen(job.frontier(0)) == job.client.scard(job.prefix + ":admitted") == 0
    job.client.delete(k)
    for invalid in ("broken-counter", "01"):
        job.client.hset(k, HOST, invalid)
        with pytest.raises(ResponseError, match="integer"):
            job.admit([SITE + "/a", SITE + "/b"])
        assert job.client.xlen(job.frontier(0)) == 0
        assert job.client.scard(job.prefix + ":admitted") == 0
        assert job.client.hlen(job.prefix + ":states") == 0
    assert int(job.client.hget(job.meta, "outstanding")) == 0
    job.abort()
    assert job.status() == "error"


@pytest.mark.parametrize("role", ["fetcher", "parser"])
def test_message_must_match_authorized_stage_before_work(role):
    job = fresh()
    job.admit([SITE + "/a"])
    job.seal()
    if role == "fetcher":
        stream = job.frontier(0)
        read = job.read_frontier
    else:
        ((mid, task),) = job.read_frontier("fetch")
        job.publish(mid, fetched(task))
        stream = job.pages
        read = job.read_pages
    _, fields = job.client.xrange(stream)[0]
    job.client.xadd(stream, fields)  # Structurally valid copy with an unregistered Stream ID.
    with pytest.raises(ValueError, match="registered task state"):
        read("test-consumer", count=2)
    assert job.snapshot()["streams"][stream]["pending"] == 2


def test_binary_wire_replay_and_idempotent_terminal():
    j = fresh()
    u = SITE + "/hello"
    assert j.admit([u, u + "#ref"]) == 1
    j.seal()
    with pytest.raises(ResponseError, match="sealed"):
        j.admit([SITE + "/new"])
    ((mid, t),) = j.read_frontier("fetch-A")
    assert j.advance(0) == "running" and j.snapshot()["frontier_pending"] == 1
    j.init("config-v1", allowed_hosts=[HOST])
    assert j.read_frontier("fetch-B", block_ms=1) == []
    assert j.pending_frontier("fetch-A") == [(mid, t)]
    assert j.claim("fetcher", "missing", "fetch-B") == []
    assert j.claim("fetcher", "fetch-A", "fetch-B") == [(mid, t)]
    p = fetched(t)
    with pytest.raises(ResponseError, match="message identity"):
        j.publish("0-0", p)
    assert j.snapshot()["frontier_pending"] == 1
    assert j.publish(mid, p)
    assert not j.publish(mid, p)
    before = j.snapshot()
    assert before["frontier_pending"] == 0 and before["pages_lag"] == before["outstanding"] == 1
    ((pid, decoded),) = j.read_pages("parser-A")
    assert decoded == p and decoded.body == b"<html>\x00\xff\xc3</html>"
    assert j.pending_pages("parser-A") == [(pid, p)]
    assert j.claim("parser", "parser-A", "parser-B") == [(pid, p)]
    with pytest.raises(ResponseError, match="message identity"):
        j.finish("0-0", p, True)
    assert j.snapshot()["pages_pending"] == 1
    assert j.finish(pid, p, True) and not j.finish(pid, p, True)
    assert j.advance(1) == "running"  # SQL outbox still open.
    assert j.advance(0) == "completed"
    with pytest.raises(ResponseError, match="closed"):
        j.admit([u])
    done = j.snapshot()
    assert (
        done["succeeded"] == 1
        and done["outstanding"] == done["pages_pending"] == done["pages_lag"] == 0
    )
    assert done["streams"][j.pages]["length"] == 1  # History is retained after ACK.
    assert j.advance(0) == "completed"


@pytest.mark.parametrize(
    "field,bad",
    [
        (b"schema_version", b"2"),
        (b"partition", b"1"),
        (b"task_id", b"bad"),
        (b"depth", b"-2"),
        (b"body_bytes", b"5"),
    ],
)
def test_reject_invalid_page_contract(field, bad):
    run = "protocol"
    url = SITE + "/p"
    t = Frontier(run, task_id(run, url), url, "", 0)
    msg = fetched(t).encode()
    raw = {k.encode(): v if isinstance(v, bytes) else str(v).encode() for k, v in msg.items()}
    with pytest.raises(ValueError):
        Page.decode({**raw, field: bad}, run)
    with pytest.raises(ValueError):
        Page.decode(raw, "another-run")


def test_limits_and_config_identity():
    job = fresh(max_depth=1, max_pages=3, per_host_pages=2)
    with pytest.raises(ResponseError, match="mismatch"):
        job.init("wrong", allowed_hosts=[HOST])
    assert job.admit([SITE + "/a", SITE + "/b", SITE + "/c", "http://other.sim/a"]) == 2
    job.seal()
    for mid, t in job.read_frontier("f", count=3):
        job.publish(mid, fetched(t))
    for mid, p in job.read_pages("p", count=3):
        job.finish(mid, p, True)
    assert job.advance(0) == "limited"
    state = job.snapshot()
    assert state["limited"] == state["out_of_scope"] == 1
    assert state["succeeded"] == 2 and state["outstanding"] == 0
