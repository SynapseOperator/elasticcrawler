"""Exercise bounded reclamation and stale Fetcher isolation on an actual Redis PEL."""

import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from redis import Redis, ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

from elasticcrawler.distributed.contracts import Page
from elasticcrawler.distributed.controller import digest, initialize
from elasticcrawler.distributed.frontier_recovery import FrontierRecovery
from elasticcrawler.distributed.ownership import Ownership
from elasticcrawler.distributed.partition_worker import partition_worker
from elasticcrawler.distributed.ring import host_partition
from elasticcrawler.distributed.storage import Storage
from elasticcrawler.distributed.streams import LeaseLost, Streams
from elasticcrawler.distributed.workers import parse_worker
from elasticcrawler.fetch import FetchOptions, FetchResult
from elasticcrawler.reconcile import reconcile
from elasticcrawler.simweb.audit import export_truth
from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import create_server

HOST = "site-001.sim"
URL = f"http://{HOST}/p/0"
PART = host_partition(HOST)


@pytest.fixture
def job():
    with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as client:
        stream = Streams(client, "fetch-recovery-" + uuid.uuid4().hex)
        stream.init("test", allowed_hosts=[HOST], partition_count=64, automatic_recovery=True)
        plane = Ownership(stream)
        plane.setup(lease_ttl_ms=600, member_ttl_ms=10000)
        yield stream, plane


def owner(control, node, session):
    assert control.register(node, session)
    control.coordinate()
    token = control.acquire(PART, node, session)
    assert token
    return token


def page(task, session):
    url = task.canonical_url
    return Page.from_fetch(task, FetchResult(url, url, 200, "text/html", b"ok", 1, 0.01), session)


def test_frontier_recovery_cursor_skips_busy_entries_and_resumes_lost_claim_reply(job):
    stream, control = job
    token = owner(control, "worker", "a")
    leased = {PART: token}
    stream.admit([f"http://{HOST}/p/{i}" for i in range(40)])
    delivered = stream.read_owned("worker", "a", leased, 40)
    assert len(delivered) == 40
    active = {f"0:{PART}:{mid}" for mid, _ in delivered[:32]}
    recovery = FrontierRecovery(stream, "worker", "a")
    assert recovery.scan(leased, 2, active) == []
    # Discard the first reply after Redis claims the untracked deliveries.
    assert recovery.scan(leased, 2, active) == delivered[32:34]
    claimed = []
    for _ in range(10):
        batch = recovery.scan(leased, 2, active)
        assert len(batch) <= 2
        for mid, _ in batch:
            assert f"0:{PART}:{mid}" not in active
            active.add(f"0:{PART}:{mid}")
        claimed.extend(batch)
    assert set(claimed) == set(delivered[32:]) and len(claimed) == 8
    assert stream.pending_owned(PART, "a") == 40
    assert recovery.scan(leased, 2, active) == []


def test_expired_frontier_is_reclaimed_only_by_authorized_session(job):
    stream, control = job
    token = owner(control, "first", "a")
    stream.admit([URL])
    ((mid, task),) = stream.read_owned("first", "a", {PART: token})
    assert not FrontierRecovery(stream, "second", "b").scan({PART: token}, 1, set())
    assert stream.pending_owned(PART, "a") == 1
    assert control.leave("first", "a")
    assert control.register("second", "b")
    control.coordinate()
    limit = time.monotonic() + 3
    while not (new_token := control.acquire(PART, "second", "b")):
        assert time.monotonic() < limit
        time.sleep(0.02)
    assert new_token > token
    with ThreadPoolExecutor(2) as pool:
        contenders = [
            pool.submit(FrontierRecovery(stream, node, session).scan, {PART: new_token}, 1, set())
            for node, session in [("first", "a"), ("second", "b")]
        ]
        assert [c.result(timeout=2) for c in contenders] == [[], [(mid, task)]]
    with pytest.raises(LeaseLost):
        stream.publish_owned(mid, page(task, "a"), "first", "a", token)
    assert stream.pending_owned(PART, "a") == 0 and stream.pending_owned(PART, "b") == 1
    assert stream.publish_owned(mid, page(task, "b"), "second", "b", new_token)
    claims = [
        json.loads(fields[b"event"])
        for _, fields in stream.client.xrange(stream.prefix + ":recovery_events")
    ]
    record = next(e for e in claims if e["kind"] == "claim")
    assert (record["task_id"], record["from_session"], record["token"]) == (
        task.task_id,
        "a",
        new_token,
    )
    completed = next(e for e in claims if e["kind"] == "recovered")
    assert (completed["task_id"], completed["session"], completed["mid"]) == (
        task.task_id,
        "b",
        mid,
    )
    assert completed["at_ms"] >= record["at_ms"]


def test_same_session_must_reclaim_before_publishing_under_new_token(job):
    stream, control = job
    token = owner(control, "worker", "same")
    stream.admit([URL])
    ((mid, task),) = stream.read_owned("worker", "same", {PART: token})
    assert control.release(PART, "worker", "same", token)
    newer = control.acquire(PART, "worker", "same")
    assert newer > token
    with pytest.raises(LeaseLost):
        stream.publish_owned(mid, page(task, "same"), "worker", "same", newer)
    recovery = FrontierRecovery(stream, "worker", "same")
    assert recovery.scan({PART: newer}, 1, {f"0:{PART}:{mid}"}) == []
    assert recovery.scan({PART: newer}, 1, set()) == [(mid, task)]
    with pytest.raises(LeaseLost):
        stream.publish_owned(mid, page(task, "same"), "worker", "same", token)
    assert stream.publish_owned(mid, page(task, "same"), "worker", "same", newer)


def test_bad_delivery_binding_preserves_frontier_pel_and_diagnosis(job):
    stream, control = job
    token = owner(control, "worker", "a")
    stream.admit([URL])
    ((mid, _),) = stream.read_owned("worker", "a", {PART: token})
    stream.client.hdel(stream.prefix + ":delivery_epochs", f"0:{PART}:{mid}")
    with pytest.raises(ResponseError, match="disagrees"):
        FrontierRecovery(stream, "worker", "a").scan({PART: token}, 1, set())
    assert stream.pending_owned(PART, "a") == 1 and stream.client.xlen(stream.pages) == 0


def test_reader_resuming_after_completed_handoff_does_not_abort(job, monkeypatch):
    stream, control = job
    token = owner(control, "first", "a")
    stream.admit([URL])
    decode = stream._decode

    def transfer(role, entries, source):
        ((mid, task),) = decode(role, entries, source)
        assert control.release(PART, "first", "a", token)
        assert control.leave("first", "a")
        new = owner(control, "second", "b")
        assert FrontierRecovery(stream, "second", "b").scan({PART: new}, 1, set()) == [(mid, task)]
        assert stream.publish_owned(mid, page(task, "b"), "second", "b", new)
        return decode(role, entries, source)

    # Resume in the client-side decode after the authenticated Redis read.
    monkeypatch.setattr(stream, "_decode", transfer)
    assert stream.read_owned("first", "a", {PART: token}) == []
    assert stream.status() == "running" and stream.client.xlen(stream.pages) == 1


def test_worker_recovers_own_lost_read_reply_via_real_http(job, monkeypatch):
    stream, control = job
    stream.admit([URL])
    stream.seal()
    read = stream.read_owned
    lost = []

    def drop_once(*args, **kwargs):
        rows = read(*args, **kwargs)
        if rows and not lost:
            lost.extend(rows)
            raise RedisTimeoutError("injected after confirmed Redis read")
        return rows

    monkeypatch.setattr(stream, "read_owned", drop_once)
    profile = Config(seed=8, sites=1, pages=8, min_links=2, max_links=3, internal_ratio=1)
    with create_server(profile, ("127.0.0.1", 0)) as http, ThreadPoolExecutor(1) as pool:
        server = pool.submit(http.serve_forever, 0.05)
        options = FetchOptions(frozenset({HOST}), "127.0.0.1", http.server_port)

        async def exercise():
            stop = asyncio.Event()
            worker = asyncio.create_task(
                partition_worker(
                    stream,
                    "test",
                    options,
                    node_id="worker",
                    heartbeat_ms=50,
                    renew_ms=100,
                    automatic_recovery=True,
                    stop=stop,
                )
            )
            try:
                while not stream.client.xlen(stream.pages):
                    if worker.done():
                        await worker
                    control.coordinate()
                    await asyncio.sleep(0.02)
            finally:
                stop.set()
                await worker

        async def bounded():
            async with asyncio.timeout(12):
                await exercise()

        try:
            asyncio.run(bounded())
        finally:
            http.shutdown()
            server.result(timeout=2)
    assert len(lost) == 1
    ((_, fields),) = stream.client.xrange(stream.pages)
    message = Page.decode(fields, stream.run_id)
    assert message.task_id == lost[0][1].task_id and message.status == 200
    assert message.body.startswith(b"<!doctype html>")
    (metrics,) = [json.loads(raw) for raw in stream.client.hvals(stream.prefix + ":workers")]
    assert metrics["uncertain_replies"] == metrics["replays"] == metrics["completed"] == 1


def test_sigterm_drain_timeout_leaves_work_for_automatic_successor(tmp_path):
    run = "graceful-frontier-" + uuid.uuid4().hex
    profile = Config(seed=8, sites=1, pages=8, min_links=2, max_links=3, internal_ratio=1)
    config = dict(
        seeds=[URL],
        hosts=[HOST],
        partition_count=64,
        virtual_nodes=128,
        automatic_recovery=True,
        max_depth=20,
        max_pages=20,
        per_host_pages=20,
        max_url_length=256,
        member_ttl_ms=2000,
        lease_ttl_ms=1500,
        drain_ms=300,
    )
    with (
        Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as client,
        Storage() as db,
        create_server(profile, ("127.0.0.1", 0)) as http,
        ThreadPoolExecutor(1) as pool,
    ):
        db.migrate()
        streams = Streams(client, run)
        initialize(db, streams, run, config, "test")
        ctl = Ownership(streams)
        client.set(streams.prefix + ":fault:arm", "fetch_received")
        program = """
import asyncio,os,sys
from redis import Redis
from elasticcrawler.distributed.partition_worker import partition_worker
from elasticcrawler.distributed.streams import Streams
from elasticcrawler.fetch import FetchOptions
run,digest,host,port=sys.argv[1:]
options=FetchOptions(frozenset({host}), "127.0.0.1", int(port))
with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as client:
    asyncio.run(partition_worker(Streams(client,run),digest,options,node_id="departing",
        automatic_recovery=True,heartbeat_ms=50,renew_ms=100))
"""
        server = pool.submit(http.serve_forever, 0.05)
        try:
            with subprocess.Popen(
                [sys.executable, "-c", program, run, digest(config), HOST, str(http.server_port)]
            ) as child:
                try:
                    end = time.monotonic() + 8
                    while not (raw := client.get(streams.prefix + ":fault:hit")):
                        assert child.poll() is None and time.monotonic() < end
                        ctl.coordinate()
                        time.sleep(0.02)
                    held = json.loads(raw)
                    assert streams.pending_owned(PART, held["session"]) == 1
                    child.terminate()  # SIGTERM in the Compose integration container.
                    assert child.wait(timeout=4) == 0
                    assert streams.pending_owned(PART, held["session"]) == 1
                    events = ctl.snapshot()["events"]
                    assert any(
                        e["kind"] == "draining" and e["session"] == held["session"] for e in events
                    )
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.wait(timeout=3)
            options = FetchOptions(frozenset({HOST}), "127.0.0.1", http.server_port)

            async def run_survivors():
                async def coordinate():
                    while streams.status() == "running":
                        ctl.coordinate()
                        streams.advance(db.pending_count(run))
                        await asyncio.sleep(0.02)

                async with asyncio.timeout(15), asyncio.TaskGroup() as tasks:
                    tasks.create_task(
                        partition_worker(
                            streams,
                            digest(config),
                            options,
                            node_id="survivor",
                            automatic_recovery=True,
                            heartbeat_ms=50,
                            renew_ms=100,
                            stop=asyncio.Event(),
                        )
                    )
                    tasks.create_task(
                        parse_worker(
                            streams,
                            db,
                            digest(config),
                            node_id="parser",
                            automatic_recovery=True,
                            heartbeat_ms=50,
                            member_ttl_ms=2000,
                            stop=asyncio.Event(),
                        )
                    )
                    tasks.create_task(coordinate())

            asyncio.run(run_survivors())
        finally:
            http.shutdown()
            server.result(timeout=2)
        assert streams.status() == "completed"
        db.set_status(run, "completed")
        db.export(run, tmp_path)
        oracle = tmp_path / "truth.jsonl"
        export_truth(profile, oracle)
        result = reconcile(tmp_path, oracle)
        assert result["ok"] and result["successful_pages"] == 8
        history = [
            json.loads(v[b"event"]) for _, v in client.xrange(streams.prefix + ":recovery_events")
        ]
        (claim,) = [e for e in history if e["kind"] == "claim" and e["role"] == "fetcher"]
        assert (claim["from_session"], claim["task_id"], claim["node"]) == (
            held["session"],
            held["task_id"],
            "survivor",
        )
        print(
            "P4_GRACEFUL",
            json.dumps(
                dict(
                    run_id=run,
                    old_session=held["session"],
                    victim_exit=0,
                    retained_pel=1,
                    claim=claim,
                    pages=result["successful_pages"],
                    edges=result["observed_edges"],
                )
            ),
        )
