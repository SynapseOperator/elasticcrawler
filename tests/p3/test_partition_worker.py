"""Wire-level lease policy and real process suspension across a partition handoff."""

import asyncio
import json
import multiprocessing
import os
import signal
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace

import pytest
from redis import Redis

from elasticcrawler.distributed.contracts import Page
from elasticcrawler.distributed.controller import digest, initialize
from elasticcrawler.distributed.ownership import Ownership
from elasticcrawler.distributed.partition_worker import partition_worker
from elasticcrawler.distributed.ring import host_partition
from elasticcrawler.distributed.storage import Storage
from elasticcrawler.distributed.streams import LeaseLost, Streams
from elasticcrawler.distributed.workers import parse_worker, process_page
from elasticcrawler.fetch import Fetcher, FetchOptions
from elasticcrawler.reconcile import reconcile
from elasticcrawler.simweb.audit import export_truth
from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import SiteHandler, create_server

HOST = "site-001.sim"
ROOT = f"http://{HOST}"
PART = host_partition(HOST)
PROFILE = Config(seed=8, sites=1, pages=8, min_links=2, max_links=3, internal_ratio=1)


@contextmanager
def live_site(profile=PROFILE, handler=SiteHandler):
    with create_server(profile, ("127.0.0.1", 0)) as server:
        server.RequestHandlerClass = handler
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield FetchOptions(
                frozenset(server.graph.hosts),
                "127.0.0.1",
                server.server_port,
                rate=1000,
                same_host_redirects_only=True,
            )
        finally:
            server.shutdown()
            thread.join()


def old_process(run_id, options, pipe):
    """Keep live fetched bytes, delivery ID and the original token across SIGSTOP."""
    with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as client:
        streams = Streams(client, run_id)
        authority = Ownership(streams)
        node, session = "A", "original-A-session"
        assert authority.register(node, session)
        authority.coordinate()
        token = authority.acquire(PART, node, session)
        records = streams.read_owned(node, session, {PART: token}, 2)
        assert len(records) == 2

        async def fetch_and_hold():
            async with Fetcher(options) as fetcher:
                for index, (mid, task) in enumerate(records):
                    response = await fetcher.fetch(task.canonical_url)
                    assert response.status == 200
                    page = Page.from_fetch(task, response, session)
                    if index == 0:
                        assert streams.publish_owned(mid, page, node, session, token)
                pipe.send((token, mid))
                # Parent resumes this exact process after assignment and lease transfer.
                pipe.recv()
                renewed = authority.renew(PART, node, session, token)
                reads = streams.read_owned(node, session, {PART: token})
                with pytest.raises(LeaseLost):
                    streams.publish_owned(mid, page, node, session, token)
                pipe.send(
                    {
                        "renewed": renewed,
                        "reads": len(reads),
                        "publish_and_ack": "rejected",
                        "old_pel": streams.pending_owned(PART, session),
                    }
                )

        asyncio.run(fetch_and_hold())


def test_suspended_owner_cannot_ack_and_stopped_pel_recovers(tmp_path):
    run_id = "suspended-" + uuid.uuid4().hex
    seeds = [ROOT + f"/p/{i}" for i in range(3)]
    config = dict(
        hosts=[HOST],
        seeds=seeds,
        max_depth=30,
        max_pages=20,
        per_host_pages=20,
        max_url_length=512,
        partition_count=64,
        virtual_nodes=128,
        member_ttl_ms=700,
        lease_ttl_ms=900,
        drain_ms=700,
    )
    with (
        Storage() as db,
        Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as client,
        live_site() as options,
    ):
        db.migrate()
        streams = Streams(client, run_id)
        initialize(db, streams, run_id, config, "test")
        authority = Ownership(streams)
        ctx = multiprocessing.get_context("spawn")
        with _child_channel(ctx, run_id, options) as (process, pipe):
            assert pipe.poll(12), "old owner did not fetch both real pages"
            old_token, original_id = pipe.recv()
            if hasattr(signal, "SIGSTOP"):
                os.kill(process.pid, signal.SIGSTOP)
            before = streams.snapshot()
            assert before["frontier_pending"] == before["pages_lag"] == before["frontier_lag"] == 1
            assert before["outstanding"] == 3
            token = None
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                authority.coordinate()
                if authority.snapshot(False)["members"]["A"]["status"] == "EXPIRED":
                    assert authority.register("B", "successor")
                    authority.coordinate()
                    token = authority.acquire(PART, "B", "successor")
                    if token:
                        break
                time.sleep(0.03)
            assert token and token > old_token
            # B cannot use its new lease to ACK the entry still pending under A.
            assert streams.pending_owned(PART, "original-A-session") == 1
            if hasattr(signal, "SIGCONT"):
                os.kill(process.pid, signal.SIGCONT)
            pipe.send("resume")
            assert pipe.poll(8)
            denied = pipe.recv()
            process.join(4)
            assert process.exitcode == 0
        assert denied == {"renewed": False, "reads": 0, "publish_and_ack": "rejected", "old_pel": 1}
        assert (
            streams.status() == "running" and streams.pending_owned(PART, "original-A-session") == 1
        )
        # The first authorized Page from A survives the transfer to token B.
        ((mid, accepted),) = streams.read_pages("first-parser")
        assert accepted.fencing_token == old_token
        with ThreadPoolExecutor(1) as pool:
            assert asyncio.run(process_page(streams, db, mid, accepted, "first-parser", pool))
        assert db.stats(run_id)["pages"] == 1
        assert authority.release(PART, "B", "successor", token)
        assert authority.leave("B", "successor")

        async def finish():
            async def coordinate():
                while streams.status() == "running":
                    authority.coordinate()
                    streams.advance(db.pending_count(run_id))
                    await asyncio.sleep(0.02)

            async with asyncio.timeout(15), asyncio.TaskGroup() as jobs:
                jobs.create_task(
                    partition_worker(
                        streams,
                        digest(config),
                        options,
                        node_id="B",
                        heartbeat_ms=100,
                        renew_ms=100,
                        high_water=1,
                        low_water=0,
                        old_consumer="original-A-session",
                        stop=asyncio.Event(),
                    )
                )
                jobs.create_task(parse_worker(streams, db, digest(config), workers=1, prefetch=1))
                jobs.create_task(coordinate())

        asyncio.run(finish())
        end = streams.snapshot()
        assert end["frontier_pending"] == end["pages_pending"] == end["outstanding"] == 0
        assert end["status"] == "completed" and db.pending_count(run_id) == 0
        metrics = [json.loads(v) for v in client.hvals(streams.prefix + ":workers")]
        assert sum(n["replays"] for n in metrics) == 1
        db.set_status(run_id, end["status"])
        db.export(run_id, tmp_path)
        truth = tmp_path / "truth.jsonl"
        export_truth(PROFILE, truth)
        score = reconcile(tmp_path, truth)
        assert score["ok"] and score["successful_pages"] == PROFILE.pages
        print(
            "P3_FENCING",
            json.dumps(
                {
                    "run_id": run_id,
                    "original_pid": process.pid,
                    "suspension": "SIGSTOP/SIGCONT"
                    if hasattr(signal, "SIGSTOP")
                    else "pipe barrier",
                    "old_token": old_token,
                    "new_token": token,
                    "partition": PART,
                    "original_id": original_id,
                    "stale_operations": denied,
                    "claim_after_process_exit": process.exitcode,
                    "replays": 1,
                    "accepted_page_survived": True,
                    "final_pending": end["frontier_pending"],
                    "pages": score["successful_pages"],
                    "edges": score["observed_edges"],
                    "reconciled": score["ok"],
                }
            ),
        )


@contextmanager
def _child_channel(ctx, run_id, options):
    parent, child = ctx.Pipe()
    process = ctx.Process(target=old_process, args=(run_id, options, child))
    process.start()
    child.close()
    try:
        yield process, parent
    finally:
        parent.close()
        if process.is_alive():
            process.kill()
        process.join(5)


def test_lease_guard_after_pacing_on_retries_and_across_redirects():
    hits = Counter()
    run_id = "wire-" + uuid.uuid4().hex
    with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as redis:
        s = Streams(redis, run_id)
        s.init("digest", allowed_hosts=[HOST, "site-002.sim"], partition_count=64)
        own = Ownership(s)
        own.setup()
        assert own.register("wire", "wire-session")
        own.coordinate()
        token = own.acquire(PART, "wire", "wire-session")
        assert token

        class Routes(SiteHandler):
            def do_GET(self):
                hits[self.headers["Host"], self.path] += 1
                if self.path == "/p/same":
                    self.reply(302, b"", location="/p/0")
                elif self.path == "/p/cross":
                    self.reply(302, b"", location="http://site-002.sim/p/4")
                elif self.path == "/p/retry":
                    own.release(PART, "wire", "wire-session", token)
                    self.reply(503, b"retry")
                else:
                    super().do_GET()

        async def requests(options):
            nonlocal token
            checked = asyncio.Event()

            def authorize():
                checked.set()
                if not own.validate(PART, "wire", "wire-session", token):
                    raise LeaseLost("lost partition before sending request")

            async with Fetcher(replace(options, rate=5, retries=1)) as fetcher:
                assert not (await fetcher.fetch(ROOT + "/p/same", authorize=authorize)).error
                cross = await fetcher.fetch(ROOT + "/p/cross", authorize=authorize)
                assert cross.error == "cross_host_redirect" and cross.status == 302
                assert not any(host == "site-002.sim" for host, path in hits)
                checked.clear()
                next_request = asyncio.create_task(
                    fetcher.fetch(ROOT + "/p/1", authorize=authorize)
                )
                await checked.wait()
                assert own.release(PART, "wire", "wire-session", token)
                with pytest.raises(LeaseLost):
                    await next_request
                assert hits[HOST, "/p/1"] == 0
                token = own.acquire(PART, "wire", "wire-session")
                with pytest.raises(LeaseLost):
                    await fetcher.fetch(ROOT + "/p/retry", authorize=authorize)
                assert hits[HOST, "/p/retry"] == 1 and fetcher.metrics["retry_requests"] == 0

        with live_site(replace(PROFILE, sites=2), Routes) as options:
            asyncio.run(requests(options))
