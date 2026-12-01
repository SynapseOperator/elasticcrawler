"""Exercise real PostgreSQL/Redis crash windows against a live loopback HTTP fixture."""

import asyncio
import hashlib
import json
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import pytest
from psycopg import OperationalError
from psycopg.errors import CheckViolation
from redis import Redis

from elasticcrawler.distributed import workers
from elasticcrawler.distributed.contracts import Page
from elasticcrawler.distributed.storage import Storage
from elasticcrawler.distributed.streams import Streams
from elasticcrawler.fetch import Fetcher, FetchOptions
from elasticcrawler.reconcile import reconcile
from elasticcrawler.simweb.audit import export_truth
from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import SiteHandler, create_server

SMALL = Config.from_file(Path("configs/small.toml"))
SEED = "http://site-001.sim/p/0"
DIGEST = hashlib.sha256(b"delivery test").hexdigest()


@pytest.fixture(scope="module")
def db():
    with Storage(max_size=4) as storage:
        storage.migrate()
        yield storage


@contextmanager
def site(config=SMALL, handler=SiteHandler):
    with create_server(config, ("127.0.0.1", 0)) as server:
        server.RequestHandlerClass = handler
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield FetchOptions(
                frozenset(server.graph.hosts),
                "127.0.0.1",
                server.server_port,
                concurrency=4,
                per_host=3,
                rate=1000,
            )
        finally:
            server.shutdown()
            thread.join()


def new_run(db, options, seeds, **limits):
    run_id = "test-" + uuid.uuid4().hex
    db.create_run(run_id, seeds, {}, DIGEST, "test")
    s = Streams(Redis.from_url(os.environ["EC_REDIS_URL"]), run_id)
    s.init(DIGEST, allowed_hosts=options.allowed_hosts, **limits)
    s.admit(seeds)
    s.seal()
    db.set_status(run_id, "running")
    return s


async def finish_run(
    s,
    db,
    options,
    *,
    old=None,
    old_fetcher=None,
    high=32,
    low=8,
    prefetch=4,
    before_parse=None,
    fetchers=1,
):
    async def monitor():
        while s.status() == "running":
            s.advance(db.pending_count(s.run_id))
            await asyncio.sleep(0.02)

    async with asyncio.timeout(90), asyncio.TaskGroup() as group:
        for _ in range(fetchers):
            group.create_task(
                workers.fetch_worker(
                    s, DIGEST, options, high_water=high, low_water=low, old_consumer=old_fetcher
                )
            )
        if before_parse:
            await before_parse()
        group.create_task(
            workers.parse_worker(s, db, DIGEST, workers=2, prefetch=prefetch, old_consumer=old)
        )
        group.create_task(monitor())
    state = s.snapshot()
    assert state["outstanding"] == state["pages_pending"] == state["frontier_pending"] == 0
    assert state["next_layer"] == state["pages_lag"] == state["frontier_lag"] == 0
    assert db.pending_count(s.run_id) == 0
    db.set_status(s.run_id, state["status"])
    return state


class Interrupted(Exception):
    pass


def stop(*args, **kwargs):
    raise Interrupted("injected interruption")


@pytest.mark.parametrize("window", list("ABCDEFGH") + ["commit_response"])
def test_replay_window(window, db, tmp_path, monkeypatch):
    async def run(options):
        s = new_run(db, options, [SEED])
        [(frontier_id, task)] = s.read_frontier("retired-fetcher", 1)
        assert s.advance(0) == "running"
        async with Fetcher(options) as fetcher:
            response = await fetcher.fetch(task.canonical_url)
        page = Page.from_fetch(task, response, "retired-fetcher")

        def uncertain_publish():
            assert s.publish(frontier_id, page)
            stop()

        if window == "H":
            with pytest.raises(Interrupted):
                uncertain_publish()
            # Client still has the HTTP result and retries the atomic transition.
            assert not s.publish(frontier_id, page)
        else:
            assert s.publish(frontier_id, page)
        assert s.snapshot()["frontier_pending"] == 0
        assert s.snapshot()["pages_lag"] == 1
        [(mid, delivered)] = s.read_pages("retired-parser", 1)
        assert delivered.body == response.body
        with ThreadPoolExecutor(1) as pool:
            with monkeypatch.context() as patch:
                if window == "A":
                    original = db.persist

                    def bad_hash(page, parsed, parser):
                        return original(page, replace(parsed, body_sha256="wrong"), parser)

                    patch.setattr(db, "persist", bad_hash)
                elif window == "B":
                    patch.setattr(s, "admit", stop)
                elif window in ("C", "D"):
                    original = s.admit

                    def admit_then_interrupt(links, source, depth):
                        original(links[:1] if window == "C" else links, source, depth)
                        stop()

                    patch.setattr(s, "admit", admit_then_interrupt)
                elif window == "E":
                    patch.setattr(s, "finish", stop)
                elif window == "F":
                    original = s.finish

                    def finish_then_interrupt(*args):
                        assert original(*args)
                        stop()

                    patch.setattr(s, "finish", finish_then_interrupt)
                elif window == "commit_response":
                    original_connection = db.pool.connection
                    connections = 0

                    @contextmanager
                    def lost_reply():
                        nonlocal connections
                        connections += 1
                        with original_connection() as connection:
                            yield connection
                        # process_page first probes the outbox, then persist commits.
                        if connections == 2:
                            raise OperationalError("injected lost COMMIT response")

                    patch.setattr(db.pool, "connection", lost_reply)
                if window in list("ABCDEF"):
                    with pytest.raises(CheckViolation if window == "A" else Interrupted):
                        await workers.process_page(s, db, mid, delivered, "retired-parser", pool)
                else:
                    assert await workers.process_page(s, db, mid, delivered, "retired-parser", pool)
            checkpoint = s.snapshot()
            counts = db.stats(s.run_id)
            if window == "A":
                assert counts["pages"] == counts["edges"] == counts["outbox"] == 0
            else:
                assert counts["pages"] == counts["outbox"] == 1
                assert counts["edges"] > 1
            if window in ("A", "B", "C", "D", "E"):
                assert checkpoint["pages_pending"] == 1
                assert not checkpoint["succeeded"]
            else:
                assert checkpoint["pages_pending"] == 0 and checkpoint["succeeded"] == 1
                with monkeypatch.context() as patch:
                    patch.setattr(workers, "parse_page", stop)
                    # Duplicate delivery notification arriving after completion.
                    assert not await workers.process_page(s, db, mid, delivered, "replay", pool)
            if window in ("A", "B"):
                assert checkpoint["admitted"] == 1
            elif window == "C":
                assert checkpoint["admitted"] == 2
            else:
                assert checkpoint["admitted"] == 1 + counts["edges"]
            assert counts["outbox_pending"] == int(window in ("B", "C", "D"))
            assert checkpoint["outstanding"] == checkpoint["admitted"] - checkpoint["succeeded"]
        final = await finish_run(s, db, options, old="retired-parser")
        db.export(s.run_id, tmp_path / "export")
        truth = tmp_path / "truth.jsonl"
        export_truth(SMALL, truth)
        score = reconcile(tmp_path / "export", truth)
        assert final["status"] == "completed" and final["admitted"] == final["succeeded"] == 48
        assert score["ok"] and score["observed_edges"] == 255 and score["duplicate_successes"] == 0
        print(
            "P2_REPLAY "
            + json.dumps(
                {
                    "window": window,
                    "run_id": s.run_id,
                    "mid_sql_pages": counts["pages"],
                    "mid_sql_edges": counts["edges"],
                    "mid_outbox_pending": counts["outbox_pending"],
                    "mid_pages_pel": checkpoint["pages_pending"],
                    "mid_admitted": checkpoint["admitted"],
                    "mid_outstanding": checkpoint["outstanding"],
                    "pages": final["succeeded"],
                    "edges": score["observed_edges"],
                    "final_outstanding": final["outstanding"],
                    "reconciled": score["ok"],
                }
            )
        )

    with site() as options:
        asyncio.run(run(options))


@pytest.mark.parametrize("cap", [2, 10])
def test_bfs_short_path_and_depth_cap(db, tmp_path, cap):
    # Two seeds; /short is slow. A fast chain could claim /goal at depth 3
    # under eager unlayered discovery, whereas /short reaches it at depth 2.
    times = {}
    fast_arrived = threading.Event()

    class Paths(SiteHandler):
        def do_GET(self):
            if self.path == "/robots.txt":
                return super().do_GET()
            graph = {
                "/s1": ["/fast"],
                "/s2": ["/short"],
                "/fast": ["/second"],
                "/short": ["/goal"],
                "/second": ["/goal"],
                "/goal": ["/beyond"],
                "/beyond": [],
            }
            times[self.path] = time.monotonic()
            if self.path == "/fast":
                fast_arrived.set()
            elif self.path == "/short":
                assert fast_arrived.wait(timeout=5)
                time.sleep(0.25)
                times["short_ready"] = time.monotonic()
            body = "".join(f'<a href="{d}">go</a>' for d in graph[self.path])
            self.reply(200, ("<html>" + body + "</html>").encode(), "text/html")

    with site(handler=Paths) as options:
        host = "http://site-001.sim"
        s = new_run(db, options, [host + "/s1", host + "/s2"], max_depth=cap)
        state = asyncio.run(finish_run(s, db, replace(options, concurrency=1), fetchers=2))
        assert state["status"] == ("limited" if cap == 2 else "completed")
        assert times["/fast"] < times["short_ready"] < times["/second"]
        db.export(s.run_id, tmp_path)
        pages = {
            p["canonical_url"]: p["depth"]
            for p in map(json.loads, (tmp_path / "pages.jsonl").read_text().splitlines())
        }
        assert pages[host + "/goal"] == pages[host + "/second"] == 2
        assert pages.get(host + "/beyond") == (None if cap == 2 else 3)


def test_backpressure_with_paused_consumer(db, monkeypatch):
    config = replace(SMALL, min_links=20, max_links=22)
    parser = workers.parse_page

    def slow(page):
        time.sleep(0.008)
        return parser(page)

    monkeypatch.setattr(workers, "parse_page", slow)

    async def trial(options):
        s = new_run(db, options, [SEED])

        async def wait_for_high_water():
            while s.backlog() < 1:
                await asyncio.sleep(0.01)
            await asyncio.sleep(0.12)
            assert s.backlog() == 1
            assert s.advance(db.pending_count(s.run_id)) == "running"

        final = await finish_run(
            s, db, options, high=1, low=0, prefetch=1, before_parse=wait_for_high_water
        )
        samples = [json.loads(v) for v in s.client.hvals(s.prefix + ":workers")]
        f = next(x for x in samples if x["role"] == "fetcher")
        p = next(x for x in samples if x["role"] == "parser")
        assert f["backpressure_pauses"] > 0 and f["peak_batch"] <= options.concurrency
        assert p["peak_batch"] == 1 and final["succeeded"] == 48

    with site(config=config) as options:
        asyncio.run(trial(options))


def test_failed_http_handoff_and_wire_metrics(db, tmp_path, monkeypatch):
    async def run(options):
        seed = "http://site-001.sim/fault/error"
        s = new_run(db, options, [seed])
        with monkeypatch.context() as patch:
            # Crash after the wire sample but before any Pages message exists.
            patch.setattr(s, "publish", stop)
            with pytest.raises(Interrupted):
                await workers.fetch_worker(s, DIGEST, options)
        [first] = [json.loads(raw) for raw in s.client.hvals(s.prefix + ":workers")]
        assert first["status"] == "error" and first["initial_page_gets"] == 1
        assert s.snapshot()["frontier_pending"] == 1
        state = await finish_run(s, db, options, old_fetcher=first["consumer"])
        assert state["status"] == "completed_with_failures" and state["failed"] == 1
        stats = [json.loads(raw) for raw in s.client.hvals(s.prefix + ":workers")]
        fetchers = [x for x in stats if x["role"] == "fetcher"]
        assert len(fetchers) == 2 and sum(x["replays"] for x in fetchers) == 1
        assert sum(x["http_requests"] for x in fetchers) == 4
        assert sum(x["retry_requests"] for x in fetchers) == 2
        assert sum(x["initial_page_gets"] for x in fetchers) == 2
        assert s.client.smembers(s.prefix + ":http:requested") == {seed.encode()}
        assert s.client.scard(s.prefix + ":http:effective") == 0
        db.export(s.run_id, tmp_path)
        [failure] = (tmp_path / "failures.jsonl").read_text().splitlines()
        assert (json.loads(failure)["error"], json.loads(failure)["attempts"]) == ("http_5xx", 2)
        assert (tmp_path / "pages.jsonl").stat().st_size == 0

    with site(config=replace(SMALL, faults=True)) as options:
        asyncio.run(run(replace(options, fault_mode=True, retries=1)))
