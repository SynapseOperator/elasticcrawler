"""Controller recovery and terminal validation with both shared services."""

import asyncio
import json
import os
import threading
import uuid

import pytest
from redis import Redis

from elasticcrawler.distributed.__main__ import main
from elasticcrawler.distributed.contracts import Page
from elasticcrawler.distributed.controller import cancel_run, digest, initialize, wait_run
from elasticcrawler.distributed.storage import Storage
from elasticcrawler.distributed.streams import Streams
from elasticcrawler.distributed.workers import fetch_worker, parse_worker
from elasticcrawler.fetch import FetchOptions, FetchResult
from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import create_server

HOST = "site-001.sim"
SEED = f"http://{HOST}/p/0"
CONFIG = {
    "hosts": [HOST],
    "seeds": [SEED],
    "max_depth": 20,
    "max_pages": 100,
    "per_host_pages": 100,
    "max_url_length": 1000,
}


@pytest.fixture
def services():
    with Storage() as db, Redis.from_url(os.environ["EC_REDIS_URL"]) as client:
        db.migrate()
        yield db, Streams(client, "controller-" + uuid.uuid4().hex)


def test_resume_interrupted_creation_and_cancellation(services):
    db, s = services
    run = db.create_run(s.run_id, [SEED], CONFIG, digest(CONFIG), "revision")
    assert run["status"] == "initializing"
    s.init(
        digest(CONFIG),
        allowed_hosts=[HOST],
        max_depth=20,
        max_pages=100,
        per_host_pages=100,
        max_url_length=1000,
    )
    s.admit([SEED])  # Stopped after seed publication but before the seal or SQL activation.
    initialize(db, s, s.run_id, CONFIG, "revision")
    initialize(db, s, s.run_id, CONFIG, "revision")
    assert s.snapshot()["sealed"] and s.client.xlen(s.frontier(0)) == 1
    assert db.get_run(s.run_id)["status"] == "running"
    s.abort("cancelled")  # Lost reply before SQL recorded this transition.
    initialize(db, s, s.run_id, CONFIG, "revision")
    assert db.get_run(s.run_id)["status"] == "cancelled"
    with pytest.raises(ValueError, match="another configuration"):
        initialize(db, s, s.run_id, CONFIG, "other-revision")


def test_cancel_before_redis_initialization(services):
    db, s = services
    run = db.create_run(s.run_id, [SEED], CONFIG, digest(CONFIG), "revision")
    assert cancel_run(db, s, run) == "cancelled"
    assert db.get_run(s.run_id)["status"] == s.status() == "cancelled"
    assert s.snapshot()["admitted"] == 0


def test_terminal_sql_must_be_checked_after_last_task(services, tmp_path, monkeypatch):
    db, s = services
    initialize(db, s, s.run_id, CONFIG, "revision")
    advance = s.advance

    def last_task_between_poll_and_transition(pending, *, allow_close):
        # Real state transitions interleaved at the exact point of a controller poll.
        ((mid, task),) = s.read_frontier("f")
        page = Page.from_fetch(
            task, FetchResult(SEED, SEED, 200, "text/html", b"<p>x", 1, 0.2), "f"
        )
        s.publish(mid, page)
        ((mid, page),) = s.read_pages("p")
        s.finish(mid, page, True)  # Deliberately simulate a missing SQL result/outbox.
        return advance(pending, allow_close=allow_close)

    monkeypatch.setattr(s, "advance", last_task_between_poll_and_transition)
    with pytest.raises(RuntimeError, match="disagree"):
        wait_run(db, s, s.run_id, tmp_path, 0.001)
    assert s.status() == db.get_run(s.run_id)["status"] == "error"


def test_live_controller_export_and_metrics(services, tmp_path):
    db, s = services
    initialize(db, s, s.run_id, CONFIG, "revision")
    config = Config(seed=1, sites=1, pages=3, min_links=1, max_links=1, internal_ratio=1)
    with create_server(config, ("127.0.0.1", 0)) as http:
        thread = threading.Thread(target=http.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            options = FetchOptions(frozenset([HOST]), "127.0.0.1", http.server_port)

            async def crawl():
                async with asyncio.timeout(15), asyncio.TaskGroup() as group:
                    group.create_task(fetch_worker(s, digest(CONFIG), options))
                    group.create_task(parse_worker(s, db, digest(CONFIG), workers=1))
                    group.create_task(asyncio.to_thread(wait_run, db, s, s.run_id, tmp_path, 0.01))

            asyncio.run(crawl())
        finally:
            http.shutdown()
            thread.join()
    assert cancel_run(db, s, db.get_run(s.run_id)) == "completed"  # A late cancel loses.
    assert main(["export-run", "--run-id", s.run_id, "--output", str(tmp_path)]) == 0
    metrics = json.loads((tmp_path / "metrics.json").read_text())
    state = json.loads((tmp_path / "distributed-state.json").read_text())
    assert metrics["http_metrics_complete"] and metrics["http_requests"] == 4
    assert metrics["page_requests"] == metrics["succeeded"] == metrics["edges"] == 3
    assert metrics["worker_deliveries"] == 6 and metrics["worker_replays"] == 0
    assert metrics["duplicate_fetches"] == metrics["duplicate_html_responses"] == 0
    assert state["redis"]["status"] == "completed" and state["postgres"]["outbox_pending"] == 0
    assert metrics["database_bytes"] > 0 and metrics["sampled_peaks"]["redis_used_memory"] > 0
