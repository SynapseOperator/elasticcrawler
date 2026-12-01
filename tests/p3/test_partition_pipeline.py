"""HTTP, Stream and database behavior at a cross-partition layer barrier."""

import asyncio
import json
import os
import threading
import time
import uuid
from pathlib import Path

import pytest
from redis import Redis

from elasticcrawler.distributed.controller import cancel_run, digest, initialize, wait_run
from elasticcrawler.distributed.ownership import Ownership
from elasticcrawler.distributed.partition_worker import partition_worker
from elasticcrawler.distributed.ring import assign, host_partition
from elasticcrawler.distributed.storage import Storage
from elasticcrawler.distributed.streams import Streams
from elasticcrawler.distributed.workers import parse_worker
from elasticcrawler.fetch import FetchOptions
from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import SiteHandler, create_server


@pytest.mark.parametrize("cancel", [False, True], ids=["bounded-layers", "cancel-buffered"])
def test_partitioned_pipeline_backpressure_and_shortest_depth(tmp_path, cancel):
    hosts = [f"site-{i:03}.sim" for i in range(1, 17)]
    owners = assign(["A", "B"])
    a, b = (next(h for h in hosts if owners[host_partition(h)] == owner) for owner in ("A", "B"))
    first, second = "http://" + a, "http://" + b
    graph = {
        "/start": [first + "/fast"],
        "/begin": [second + "/slow"],
        "/fast": [first + "/long"],
        "/slow": [second + "/goal"],
        "/long": [second + "/goal", second + "/overflow"],
        "/goal": [],
    }
    fast = threading.Event()
    observed = {}

    class Paths(SiteHandler):
        def do_GET(self):
            if self.path == "/robots.txt":
                self.reply(200, b"User-agent: *\nAllow: /\n")
                return
            if self.path == "/fast":
                fast.set()
            if self.path == "/slow":
                fast.wait(timeout=3)
                time.sleep(0.1)
            observed[self.path] = time.monotonic()
            links = "".join(f'<a href="{url}">Next</a>' for url in graph[self.path])
            self.reply(200, f"<html>{links}</html>".encode(), "text/html")

    config = dict(
        seeds=[first + "/start", second + "/begin"],
        hosts=[a, b],
        max_depth=2,
        max_pages=100,
        per_host_pages=100,
        max_url_length=1024,
        partition_count=64,
        virtual_nodes=128,
        member_ttl_ms=10000,
        lease_ttl_ms=15000,
        drain_ms=10000,
    )
    run_id = "path-" + uuid.uuid4().hex
    with (
        Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as client,
        Storage() as db,
        create_server(Config.from_file(Path("configs/small.toml")), ("127.0.0.1", 0)) as server,
    ):
        server.RequestHandlerClass = Paths
        http = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        http.start()
        try:
            streams = Streams(client, run_id)
            db.migrate()
            initialize(db, streams, run_id, config, "test")
            options = FetchOptions(
                frozenset([a, b]),
                "127.0.0.1",
                server.server_port,
                concurrency=1,
                per_host=1,
                rate=100,
            )

            async def trial():
                stop = asyncio.Event()
                try:
                    async with asyncio.timeout(20), asyncio.TaskGroup() as tasks:
                        for name in ("A", "B"):
                            tasks.create_task(
                                partition_worker(
                                    streams,
                                    digest(config),
                                    options,
                                    node_id=name,
                                    high_water=1,
                                    low_water=0,
                                    heartbeat_ms=150,
                                    renew_ms=150,
                                    stop=stop,
                                )
                            )
                        while Ownership(streams).snapshot(False)["active_members"] != 2:
                            await asyncio.sleep(0.01)
                        monitor = tasks.create_task(
                            asyncio.to_thread(
                                wait_run,
                                db,
                                streams,
                                run_id,
                                tmp_path,
                                0.02,
                            )
                        )
                        # The parser is deliberately held back. Old stream history
                        # alone must never make a blocked layer look complete.
                        while streams.backlog() < 1:
                            await asyncio.sleep(0.01)
                        await asyncio.sleep(0.15)
                        before = streams.snapshot()
                        assert before["depth"] == 0 and before["status"] == "running"
                        if cancel:
                            assert cancel_run(db, streams, db.get_run(run_id)) == "cancelled"
                        else:
                            tasks.create_task(
                                parse_worker(streams, db, digest(config), workers=1, prefetch=1)
                            )
                    assert monitor.result() == ("cancelled" if cancel else "limited")
                finally:
                    if streams.status() == "running":
                        streams.abort("error")

            asyncio.run(trial())
            final = streams.snapshot()
            samples = [json.loads(v) for v in client.hvals(streams.prefix + ":workers")]
            fetchers = [s for s in samples if s["role"] == "fetcher"]
            assert all(s["peak_batch"] <= 1 and s["status"] == "stopped" for s in fetchers)
            assert sum(s["backpressure_pauses"] for s in fetchers) > 0
            if cancel:
                assert (
                    final["outstanding"] == 2 and final["pages_lag"] > 0 and not final["succeeded"]
                )
                assert db.get_run(run_id)["status"] == "cancelled"
            else:
                assert final["limited"] == 1
                assert (
                    final["frontier_pending"] == final["pages_pending"] == final["outstanding"] == 0
                )
                assert db.pending_count(run_id) == 0
                assert observed["/fast"] < observed["/slow"] < observed["/long"]
                assert "/overflow" not in observed
                assert all(s["completed"] > 0 for s in fetchers)
                assert next(s for s in samples if s["role"] == "parser")["peak_batch"] == 1
                db.export(run_id, tmp_path)
                pages = {
                    p["canonical_url"]: p["depth"]
                    for p in map(json.loads, (tmp_path / "pages.jsonl").read_text().splitlines())
                }
                assert pages == {
                    first + "/start": 0,
                    second + "/begin": 0,
                    first + "/fast": 1,
                    second + "/slow": 1,
                    first + "/long": 2,
                    second + "/goal": 2,
                }
        finally:
            server.shutdown()
            http.join()
