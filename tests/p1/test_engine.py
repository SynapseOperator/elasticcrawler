import asyncio
import json
import threading
import time
from collections import Counter, deque
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import pytest

from elasticcrawler import engine
from elasticcrawler.engine import CrawlOptions, crawl
from elasticcrawler.fetch import FetchOptions
from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import SiteHandler, create_server

SEED = "http://site-001.sim/p/0"
SMALL = Config.from_file(Path("configs/small.toml"))


@contextmanager
def site(config=SMALL, *, handler=SiteHandler, **network):
    with create_server(config, ("127.0.0.1", 0)) as server:
        server.RequestHandlerClass = handler
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield FetchOptions(
                allowed_hosts=frozenset(f"site-{i:03}.sim" for i in range(1, config.sites + 1)),
                endpoint_ip="127.0.0.1",
                endpoint_port=server.server_port,
                rate=1000,
                concurrency=6,
                per_host=3,
                **network,
            )
        finally:
            server.shutdown()
            thread.join()


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def metrics(path):
    return json.loads((path / "metrics.json").read_text())


def run(seeds, network, options, path):
    return asyncio.run(asyncio.wait_for(crawl(seeds, network, options, path), timeout=30))


def test_frontier_zero_pending_during_slow_parse_and_high_fanout(tmp_path, monkeypatch):
    original = engine.parse_page

    def slow_parse(page):
        time.sleep(0.015)
        return original(page)

    monkeypatch.setattr(engine, "parse_page", slow_parse)
    config = replace(SMALL, min_links=20, max_links=22)
    with site(config) as network:
        seeds = [SEED, SEED + "#again", "http://site-002.sim/p/12"]
        result = run(seeds, network, CrawlOptions(parse_buffer=1, parser_workers=1), tmp_path)
    assert result["status"] == "completed"
    counts = metrics(tmp_path)
    assert counts["admitted"] == counts["succeeded"] == 48
    assert counts["failed"] == counts["duplicate_fetches"] == 0
    assert counts["duplicate_discoveries"] > 800
    assert counts["peak_parse_queue"] == counts["peak_parsing"] == 1
    assert 1 < counts["peak_waiting_bodies"] <= network.concurrency + 1
    pages = rows(tmp_path / "pages.jsonl")
    edges = rows(tmp_path / "edges.jsonl")
    expected = {p["canonical_url"]: p["depth"] for p in pages}
    assert len(expected) == 48
    assert len({(e["source_url"], e["destination_url"]) for e in edges}) == counts["edges"]
    assert min(Counter(e["source_url"] for e in edges).values()) >= 20
    distances = dict.fromkeys([seeds[0], seeds[2]], 0)
    queue = deque(distances)
    while queue:
        source = queue.popleft()
        for e in edges:
            if e["source_url"] == source and e["destination_url"] not in distances:
                distances[e["destination_url"]] = distances[source] + 1
                queue.append(e["destination_url"])
    assert distances == expected


@pytest.mark.parametrize(
    ("limit", "value", "expected"),
    [("max_depth", 0, 1), ("max_pages", 3, 3), ("per_host_pages", 1, None)],
)
def test_admission_limits_keep_edges(tmp_path, limit, value, expected):
    with site() as network:
        result = run([SEED], network, CrawlOptions(**{limit: value}), tmp_path)
    assert result["status"] == "limited"
    assert result["reason_counts"][limit] >= 1
    pages = rows(tmp_path / "pages.jsonl")
    edges = rows(tmp_path / "edges.jsonl")
    urls = {p["canonical_url"] for p in pages}
    assert any(edge["destination_url"] not in urls for edge in edges)
    if expected is not None:
        assert len(urls) == expected
    else:
        assert 1 <= len(urls) <= 4
        assert len({url.split("/")[2] for url in urls}) == len(urls)


def test_faults_trap_and_retry_wait(tmp_path):
    config = replace(SMALL, faults=True, timeout_ms=650)
    prefix = "http://site-001.sim/fault/"
    with site(config, fault_mode=True, timeout=0.25, retries=1, backoff=0.01) as network:
        result = run(
            [prefix + name for name in ("error", "timeout", "redirect", "loop-a", "calendar/0")],
            network,
            CrawlOptions(max_depth=2, parse_buffer=1),
            tmp_path,
        )
    assert result["status"] == "limited" and result["reason_counts"]["max_depth"] > 0
    failed = {
        r["canonical_url"]: (r["error"], r["attempts"]) for r in rows(tmp_path / "failures.jsonl")
    }
    assert failed == {prefix + "error": ("http_5xx", 2), prefix + "timeout": ("timeout", 2)}
    pages = {p["canonical_url"]: p for p in rows(tmp_path / "pages.jsonl")}
    assert pages[prefix + "redirect"]["effective_url"] == SEED
    assert {prefix + name for name in ("loop-a", "loop-b", "calendar/2")} <= pages.keys()
    assert prefix + "calendar/3" not in pages
    counts = metrics(tmp_path)
    assert counts["admitted"] == len(pages) + len(failed)
    assert counts["retries"] == 2


def test_retry_exhaustion_after_frontier_empties(tmp_path):
    with site(replace(SMALL, faults=True), fault_mode=True, retries=1, backoff=0.01) as network:
        result = run(["http://site-001.sim/fault/error"], network, CrawlOptions(), tmp_path)
    assert result["status"] == "completed_with_failures"
    (failure,) = rows(tmp_path / "failures.jsonl")
    assert failure["error"] == "http_5xx" and failure["attempts"] == 2
    assert metrics(tmp_path)["admitted"] == 1


def test_cancel_inflight_http_keeps_terminal_evidence(tmp_path):
    started = threading.Event()

    class ObservedSite(SiteHandler):
        def do_GET(self):
            if self.path == "/p/0":
                started.set()
            super().do_GET()

    async def cancel(network):
        job = asyncio.create_task(crawl([SEED], network, CrawlOptions(), tmp_path))
        assert await asyncio.to_thread(started.wait, 5)
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job

    with site(replace(SMALL, delay_ms=300), handler=ObservedSite) as network:
        asyncio.run(cancel(network))
    assert json.loads((tmp_path / "run.json").read_text())["status"] == "cancelled"
    (failure,) = rows(tmp_path / "failures.jsonl")
    assert (failure["canonical_url"], failure["last_state"], failure["error"]) == (
        SEED,
        "fetching",
        "cancelled",
    )


def test_parser_worker_crash_leaves_error_record(tmp_path, monkeypatch):
    def broken_parser(page):
        raise RuntimeError("worker stopped")

    monkeypatch.setattr(engine, "parse_page", broken_parser)
    with site() as network, pytest.raises(ExceptionGroup):
        run([SEED], network, CrawlOptions(), tmp_path)
    assert json.loads((tmp_path / "run.json").read_text())["status"] == "error"
    (failure,) = rows(tmp_path / "failures.jsonl")
    assert failure["canonical_url"] == SEED and failure["last_state"] == "parsing"


def test_refuse_to_mix_runs(tmp_path):
    (tmp_path / "pages.jsonl").write_text("old\n")
    with site() as network, pytest.raises(ValueError, match="empty"):
        run([SEED], network, CrawlOptions(), tmp_path)
    assert (tmp_path / "pages.jsonl").read_text() == "old\n"
