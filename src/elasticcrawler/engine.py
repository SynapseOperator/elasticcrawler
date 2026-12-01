"""Single-node scheduling, admission and streaming run records."""

import asyncio
import json
import multiprocessing
import time
import uuid
from collections import Counter
from concurrent.futures import Executor, ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import TextIO
from urllib.parse import urlsplit

import psutil

from .fetch import Fetcher, FetchOptions, FetchResult
from .parser import ParseInput, parse_page
from .urls import in_scope, normalize_url


@dataclass(frozen=True)
class CrawlOptions:
    parser_mode: str = "thread"
    parser_workers: int = 4
    parse_buffer: int = 8
    max_depth: int = 200_000
    max_pages: int = 200_000
    per_host_pages: int = 200_000

    def __post_init__(self) -> None:
        if self.parser_mode not in {"thread", "process"}:
            raise ValueError("parser_mode must be thread or process")
        if min(self.parser_workers, self.parse_buffer, self.max_pages, self.per_host_pages) < 1:
            raise ValueError("workers, buffer and page quotas must be positive")
        if self.max_depth < 0:
            raise ValueError("max_depth must be nonnegative")


def write_row(stream: TextIO, **fields: object) -> None:
    stream.write(json.dumps(fields, separators=(",", ":")) + "\n")


class LocalRun:
    """Only the event loop mutates the frontier, task states and result files."""

    def __init__(
        self,
        options: CrawlOptions,
        network: FetchOptions,
        pages: TextIO,
        edges: TextIO,
        failures: TextIO,
    ) -> None:
        self.options = options
        self.network = network
        self.pages, self.edges, self.failures = pages, edges, failures
        self.states: dict[str, str] = {}
        self.host_counts: Counter[str] = Counter()
        self.reasons: Counter[str] = Counter()
        self.next_layer: list[str] = []
        self.frontier: asyncio.Queue[tuple[str, int]] = asyncio.Queue()
        self.buffer: asyncio.Queue[tuple[FetchResult, int]] = asyncio.Queue(options.parse_buffer)
        self.queued_bytes = self.fetching = self.parsing = 0
        self.waiting_bodies = self.waiting_bytes = 0
        self.process = psutil.Process()
        self.metrics = {
            "succeeded": 0,
            "failed": 0,
            "duplicate_discoveries": 0,
            "peak_fetching": 0,
            "peak_parsing": 0,
            "peak_parse_queue": 0,
            "peak_parse_queue_bytes": 0,
            "peak_waiting_bodies": 0,
            "peak_waiting_body_bytes": 0,
            "peak_frontier": 0,
            "edges": 0,
            "invalid_links": 0,
            "fetch_seconds_sum": 0.0,
            "parse_seconds_sum": 0.0,
            "peak_parent_rss_bytes": self.process.memory_info().rss,
        }

    def admit(self, url: str, depth: int) -> None:
        if url in self.states:
            self.metrics["duplicate_discoveries"] += 1
            return
        host = urlsplit(url).hostname
        if host not in self.network.allowed_hosts:
            self.reasons["out_of_scope"] += 1
        elif len(url) > self.network.max_url_length:
            self.reasons["max_url_length"] += 1
        elif depth > self.options.max_depth:
            self.reasons["max_depth"] += 1
        elif len(self.states) >= self.options.max_pages:
            self.reasons["max_pages"] += 1
        elif self.host_counts[host] >= self.options.per_host_pages:
            self.reasons["per_host_pages"] += 1
        else:
            self.states[url] = "admitted"
            self.host_counts[host] += 1
            self.next_layer.append(url)
            self.metrics["peak_frontier"] = max(
                self.metrics["peak_frontier"], self.frontier.qsize() + len(self.next_layer)
            )

    def fail(self, url: str, reason: str, **details: object) -> None:
        write_row(
            self.failures, canonical_url=url, error=reason, last_state=self.states[url], **details
        )
        self.states[url] = "failed"
        self.metrics["failed"] += 1

    def sample_memory(self) -> None:
        self.metrics["peak_parent_rss_bytes"] = max(
            self.metrics["peak_parent_rss_bytes"], self.process.memory_info().rss
        )

    async def fetch_worker(self, fetcher: Fetcher) -> None:
        while True:
            url, depth = await self.frontier.get()
            self.states[url] = "fetching"
            self.fetching += 1
            self.metrics["peak_fetching"] = max(self.metrics["peak_fetching"], self.fetching)
            item = await fetcher.fetch(url)
            self.fetching -= 1
            self.metrics["fetch_seconds_sum"] += item.fetch_seconds
            if item.error:
                self.fail(
                    url,
                    item.error,
                    effective_url=item.effective_url,
                    status=item.status,
                    attempts=item.attempts,
                    fetch_seconds=item.fetch_seconds,
                    depth=depth,
                )
                self.frontier.task_done()
            else:
                self.states[url] = "waiting_for_parser"
                # Count bodies held by blocked producers as well as bodies in the queue.
                self.waiting_bodies += 1
                self.waiting_bytes += len(item.body)
                self.metrics["peak_waiting_bodies"] = max(
                    self.metrics["peak_waiting_bodies"], self.waiting_bodies
                )
                self.metrics["peak_waiting_body_bytes"] = max(
                    self.metrics["peak_waiting_body_bytes"], self.waiting_bytes
                )
                await self.buffer.put((item, depth))
                self.queued_bytes += len(item.body)
                self.metrics["peak_parse_queue_bytes"] = max(
                    self.metrics["peak_parse_queue_bytes"], self.queued_bytes
                )
                self.metrics["peak_parse_queue"] = max(
                    self.metrics["peak_parse_queue"], self.buffer.qsize()
                )
            self.sample_memory()
            del item

    async def parse_worker(self, pool: Executor) -> None:
        loop = asyncio.get_running_loop()
        while True:
            item, depth = await self.buffer.get()
            self.queued_bytes -= len(item.body)
            self.waiting_bodies -= 1
            self.waiting_bytes -= len(item.body)
            url = item.requested_url
            self.states[url] = "parsing"
            self.parsing += 1
            self.metrics["peak_parsing"] = max(self.metrics["peak_parsing"], self.parsing)
            page = ParseInput(url, item.effective_url, item.status, item.content_type, item.body)
            parsed = await loop.run_in_executor(pool, parse_page, page)
            self.parsing -= 1
            self.metrics["parse_seconds_sum"] += parsed.parse_seconds
            if parsed.error:
                self.fail(
                    url,
                    "parse_error",
                    detail=parsed.error,
                    effective_url=item.effective_url,
                    status=item.status,
                    attempts=item.attempts,
                    depth=depth,
                )
            else:
                for target in parsed.links:
                    write_row(self.edges, source_url=url, destination_url=target)
                    self.admit(target, depth + 1)
                write_row(
                    self.pages,
                    canonical_url=url,
                    requested_url=url,
                    effective_url=item.effective_url,
                    status=item.status,
                    content_type=item.content_type,
                    body_bytes=parsed.body_bytes,
                    body_sha256=parsed.body_sha256,
                    parse_status=parsed.parse_status,
                    attempts=item.attempts,
                    fetch_seconds=item.fetch_seconds,
                    parse_seconds=parsed.parse_seconds,
                    depth=depth,
                    worker_pid=parsed.worker_pid,
                    worker_tid=parsed.worker_tid,
                )
                self.metrics["edges"] += len(parsed.links)
                self.metrics["invalid_links"] += parsed.invalid_links
                self.metrics["succeeded"] += 1
                self.states[url] = "succeeded"
            self.sample_memory()
            # This fetch task remains outstanding until every derived URL is admitted.
            self.buffer.task_done()
            self.frontier.task_done()
            del item, page, parsed

    async def drain(self, fetcher: Fetcher, pool: Executor) -> None:
        async with asyncio.TaskGroup() as group:
            workers = [
                group.create_task(self.fetch_worker(fetcher))
                for _ in range(self.network.concurrency)
            ]
            workers.extend(
                group.create_task(self.parse_worker(pool))
                for _ in range(self.options.parser_workers)
            )
            depth = 0
            while self.next_layer:
                # Finish a whole depth before fetching the next. First discovery then
                # gives minimum depth even when multiple hosts answer out of order.
                for url in self.next_layer:
                    self.frontier.put_nowait((url, depth))
                self.next_layer.clear()
                await self.frontier.join()
                depth += 1
            for worker in workers:
                worker.cancel()


async def crawl(
    seeds: list[str], fetch_options: FetchOptions, options: CrawlOptions, output: Path
) -> dict:
    """Run once in a fresh output directory. Interrupted runs retain their evidence."""
    seeds = [normalize_url(seed) for seed in seeds]
    if not seeds or any(not in_scope(seed, fetch_options.allowed_hosts) for seed in seeds):
        raise ValueError("provide one or more seeds in the allowed host scope")
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise ValueError(f"output directory must be empty: {output}")
    started = time.perf_counter()
    manifest = {
        "run_id": uuid.uuid4().hex,
        "status": "running",
        "seeds": seeds,
        "options": asdict(options),
        "fetch_options": {
            **asdict(fetch_options),
            "allowed_hosts": sorted(fetch_options.allowed_hosts),
        },
    }
    run_path = output / "run.json"
    with run_path.open("x", encoding="utf-8") as stream:
        json.dump(manifest, stream, indent=2)
    with ExitStack() as files:
        pages, edges, failures = (
            files.enter_context(
                (output / f"{kind}.jsonl").open("x", encoding="utf-8", newline="\n")
            )
            for kind in ("pages", "edges", "failures")
        )
        run = LocalRun(options, fetch_options, pages, edges, failures)
        fetcher = Fetcher(fetch_options)
        try:
            for seed in seeds:
                run.admit(seed, 0)
            pool = (
                ThreadPoolExecutor(options.parser_workers)
                if options.parser_mode == "thread"
                else ProcessPoolExecutor(
                    options.parser_workers, mp_context=multiprocessing.get_context("spawn")
                )
            )
            with pool:
                async with fetcher:
                    await run.drain(fetcher, pool)
            if run.reasons.keys() - {"out_of_scope"}:
                manifest["status"] = "limited"
            elif run.metrics["failed"]:
                manifest["status"] = "completed_with_failures"
            else:
                manifest["status"] = "completed"
        except asyncio.CancelledError:
            manifest["status"] = "cancelled"
            raise
        except Exception as exc:
            manifest["status"] = "error"
            manifest["error"] = repr(exc)
            raise
        finally:
            for url, state in run.states.items():
                if state not in {"succeeded", "failed"}:
                    run.fail(url, manifest["status"])
            elapsed = time.perf_counter() - started
            metrics = {
                **fetcher.metrics,
                **run.metrics,
                "admitted": len(run.states),
                "elapsed_seconds": elapsed,
                "pages_per_second": run.metrics["succeeded"] / elapsed,
            }
            manifest["reason_counts"] = dict(run.reasons)
            (output / "metrics.json").write_text(
                json.dumps(metrics, indent=2) + "\n", encoding="utf-8"
            )
            run_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest
