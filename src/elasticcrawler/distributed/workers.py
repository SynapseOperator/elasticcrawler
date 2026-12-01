"""Independent consumers for the frontier and fetched-body Streams."""

import asyncio
import json
import multiprocessing
import socket
import uuid
from concurrent.futures import Executor, ProcessPoolExecutor, ThreadPoolExecutor
from dataclasses import dataclass
from time import time

import psutil
from psycopg import DataError, IntegrityError
from redis.exceptions import ResponseError

from elasticcrawler.fetch import Fetcher, FetchOptions
from elasticcrawler.parser import ParseInput, parse_page

from .contracts import Page
from .storage import Storage
from .streams import Streams


@dataclass
class Worker:
    streams: Streams
    role: str

    def __post_init__(self) -> None:
        self.consumer = f"{self.role}-{socket.gethostname()}-{uuid.uuid4().hex[:12]}"
        self.metrics = {
            "role": self.role,
            "consumer": self.consumer,
            "deliveries": 0,
            "replays": 0,
            "completed": 0,
            "peak_batch": 0,
            "peak_batch_body_bytes": 0,
            "peak_parent_rss_bytes": 0,
            "started_at": time(),
        }
        self.process = psutil.Process()

    def record(
        self,
        status: str,
        *,
        effective: tuple[str, ...] = (),
        requested: tuple[str, ...] = (),
        **metrics,
    ) -> None:
        self.metrics.update(metrics, status=status, sampled_at=time())
        self.metrics["peak_parent_rss_bytes"] = max(
            self.metrics["peak_parent_rss_bytes"], self.process.memory_info().rss
        )
        # Publishing one absolute sample and its successful response URLs is replay-safe.
        with self.streams.client.pipeline(transaction=True) as pipe:
            if effective:
                pipe.sadd(f"{self.streams.prefix}:http:effective", *effective)
            if requested:
                pipe.sadd(f"{self.streams.prefix}:http:requested", *requested)
            pipe.hset(f"{self.streams.prefix}:workers", self.consumer, json.dumps(self.metrics))
            pipe.execute()

    def failed(self, exc: BaseException) -> None:
        # A corrupt contract or invalid state transition cannot be repaired by redelivery.
        # A transport interruption leaves the run open for an operator to resume its PEL.
        if isinstance(exc, (ValueError, ResponseError, DataError, IntegrityError)):
            self.streams.abort("error")
        self.record("error", error=type(exc).__name__)

    async def read(self, count: int, old_consumer: str | None):
        if old_consumer is not None:
            batch = await asyncio.to_thread(
                self.streams.claim, self.role, old_consumer, self.consumer, count
            )
            self.metrics["replays"] += len(batch)
            if not batch:
                old_consumer = None
        if old_consumer is None:
            read = self.streams.read_frontier if self.role == "fetcher" else self.streams.read_pages
            batch = await asyncio.to_thread(read, self.consumer, count, 100)
        self.metrics["deliveries"] += len(batch)
        self.metrics["peak_batch"] = max(self.metrics["peak_batch"], len(batch))
        return batch, old_consumer


async def fetch_worker(
    streams: Streams,
    digest: str,
    fetch_options: FetchOptions,
    *,
    high_water: int = 256,
    low_water: int = 128,
    old_consumer: str | None = None,
) -> None:
    """Bounded batches. Only an explicitly retired consumer's PEL can be claimed."""
    if not 0 <= low_water < high_water:
        raise ValueError("expected 0 <= low_water < high_water")
    streams.check(digest)
    node = Worker(streams, "fetcher")
    initial_gets: list[str] = []
    fetcher = Fetcher(fetch_options, page_get_observer=initial_gets.append)
    node.record("running", backpressure_pauses=0, initial_page_gets=0, **fetcher.metrics)
    print(f"fetcher {node.consumer} run={streams.run_id}", flush=True)
    try:
        async with fetcher:
            while streams.status() == "running":
                if streams.backlog() >= high_water:
                    node.metrics["backpressure_pauses"] += 1
                    node.record("running")
                    while streams.backlog() > low_water and streams.status() == "running":
                        await asyncio.sleep(0.05)
                    continue
                batch, old_consumer = await node.read(fetch_options.concurrency, old_consumer)
                if not batch:
                    continue
                results = await asyncio.gather(
                    *(fetcher.fetch(task.canonical_url) for _, task in batch)
                )
                node.metrics["peak_batch_body_bytes"] = max(
                    node.metrics["peak_batch_body_bytes"], sum(len(item.body) for item in results)
                )
                # Checkpoint wire observations independently of the publication transaction.
                node.record(
                    "running",
                    effective=tuple(result.effective_url for result in results if not result.error),
                    requested=tuple(initial_gets),
                    initial_page_gets=node.metrics["initial_page_gets"] + len(initial_gets),
                    **fetcher.metrics,
                )
                initial_gets.clear()
                for (mid, task), result in zip(batch, results, strict=True):
                    page = Page.from_fetch(task, result, node.consumer)
                    node.metrics["completed"] += streams.publish(mid, page)
                del results, batch, page, result
                node.record("running")
        node.record("stopped")
    except BaseException as exc:
        node.failed(exc)
        raise


async def process_page(
    streams: Streams, storage: Storage, mid: str, page: Page, consumer: str, pool: Executor
) -> bool:
    """Resume from the committed SQL decision, including after uncertain COMMIT."""
    committed = await asyncio.to_thread(storage.lookup, page.run_id, page.task_id)
    if committed is None:
        parsed = None
        if not page.error:
            data = ParseInput(
                page.requested_url, page.effective_url, page.status, page.content_type, page.body
            )
            parsed = await asyncio.get_running_loop().run_in_executor(pool, parse_page, data)
        committed = await asyncio.to_thread(storage.persist, page, parsed, consumer)
    if not committed.published:
        await asyncio.to_thread(
            streams.admit, committed.links, committed.canonical_url, committed.depth + 1
        )
        await asyncio.to_thread(storage.mark_published, page.run_id, page.task_id)
    return await asyncio.to_thread(streams.finish, mid, page, not committed.failed)


async def parse_worker(
    streams: Streams,
    storage: Storage,
    digest: str,
    *,
    mode: str = "thread",
    workers: int = 4,
    prefetch: int = 8,
    old_consumer: str | None = None,
) -> None:
    if mode not in {"thread", "process"} or min(workers, prefetch) < 1:
        raise ValueError("expected thread/process mode and positive worker/prefetch bounds")
    streams.check(digest)
    node = Worker(streams, "parser")
    node.record("running", mode=mode, workers=workers, prefetch=prefetch)
    print(f"parser {node.consumer} run={streams.run_id} mode={mode}", flush=True)
    try:
        pool = (
            ThreadPoolExecutor(workers)
            if mode == "thread"
            else ProcessPoolExecutor(workers, mp_context=multiprocessing.get_context("spawn"))
        )
        with pool:
            while streams.status() == "running":
                batch, old_consumer = await node.read(prefetch, old_consumer)
                if not batch:
                    continue
                node.metrics["peak_batch_body_bytes"] = max(
                    node.metrics["peak_batch_body_bytes"], sum(len(page.body) for _, page in batch)
                )
                outcomes = await asyncio.gather(
                    *(
                        process_page(streams, storage, mid, page, node.consumer, pool)
                        for mid, page in batch
                    ),
                    return_exceptions=True,
                )
                del batch
                for outcome in outcomes:
                    if isinstance(outcome, BaseException):
                        raise outcome
                    node.metrics["completed"] += outcome
                node.record("running")
        node.record("stopped")
    except BaseException as exc:
        node.failed(exc)
        raise
