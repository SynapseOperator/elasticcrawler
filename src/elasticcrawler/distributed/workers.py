"""Independent consumers for the frontier and fetched-body Streams."""

import asyncio
import json
import multiprocessing
import os
import signal
import socket
import sys
import uuid
from concurrent.futures import Executor, ProcessPoolExecutor, ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from time import time

import psutil
from psycopg import DataError, IntegrityError, OperationalError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

from elasticcrawler.fetch import Fetcher, FetchOptions
from elasticcrawler.parser import ParseInput, parse_page

from .contracts import Page
from .failpoint import checkpoint
from .parser_recovery import ParserRecovery
from .persist_study import PersistStudy
from .storage import Storage
from .streams import LeaseLost, Streams


@dataclass
class Worker:
    streams: Streams
    role: str

    def __post_init__(self) -> None:
        self.consumer = f"{self.role}-{socket.gethostname()}-{uuid.uuid4().hex[:12]}"
        if session_file := os.environ.get("EC_SESSION_FILE"):
            Path(session_file).write_text(self.consumer)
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
        self.metrics["rss_bytes"] = self.process.memory_info().rss
        self.metrics["peak_parent_rss_bytes"] = max(
            self.metrics["peak_parent_rss_bytes"], self.metrics["rss_bytes"]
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
    streams: Streams,
    storage: Storage,
    mid: str,
    page: Page,
    consumer: str,
    pool: Executor,
    *,
    epoch: int | None = None,
    armed: str = "",
    metrics: dict | None = None,
    study: PersistStudy | None = None,
) -> bool:
    """Resume from the committed SQL decision, including after uncertain COMMIT."""

    def io(stage, fn, *args, **kwargs):
        if study is not None:
            return study.call(stage, fn, *args, **kwargs)
        return asyncio.to_thread(fn, *args, **kwargs)

    if armed == "received":
        await checkpoint(streams, armed, consumer, page.task_id, mid)
    committed = await io("lookup", storage.lookup, page.run_id, page.task_id)
    if committed is None:
        parsed = None
        if not page.error:
            data = ParseInput(
                page.requested_url, page.effective_url, page.status, page.content_type, page.body
            )
            parsed = await asyncio.get_running_loop().run_in_executor(pool, parse_page, data)
            if metrics is not None:
                metrics["parse_calls"] += 1
                metrics["parse_seconds"] += parsed.parse_seconds
        if armed == "before_sql":
            await checkpoint(streams, armed, consumer, page.task_id, mid)
        committed = (
            await study.persist(page, parsed)
            if study is not None
            else await asyncio.to_thread(storage.persist, page, parsed, consumer)
        )
        if armed == "after_sql":
            await checkpoint(streams, armed, consumer, page.task_id, mid)
    if not committed.published:
        grant = {"delivery": (mid, consumer, epoch)} if epoch is not None else {}
        links = committed.links
        if armed == "partial_admit" and len(links) >= 2:
            await io(
                "admit",
                streams.admit,
                links[:1],
                committed.canonical_url,
                committed.depth + 1,
                **grant,
            )
            await checkpoint(streams, armed, consumer, page.task_id, mid)
            links = links[1:]
        await io(
            "admit", streams.admit, links, committed.canonical_url, committed.depth + 1, **grant
        )
        if armed == "after_admit":
            await checkpoint(streams, armed, consumer, page.task_id, mid)
        await io("mark_published", storage.mark_published, page.run_id, page.task_id)
        if armed == "after_mark":
            await checkpoint(streams, armed, consumer, page.task_id, mid)
    kwargs = {"delivery": (consumer, epoch)} if epoch is not None else {}
    result = await io("finish", streams.finish, mid, page, not committed.failed, **kwargs)
    if armed == "after_finish":
        await checkpoint(streams, armed, consumer, page.task_id, mid)
    return result


async def _session_parser(
    node: Worker,
    db: Storage,
    pool: Executor,
    name: str,
    prefetch: int,
    heartbeat_ms: int,
    member_ttl_ms: int,
    drain_ms: int,
    stop: asyncio.Event | None,
    demo_delay_ms: int,
) -> None:
    streams, session = node.streams, node.consumer
    auth = ParserRecovery(streams)
    study = PersistStudy.from_environment(db, session, prefetch)
    if study is not None:
        node.metrics["p71"] = study.metrics
    if not auth.register(name, session, member_ttl_ms):
        raise RuntimeError("Parser node name already registered or run closed")
    loop = asyncio.get_running_loop()
    signal_handler = (
        stop is None and hasattr(signal, "SIGTERM") and not sys.platform.startswith("win")
    )
    stop = stop if stop is not None else asyncio.Event()
    if signal_handler:
        loop.add_signal_handler(signal.SIGTERM, stop.set)
    transient = (RedisConnectionError, RedisTimeoutError, OperationalError)
    node.metrics.update(
        node_id=name,
        session_id=session,
        interrupted_deliveries=0,
        in_flight=0,
        batch_body_bytes=0,
        parse_calls=0,
        parse_seconds=0.0,
    )

    async def consume():
        while not stop.is_set():
            try:
                batch, replayed = auth.read(name, session, prefetch)
            except LeaseLost:
                return
            except (RedisConnectionError, RedisTimeoutError):
                # This read may have created a PEL entry. Our next scan includes
                # unaccounted deliveries of this session as well as expired peers.
                await asyncio.sleep(0.05)
                continue
            if not batch:
                await asyncio.sleep(0.04)
                continue
            node.metrics["replays"] += replayed
            node.metrics["deliveries"] += len(batch)
            node.metrics["peak_batch"] = max(node.metrics["peak_batch"], len(batch))
            node.metrics["in_flight"] = len(batch)
            node.metrics["batch_body_bytes"] = sum(len(page.body) for _, page, _ in batch)
            node.metrics["peak_batch_body_bytes"] = max(
                node.metrics["peak_batch_body_bytes"], node.metrics["batch_body_bytes"]
            )
            armed = (streams.client.get(streams.prefix + ":fault:arm") or b"").decode()
            if demo_delay_ms:
                await asyncio.sleep(demo_delay_ms / 1000)
            outcomes = await asyncio.gather(
                *(
                    process_page(
                        streams,
                        db,
                        mid,
                        page,
                        session,
                        pool,
                        epoch=epoch,
                        armed=armed,
                        metrics=node.metrics,
                        study=study,
                    )
                    for mid, page, epoch in batch
                ),
                return_exceptions=True,
            )
            for outcome in outcomes:
                if isinstance(outcome, (LeaseLost, *transient)):
                    node.metrics["interrupted_deliveries"] += 1
                elif isinstance(outcome, BaseException):
                    raise outcome
                else:
                    node.metrics["completed"] += outcome
            node.metrics.update(in_flight=0, batch_body_bytes=0)
            if study is not None:
                study.record_pool()
            node.record("running")

    data = asyncio.create_task(consume())
    try:
        while not data.done():
            if not auth.heartbeat(name, session):
                break
            if node.metrics["in_flight"]:
                node.record("running")
            if stop.is_set():
                auth.drain(name, session, drain_ms)
            await asyncio.wait({data}, timeout=min(heartbeat_ms, drain_ms) / 1000)
    finally:
        if signal_handler:
            loop.remove_signal_handler(signal.SIGTERM)
        if not data.done():
            data.cancel()
        try:
            await data
        except asyncio.CancelledError:
            pass
        finally:
            auth.leave(name, session)
            if study is not None:
                await study.settle()


async def parse_worker(
    streams: Streams,
    storage: Storage,
    digest: str,
    *,
    mode: str = "thread",
    workers: int = 4,
    prefetch: int = 8,
    old_consumer: str | None = None,
    automatic_recovery: bool = False,
    node_id: str | None = None,
    heartbeat_ms: int = 2000,
    member_ttl_ms: int = 10000,
    drain_ms: int = 10000,
    stop: asyncio.Event | None = None,
    demo_delay_ms: int = 0,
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
            if automatic_recovery:
                await _session_parser(
                    node,
                    storage,
                    pool,
                    node_id or socket.gethostname(),
                    prefetch,
                    heartbeat_ms,
                    member_ttl_ms,
                    drain_ms,
                    stop,
                    demo_delay_ms,
                )
            while not automatic_recovery and streams.status() == "running":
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
