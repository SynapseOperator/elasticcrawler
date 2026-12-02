"""Fetch from leased host partitions using one bounded, node-wide HTTP pool."""

import asyncio
import signal
import socket
from dataclasses import replace
from os import name as os_name

from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from elasticcrawler.fetch import Fetcher, FetchOptions, FetchResult

from .contracts import Frontier, Page
from .frontier_recovery import FrontierRecovery
from .ownership import Ownership
from .streams import LeaseLost, Streams
from .workers import Worker


def default_node_id() -> str:
    """Use the host's resolved name; set --node-id for identity across container recreation."""
    hostname = socket.gethostname()
    try:
        name = socket.gethostbyaddr(socket.gethostbyname(hostname))[0]
    except OSError:
        return hostname
    return name.split(".")[0]


async def partition_worker(
    streams: Streams,
    digest: str,
    fetch_options: FetchOptions,
    *,
    node_id: str,
    heartbeat_ms: int = 2000,
    renew_ms: int = 3000,
    high_water: int = 256,
    low_water: int = 128,
    old_consumer: str | None = None,
    stop: asyncio.Event | None = None,
    automatic_recovery: bool = False,
) -> None:
    if min(heartbeat_ms, renew_ms) < 1 or not 0 <= low_water < high_water:
        raise ValueError("invalid heartbeat, renewal interval or backlog water marks")
    streams.check(digest)
    ownership = Ownership(streams)
    node = Worker(streams, "fetcher")
    session = node.consumer
    recovery = FrontierRecovery(streams, node_id, session) if automatic_recovery else None
    if recovery:
        from .failpoint import checkpoint
    if not ownership.register(node_id, session):
        raise RuntimeError(f"cannot register member {node_id} with a new session")
    loop = asyncio.get_running_loop()
    handle_signal = stop is None and os_name == "posix"
    stop = stop if stop is not None else asyncio.Event()
    if handle_signal:
        loop.add_signal_handler(signal.SIGTERM, stop.set)
    requested: list[str] = []
    effective: list[str] = []
    fetcher = Fetcher(replace(fetch_options, same_host_redirects_only=True), requested.append)
    node.metrics.update(
        node_id=node_id,
        session_id=session,
        backpressure_pauses=0,
        partition_tasks={},
        recovery_pending={},
        interrupted_deliveries=0,
        uncertain_replies=0,
        initial_page_gets=0,
    )
    print(f"fetcher node={node_id} session={session} run={streams.run_id}", flush=True)

    def record(status: str) -> None:
        node.record(
            status,
            requested=tuple(requested),
            effective=tuple(effective),
            initial_page_gets=node.metrics["initial_page_gets"] + len(requested),
            in_flight=len(pending),
            **fetcher.metrics,
        )
        requested.clear()
        effective.clear()

    tokens: dict[int, int] = {}
    desired: set[int] = set()
    pending: dict[asyncio.Task[FetchResult], tuple[str, Frontier, int]] = {}
    cursor = generation = -1
    next_heartbeat = next_sync = next_plan = next_sample = 0.0
    draining = paused = False
    armed = None

    async def fetch(mid: str, task: Frontier, token: int) -> FetchResult:
        def authorize() -> None:
            if not ownership.validate(task.partition, node_id, session, token):
                raise LeaseLost(f"HTTP authority expired for partition {task.partition}")

        if armed == b"fetch_received":
            await checkpoint(streams, "fetch_received", session, task.task_id, mid)
        result = await fetcher.fetch(task.canonical_url, authorize=authorize)
        if armed == b"fetch_fetched":
            await checkpoint(streams, "fetch_fetched", session, task.task_id, mid)
        elif armed == b"fetch_fetched_capture" and result.error is None:
            capture = replace(
                Page.from_fetch(task, result, session),
                frontier_id=mid,
                owner_node=node_id,
                fetch_session=session,
                fencing_token=token,
            )
            await checkpoint(
                streams, "fetch_fetched_capture", session, task.task_id, mid, capture=capture
            )
        return result

    record("running")
    try:
        async with fetcher:
            try:
                while streams.status() == "running":
                    now = loop.time()
                    if stop.is_set() and not draining:
                        draining = True
                        ownership.drain(node_id, session)
                        next_sync = 0
                    if now >= next_heartbeat:
                        if not ownership.heartbeat(node_id, session):
                            break
                        next_heartbeat = now + heartbeat_ms / 1000
                    if now >= next_plan:
                        if recovery:
                            armed = streams.client.get(streams.prefix + ":fault:arm")
                        version = ownership.generation()
                        if version != generation:
                            next_sync = 0
                        next_plan = now + 0.25
                    if now >= next_sync:
                        generation, desired, tokens = ownership.sync(node_id, session, tokens)
                        # Contested leases may still be draining on another node.
                        delay = renew_ms / 1000
                        next_sync = now + (min(delay, 0.25) if desired - tokens.keys() else delay)
                        for future, (_, task, token) in pending.items():
                            if tokens.get(task.partition) != token:
                                future.cancel()

                    done = [future for future in pending if future.done()]
                    ready_bytes = 0
                    for future in done:
                        mid, task, original_token = pending.pop(future)
                        try:
                            result = future.result()
                            ready_bytes += len(result.body)
                            if not result.error:
                                effective.append(result.effective_url)
                            page = Page.from_fetch(task, result, session)
                            if streams.publish_owned(mid, page, node_id, session, original_token):
                                node.metrics["completed"] += 1
                                counts = node.metrics["partition_tasks"]
                                counts[task.partition] = counts.get(task.partition, 0) + 1
                        except (asyncio.CancelledError, LeaseLost):
                            # A lost grant cannot acknowledge the original delivery.
                            node.metrics["interrupted_deliveries"] += 1
                        except (RedisConnectionError, RedisTimeoutError):
                            if not recovery:
                                raise
                            # Publication may already have committed. Only a surviving
                            # Frontier PEL entry is eligible for a new HTTP attempt.
                            node.metrics["uncertain_replies"] += 1
                    node.metrics["peak_batch_body_bytes"] = max(
                        node.metrics["peak_batch_body_bytes"], ready_bytes
                    )
                    busy = {task.partition for _, task, _ in pending.values()}
                    for partition in tokens.keys() - desired - busy:
                        pel = streams.pending_owned(partition, session)
                        if pel:
                            node.metrics["recovery_pending"][partition] = pel
                        ownership.release(partition, node_id, session, tokens.pop(partition))
                    if draining and not pending:
                        break

                    capacity = fetch_options.concurrency - len(pending)
                    if capacity and not draining and desired:
                        backlog = streams.backlog()
                        if not paused and backlog >= high_water:
                            node.metrics["backpressure_pauses"] += 1
                            paused = True
                            if recovery:
                                recovery.watermark("backpressure_pause", backlog, len(pending))
                        if paused and backlog <= low_water:
                            paused = False
                            if recovery:
                                recovery.watermark("backpressure_resume", backlog, len(pending))
                        if not paused:
                            # Resume after the last served partition, even when most streams are empty.
                            parts = sorted(desired & tokens.keys(), key=lambda p: (p <= cursor, p))
                            eligible = {p: tokens[p] for p in parts}
                            records = []
                            if old_consumer and eligible:
                                records = streams.read_owned(
                                    node_id, session, eligible, capacity, old_consumer=old_consumer
                                )
                                node.metrics["replays"] += len(records)
                            if not records and eligible and recovery:
                                local = {
                                    f"{task.depth}:{task.partition}:{mid}"
                                    for mid, task, _ in pending.values()
                                }
                                try:
                                    records, replays = recovery.read(eligible, capacity, local)
                                    node.metrics["replays"] += replays
                                except (RedisConnectionError, RedisTimeoutError):
                                    # A lost read/claim reply leaves no local future. A later
                                    # scan will rediscover its PEL entry, even in this session.
                                    node.metrics["uncertain_replies"] += 1
                            elif not records and eligible:
                                records = streams.read_owned(node_id, session, eligible, capacity)
                            for mid, task in records:
                                token = eligible[task.partition]
                                pending[asyncio.create_task(fetch(mid, task, token))] = (
                                    mid,
                                    task,
                                    token,
                                )
                                cursor = task.partition
                            node.metrics["deliveries"] += len(records)
                            node.metrics["peak_batch"] = max(
                                node.metrics["peak_batch"], len(pending)
                            )
                    if now >= next_sample:
                        record("running")
                        next_sample = now + 0.5
                    # Periodic polling bounds empty-stream traffic and keeps heartbeat independent of HTTP.
                    if pending:
                        await asyncio.wait(
                            pending, timeout=0.05, return_when=asyncio.FIRST_COMPLETED
                        )
                    else:
                        await asyncio.sleep(0.05)
            finally:
                for future in pending:
                    future.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
        for partition, token in tokens.items():
            pel = streams.pending_owned(partition, session)
            if pel:
                node.metrics["recovery_pending"][partition] = pel
            ownership.release(partition, node_id, session, token)
        ownership.leave(node_id, session)
        record("stopped")
    except BaseException as exc:
        node.failed(exc)
        raise
    finally:
        if handle_signal:
            loop.remove_signal_handler(signal.SIGTERM)
