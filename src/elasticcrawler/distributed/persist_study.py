"""Bounded commit coalescing and instrumentation for the isolated P7.1 database study."""

import asyncio
import os
from collections import Counter
from contextlib import ExitStack
from time import perf_counter


class PersistStudy:
    def __init__(self, db, consumer, max_pages, wait_ms):
        self.db = db
        self.consumer = consumer
        self.max_pages = max_pages
        self.wait_ms = wait_ms
        self.pending = []
        self.timer = None
        self.writes = set()
        self.metrics = {
            "transaction_sizes": Counter(),
            "stage_calls": Counter(),
            "stage_seconds": Counter(),
            "max_pages": max_pages,
            "wait_ms": wait_ms,
        }

    @classmethod
    def from_environment(cls, db, consumer, prefetch):
        expected = os.environ.get("EC_P71_PARSER_COMMIT")
        if expected is None:
            return None
        cap = int(os.environ["EC_P71_PERSIST_PAGES"])
        wait = int(os.environ["EC_P71_PERSIST_WAIT_MS"])
        if expected not in {"off", "on"} or not (1 <= cap <= min(8, prefetch) and 0 < wait <= 100):
            raise ValueError("invalid isolated P7.1 Parser study settings")
        study = cls(db, consumer, cap, wait)
        # Hold simultaneous connections so each backend in the bounded pool is tested.
        # Libpq applies the Parser service's PGOPTIONS to replacement connections too.
        with ExitStack() as stack:
            checks = [
                stack.enter_context(db.pool.connection())
                .execute(
                    """SELECT pg_backend_pid() AS pid, current_setting('synchronous_commit') AS commit,
                        current_setting('elasticcrawler.p71_study', true) AS isolated,
                        current_setting('fsync') AS fsync, current_setting('full_page_writes') AS fpw"""
                )
                .fetchone()
                for _ in range(db.pool.max_size)
            ]
        if any(
            (c["commit"], c["isolated"], c["fsync"], c["fpw"]) != (expected, "on", "on", "on")
            for c in checks
        ):
            raise ValueError(
                "Parser study requires the isolated experiment instance and matching durability settings"
            )
        study.metrics["sessions"] = checks
        study.pool_initial = db.pool.get_stats()
        return study

    def record_pool(self):
        now = self.db.pool.get_stats()
        # Psycopg initializes cumulative event counters lazily. Subtract startup verification.
        self.metrics["pool"] = {
            k: now.get(k, 0) - self.pool_initial.get(k, 0)
            for k in ("requests_num", "requests_queued", "requests_wait_ms", "requests_errors")
        }

    async def call(self, stage, fn, *args, **kwargs):
        start = perf_counter()
        try:
            return await asyncio.to_thread(fn, *args, **kwargs)
        finally:
            self.metrics["stage_calls"][stage] += 1
            self.metrics["stage_seconds"][stage] += perf_counter() - start

    async def persist(self, page, parsed):
        if self.max_pages == 1:
            result = await self.call("persist_tx", self.db.persist, page, parsed, self.consumer)
            self.metrics["transaction_sizes"][1] += 1
            return result
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        self.pending.append((page, parsed, future))
        if len(self.pending) == 1:
            self.timer = loop.call_later(self.wait_ms / 1000, self.flush)
        if len(self.pending) == self.max_pages:
            self.flush()
        return await future

    def flush(self):
        self.timer.cancel()
        rows, self.pending = self.pending, []

        async def commit():
            try:
                result = await self.call(
                    "persist_tx",
                    self.db.persist_batch,
                    [(page, parsed) for page, parsed, _ in rows],
                    self.consumer,
                )
            except Exception as error:
                for _, _, future in rows:
                    if not future.done():
                        future.set_exception(error)
            else:
                self.metrics["transaction_sizes"][len(rows)] += 1
                for (_, _, future), outcome in zip(rows, result, strict=True):
                    if not future.done():
                        future.set_result(outcome)

        task = asyncio.create_task(commit())
        self.writes.add(task)
        task.add_done_callback(self.writes.discard)

    async def settle(self):
        if self.pending:
            self.flush()
        if self.writes:
            await asyncio.gather(*self.writes)
