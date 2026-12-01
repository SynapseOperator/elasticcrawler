"""A single selected run and three independently refreshed source snapshots."""

import asyncio
import json
import logging
import math
import os
import re
from datetime import datetime
from pathlib import Path
from time import monotonic, time

import aiohttp
from redis import Redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from elasticcrawler.distributed.storage import TERMINAL

from .database import DatabaseSource, reconciliation
from .redis_source import RedisSource

RUN_ID = re.compile(r"[A-Za-z0-9_-]{1,96}")
LOG = logging.getLogger(__name__)


class Sampler:
    def __init__(
        self,
        run_id: str,
        client: Redis,
        db: DatabaseSource,
        root: Path,
        simweb_url: str = "",
        interval: float = 3,
        sql_interval: float = 10,
    ):
        if run_id and not RUN_ID.fullmatch(run_id):
            raise ValueError("invalid observed run ID")
        if any(not math.isfinite(x) or not 0.2 <= x <= 3600 for x in (interval, sql_interval)):
            raise ValueError("sample intervals must be 0.2 to 3600 seconds")
        self.run_id = run_id
        self.redis = RedisSource(client, run_id)
        self.db = db
        self.root = root
        self.simweb_url = simweb_url
        self.intervals = {"redis": interval, "postgres": sql_interval, "simweb": interval}
        self.data = {}
        self.health = {
            name: dict(
                state="unavailable", sampled_at=None, duration_seconds=None, failures=0, error=None
            )
            for name in self.intervals
        }
        self.session = None
        self.tasks = []
        self.history = []
        self.active_results = None

    @classmethod
    def environment(cls):
        run = os.environ.get("EC_RUN_ID", "")
        return cls(
            run,
            Redis.from_url(
                os.environ.get("EC_REDIS_URL", "redis://redis:6379/0"),
                password=os.environ.get("EC_REDIS_PASSWORD"),
                protocol=2,
                decode_responses=True,
                socket_timeout=3,
                socket_connect_timeout=2,
                retry=Retry(NoBackoff(), 0),
            ),
            DatabaseSource(run),
            Path(os.getenv("EC_RUNS_DIR", "artifacts/runs")),
            os.getenv("EC_SIMWEB_OBSERVATIONS_URL", ""),
            float(os.getenv("EC_SAMPLE_SECONDS", "3")),
            float(os.getenv("EC_SQL_SECONDS", "10")),
        )

    async def start(self):
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3))
        self.tasks = [asyncio.create_task(self.loop(source)) for source in self.intervals]

    async def close(self):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        if self.session:
            await self.session.close()
        self.redis.client.close()

    async def loop(self, source: str):
        while True:
            await self.sample(source)
            await asyncio.sleep(self.intervals[source])

    async def sample(self, source: str):
        before = monotonic()
        previous = self.health[source]
        try:
            state = "ok"
            if source == "redis":
                value = await asyncio.to_thread(self.redis.read)
                if not value["summary"]:
                    state = "absent"
            elif source == "postgres":
                value = await asyncio.to_thread(self.db.read)
                self.history = await asyncio.to_thread(self.db.history, 0, 101)
                if value["run"]:
                    self.active_results = await asyncio.to_thread(
                        reconciliation, self.root, self.run_id
                    )
                else:
                    state = "absent"
            elif not self.simweb_url:
                state, value = "disabled", {}
            else:
                async with self.session.get(self.simweb_url, allow_redirects=False) as resp:
                    if resp.status == 404:
                        state, value = "disabled", {}
                    else:
                        resp.raise_for_status()
                        raw = bytearray()
                        async for chunk in resp.content.iter_chunked(4096):
                            raw.extend(chunk)
                            if len(raw) > 65536:
                                raise ValueError("oversized SimWeb response")
                        record = json.loads(raw)
                        if record.get("run_id") != self.run_id:
                            state, value = "absent", {}
                        else:
                            value = {
                                k: v
                                for k, v in record.items()
                                if type(v) is int
                                and k
                                in {
                                    "total_requests",
                                    "page_requests",
                                    "robots_requests",
                                    "redirect_requests",
                                    "retry_requests",
                                    "unique_page_urls",
                                    "duplicate_page_requests",
                                }
                            }
                            value["run_id"] = self.run_id
            self.data[source] = value
            self.health[source] = dict(
                state=state,
                sampled_at=previous["sampled_at"] if state == "disabled" else time(),
                duration_seconds=monotonic() - before,
                failures=previous["failures"],
                error=None,
            )
        except Exception as exc:
            # Publish a source-local error; driver exception strings can contain credentials.
            self.health[source] = {
                **previous,
                "state": "stale" if source in self.data else "unavailable",
                "duration_seconds": monotonic() - before,
                "failures": previous["failures"] + 1,
                "error": type(exc).__name__,
            }
            if not previous["error"]:
                LOG.warning("%s collection failed (%s)", source, type(exc).__name__)

    def sources(self):
        health = {name: dict(record) for name, record in self.health.items()}
        for name, record in health.items():
            if (
                record["state"] == "ok"
                and time() - record["sampled_at"] > 3 * self.intervals[name] + 3
            ):
                record["state"] = "stale"
        return health

    def snapshot(self):
        redis = self.data.get("redis", {})
        sql = self.data.get("postgres", {})
        run = sql.get("run")
        summary = dict(redis.get("summary") or {})
        events = list(redis.get("events", []))
        health = self.sources()
        if run:
            end = health["redis"]["sampled_at"]
            if run["finished_at"]:
                end = datetime.fromisoformat(run["finished_at"]).timestamp()
            elif summary.get("status") in TERMINAL:
                # Redis can close before the Coordinator records the finish time in SQL.
                end = None
            elapsed = (
                max(0, end - datetime.fromisoformat(run["started_at"]).timestamp()) if end else None
            )
            config = run["config"]
            summary.update(
                elapsed_seconds=elapsed,
                average_pages_s=summary["succeeded"] / elapsed
                if elapsed and "succeeded" in summary
                else None,
                high_water=config.get("high_water"),
                low_water=config.get("low_water"),
                target_pages=config["profile"].get("pages"),
            )
            if run["finished_at"]:
                ms = int(datetime.fromisoformat(run["finished_at"]).timestamp() * 1000)
                events.append(
                    dict(
                        kind="run_closed",
                        stream_source="postgres",
                        event_id=f"{ms}-0",
                        at_ms=ms,
                        role="coordinator",
                        status=run["status"],
                    )
                )
        return {
            **redis,
            "run_id": self.run_id,
            "sources": health,
            "summary": summary,
            "run": run,
            "postgres": sql.get("postgres", {}),
            "simweb": self.data.get("simweb", {}),
            "workers": redis.get("workers", []),
            "partitions": redis.get("partitions", []),
            "events": sorted(events, key=lambda e: e["at_ms"], reverse=True),
            "results": {"reconciliation": self.active_results},
        }
