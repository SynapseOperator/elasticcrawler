"""Run-isolated Streams, consumer groups and atomic Redis state transitions."""

import re
from collections.abc import Collection, Sequence
from pathlib import Path
from urllib.parse import urlsplit

from redis import Redis

from elasticcrawler.urls import normalize_url

from .contracts import Frontier, Page, task_id

SCRIPT = Path(__file__).with_name("state.lua").read_text(encoding="utf-8")
GROUPS = {"fetcher": "fetchers", "parser": "parsers"}


class Streams:
    def __init__(self, client: Redis, run_id: str):
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,96}", run_id):
            raise ValueError("invalid run identifier")
        self.client = client
        self.run_id = run_id
        self.prefix = f"ec:{{{run_id}}}"
        self.meta = self.prefix + ":meta"
        self.pages = self.prefix + ":pages"
        self._script = client.register_script(SCRIPT)

    def _apply(self, operation: str, *args):
        return self._script(keys=[self.prefix], args=[operation, self.run_id, *args])

    def _check_policy(self) -> None:
        policy = self.client.config_get("maxmemory-policy")
        if (
            policy.get("maxmemory-policy") != "noeviction"
            and policy.get(b"maxmemory-policy") != b"noeviction"
        ):
            raise ValueError("Redis maxmemory-policy must be noeviction")

    def init(
        self,
        digest: str,
        *,
        allowed_hosts: Collection[str],
        max_depth: int = 200000,
        max_pages: int = 200000,
        per_host_pages: int = 200000,
        max_url_length: int = 4096,
    ) -> None:
        if not allowed_hosts or len(allowed_hosts) > 2048:
            raise ValueError("expected 1–2048 allowed virtual hosts")
        self._check_policy()
        self._apply(
            "init",
            digest,
            max_depth,
            max_pages,
            per_host_pages,
            max_url_length,
            *sorted(allowed_hosts),
        )

    def check(self, digest: str) -> None:
        self._check_policy()
        status, saved = self.client.hmget(self.meta, ["status", "digest"])
        if status != b"running" or saved != digest.encode():
            raise ValueError("missing, closed or mismatched Redis run")

    def status(self) -> str:
        value = self.client.hget(self.meta, "status")
        if value is None:
            raise ValueError("unknown Redis run")
        return value.decode()

    def backlog(self) -> int:
        return int(self.client.hget(self.meta, "pages_backlog"))

    def admit(self, urls: Sequence[str], source_url: str = "", depth: int = 0) -> int:
        """Atomically admit each bounded chunk. A replay can safely repeat earlier chunks."""
        parent = task_id(self.run_id, source_url) if source_url else ""
        added = 0
        for start in range(0, len(urls), 128):
            values = []
            for url in urls[start : start + 128]:
                canonical = normalize_url(url)
                values.extend(
                    (canonical, task_id(self.run_id, canonical), urlsplit(canonical).hostname)
                )
            added += self._apply("admit", depth, source_url, parent, *values)
        return added

    def seal(self) -> None:
        self._apply("seal")

    def frontier(self, depth: int) -> str:
        return f"{self.prefix}:frontier:0:{depth}"

    def _stream(self, role: str) -> str:
        if role == "parser":
            return self.pages
        if role != "fetcher":
            raise ValueError("invalid worker role")
        return self.frontier(int(self.client.hget(self.meta, "depth")))

    def _decode(self, role, records):
        cls = Frontier if role == "fetcher" else Page
        batch = [(mid.decode(), cls.decode(fields, self.run_id)) for mid, fields in records]
        if batch:
            stage = "F" if role == "fetcher" else "P"
            states = self.client.hmget(self.prefix + ":states", [task.task_id for _, task in batch])
            for (mid, task), recorded in zip(batch, states, strict=True):
                if recorded != f"{stage}:{task.depth}:{mid}".encode():
                    raise ValueError("message does not match the registered task state")
        return batch

    def _read(self, role: str, consumer: str, count: int, block_ms: int, position: str):
        stream = self._stream(role)
        batches = self.client.xreadgroup(
            GROUPS[role], consumer, {stream: position}, count=count, block=block_ms or None
        )
        # redis-py returns a list of (stream, records) pairs under its legacy response mode.
        return self._decode(role, batches[0][1]) if batches else []

    def read_frontier(self, consumer: str, count: int = 1, block_ms: int = 250):
        return self._read("fetcher", consumer, count, block_ms, ">")

    def read_pages(self, consumer: str, count: int = 1, block_ms: int = 250):
        return self._read("parser", consumer, count, block_ms, ">")

    def pending_frontier(self, consumer: str, count: int = 16):
        return self._read("fetcher", consumer, count, 0, "0")

    def pending_pages(self, consumer: str, count: int = 16):
        return self._read("parser", consumer, count, 0, "0")

    def claim(self, role: str, old_consumer: str, new_consumer: str, count: int = 16):
        """Operator has stopped old_consumer. Inspect only its own pending IDs."""
        stream = self._stream(role)
        group = GROUPS[role]
        rows = self.client.xpending_range(stream, group, "-", "+", count, consumername=old_consumer)
        if not rows:
            return []
        records = self.client.xclaim(
            stream, group, new_consumer, 0, [r["message_id"] for r in rows]
        )
        return self._decode(role, records)

    def publish(self, mid: str, page: Page) -> bool:
        if page.run_id != self.run_id:
            raise ValueError("cross-run page")
        fields = [item for pair in page.encode().items() for item in pair]
        return bool(self._apply("publish", page.task_id, mid, page.depth, *fields))

    def finish(self, mid: str, page: Page, success: bool) -> bool:
        if page.run_id != self.run_id:
            raise ValueError("cross-run page")
        return bool(self._apply("finish", page.task_id, mid, page.depth, "S" if success else "E"))

    def advance(self, outbox_pending: int, *, allow_close: bool = True) -> str:
        return self._apply("advance", outbox_pending, int(allow_close)).decode()

    def abort(self, status: str = "error") -> str:
        return self._apply("abort", status).decode()

    def snapshot(self) -> dict:
        """Stream history, group lag and PEL are separate measurements."""
        with self.client.pipeline(transaction=False) as pipe:
            pipe.hgetall(self.meta)
            pipe.hgetall(self.prefix + ":layers")
            meta, layer_data = pipe.execute()
        if not meta:
            raise ValueError("unknown Redis run")
        result = {
            key.decode(): value.decode() if key in (b"digest", b"status") else int(value)
            for key, value in meta.items()
        }
        result["sealed"] = bool(result["sealed"])
        layers = {int(k): int(v) for k, v in layer_data.items()}
        keys = [self.frontier(d) for d in sorted(layers)] + [self.pages]
        with self.client.pipeline(transaction=False) as pipe:
            for key in keys:
                pipe.xlen(key)
                pipe.xinfo_groups(key)
            raw = pipe.execute()
        details = {}
        for key, length, groups in zip(keys, raw[::2], raw[1::2], strict=True):
            (group,) = groups
            details[key] = {
                "length": length,
                "pending": group["pending"],
                "lag": group["lag"],
                "group": group["name"].decode(),
            }
        result["frontier_pending"] = sum(details[k]["pending"] for k in keys[:-1])
        result["frontier_lag"] = sum(details[k]["lag"] for k in keys[:-1])
        result["pages_pending"] = details[self.pages]["pending"]
        result["pages_lag"] = details[self.pages]["lag"]
        result["next_layer"] = layers.get(result["depth"] + 1, 0)
        result["layers"] = layers
        result["streams"] = details
        return result
