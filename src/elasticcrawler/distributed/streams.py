"""Run-isolated Streams, consumer groups and atomic Redis state transitions."""

import re
from collections.abc import Collection, Sequence
from dataclasses import replace
from pathlib import Path
from urllib.parse import urlsplit

from redis import Redis, ResponseError

from elasticcrawler.urls import normalize_url

from .contracts import Frontier, Page, task_id
from .ring import host_partition

SCRIPT = "\n".join(
    Path(__file__).with_name(name).read_text(encoding="utf-8")
    for name in ("authority.lua", "parser_authority.lua", "state.lua")
)
GROUPS = {"fetcher": "fetchers", "parser": "parsers"}


class LeaseLost(Exception):
    """This delivery no longer belongs to the publishing session."""


class TaskStageChanged(ValueError):
    """The stored task stage has changed since the Stream read."""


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
        try:
            return self._script(keys=[self.prefix], args=[operation, self.run_id, *args])
        except ResponseError as exc:
            if str(exc).startswith("STALE_PARSER"):
                raise LeaseLost(str(exc)) from exc
            raise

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
        partition_count: int = 1,
        automatic_recovery: bool = False,
    ) -> None:
        if not allowed_hosts or len(allowed_hosts) > 2048:
            raise ValueError("expected 1–2048 allowed virtual hosts")
        self._check_policy()
        if type(partition_count) is not int or not 1 <= partition_count <= 64:
            raise ValueError("expected 1–64 fixed partitions")
        self._apply(
            "init",
            digest,
            max_depth,
            max_pages,
            per_host_pages,
            max_url_length,
            partition_count,
            int(automatic_recovery),
            *(
                value
                for host in sorted(allowed_hosts)
                for value in (host, host_partition(host, partition_count))
            ),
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

    def admit(
        self,
        urls: Sequence[str],
        source_url: str = "",
        depth: int = 0,
        *,
        delivery: tuple[str, str, int] | None = None,
    ) -> int:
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
            added += self._apply(
                "admit_granted" if delivery else "admit",
                depth,
                source_url,
                parent,
                *(delivery or ()),
                *values,
            )
        return added

    def seal(self) -> None:
        self._apply("seal")

    def frontier(self, depth: int, partition: int = 0) -> str:
        return f"{self.prefix}:frontier:{partition}:{depth}"

    def _stream(self, role: str) -> str:
        if role == "parser":
            if self.client.hget(self.meta, "automatic_recovery") == b"1":
                raise ValueError("Pages require an active Parser delivery grant")
            return self.pages
        if role != "fetcher":
            raise ValueError("invalid worker role")
        depth, count = self.client.hmget(self.meta, ["depth", "partition_count"])
        if int(count or 1) != 1:
            raise ValueError("partitioned frontiers require a lease")
        return self.frontier(int(depth))

    def _decode(self, role, records, stream):
        cls = Frontier if role == "fetcher" else Page
        batch = [(mid.decode(), cls.decode(fields, self.run_id)) for mid, fields in records]
        if batch:
            stage = "F" if role == "fetcher" else "P"
            states = self.client.hmget(self.prefix + ":states", [task.task_id for _, task in batch])
            for (mid, task), recorded in zip(batch, states, strict=True):
                partition = f"{task.partition}:" if task.schema_version == 2 else ""
                if (
                    role == "fetcher"
                    and task.schema_version == 2
                    and task.frontier_stream != stream
                ):
                    raise ValueError("message does not match the registered task state or stream")
                if recorded != f"{stage}:{task.depth}:{partition}{mid}".encode():
                    raise TaskStageChanged("message does not match the registered task state")
        return batch

    def _read(self, role: str, consumer: str, count: int, block_ms: int, position: str):
        stream = self._stream(role)
        batches = self.client.xreadgroup(
            GROUPS[role], consumer, {stream: position}, count=count, block=block_ms or None
        )
        # redis-py returns a list of (stream, records) pairs under its legacy response mode.
        return self._decode(role, batches[0][1], stream) if batches else []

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
        return self._decode(role, records, stream)

    def read_owned(
        self,
        node: str,
        session: str,
        leases: dict[int, int],
        count: int = 1,
        *,
        old_consumer: str | None = None,
    ) -> list[tuple[str, Frontier]]:
        """Read in caller's rotating partition order, with one total prefetch budget.

        An explicit old consumer selects only that stopped consumer's pending entries.
        Each read/claim shares one Redis execution with its authority check.
        """
        batches = self._apply(
            "read_owned",
            node,
            session,
            count,
            old_consumer or "",
            *(value for pair in leases.items() for value in pair),
        )
        result = []
        for stream, rows in batches:
            records = [
                (mid, dict(zip(fields[::2], fields[1::2], strict=True))) for mid, fields in rows
            ]
            try:
                result.extend(self._decode("fetcher", records, stream.decode()))
            except TaskStageChanged:
                # A suspended reader may resume after the new owner has already
                # published this entry. Diagnose corruption only under a live grant.
                from .ownership import Ownership

                partition = int(stream.rsplit(b":", 2)[1])
                if Ownership(self).validate(partition, node, session, leases[partition]):
                    raise
        return result

    def pending_owned(self, partition: int, consumer: str) -> int:
        """Current-layer entries held by this consumer; earlier layers closed with no PEL."""
        depth = int(self.client.hget(self.meta, "depth"))
        stream = self.frontier(depth, partition)
        if not self.client.exists(stream):
            return 0
        summary = self.client.xpending(stream, GROUPS["fetcher"])
        return sum(
            int(c["pending"]) for c in summary["consumers"] if c["name"] == consumer.encode()
        )

    def publish(self, mid: str, page: Page) -> bool:
        if page.schema_version != 1:
            raise ValueError("a partitioned page requires an authorized publisher")
        return self._publish(mid, page)

    def publish_owned(self, mid: str, page: Page, node: str, session: str, token: int) -> bool:
        if page.schema_version != 2:
            raise ValueError("expected a partitioned page")
        page = replace(
            page, frontier_id=mid, owner_node=node, fetch_session=session, fencing_token=token
        )
        try:
            return self._publish(mid, page)
        except ResponseError as exc:
            if str(exc).startswith("STALE_LEASE"):
                raise LeaseLost(str(exc)) from exc
            raise

    def _publish(self, mid: str, page: Page) -> bool:
        if page.run_id != self.run_id:
            raise ValueError("cross-run page")
        fields = [item for pair in page.encode().items() for item in pair]
        return bool(
            self._apply(
                "publish",
                page.task_id,
                mid,
                page.depth,
                page.partition,
                page.owner_node,
                page.fetch_session,
                page.fencing_token,
                *fields,
            )
        )

    def finish(
        self, mid: str, page: Page, success: bool, *, delivery: tuple[str, int] | None = None
    ) -> bool:
        if page.run_id != self.run_id:
            raise ValueError("cross-run page")
        return bool(
            self._apply(
                "finish",
                page.task_id,
                mid,
                page.depth,
                page.partition,
                "S" if success else "E",
                *(delivery or ()),
            )
        )

    def advance(self, outbox_pending: int, *, allow_close: bool = True) -> str:
        return self._apply("advance", outbox_pending, int(allow_close)).decode()

    def abort(self, status: str = "error") -> str:
        return self._apply("abort", status).decode()

    def snapshot(self) -> dict:
        """Stream history, group lag and PEL are separate measurements."""
        with self.client.pipeline(transaction=False) as pipe:
            pipe.hgetall(self.meta)
            pipe.hgetall(self.prefix + ":layers")
            pipe.smembers(self.prefix + ":frontiers")
            pipe.hgetall(self.prefix + ":partition_admitted")
            pipe.hgetall(self.prefix + ":partition_completed")
            meta, layer_data, registry, admitted, completed = pipe.execute()
        if not meta:
            raise ValueError("unknown Redis run")
        result = {
            key.decode(): value.decode() if key in (b"digest", b"status") else int(value)
            for key, value in meta.items()
        }
        result["sealed"] = bool(result["sealed"])
        layers = {int(k): int(v) for k, v in layer_data.items()}
        partition_count = result.get("partition_count", 1)
        if partition_count > 1:
            keys = sorted(key.decode() for key in registry)
        else:
            keys = [self.frontier(d) for d in sorted(layers)]
        keys.append(self.pages)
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
        if result.get("automatic_recovery"):
            with self.client.pipeline(transaction=False) as pipe:
                for suffix in (
                    "delivery_epochs",
                    "parser_deliveries",
                    "recovered_frontier",
                    "recovered_pages",
                ):
                    pipe.hlen(f"{self.prefix}:{suffix}")
                (
                    result["frontier_bindings"],
                    result["parser_bindings"],
                    result["recovering_frontier"],
                    result["recovering_pages"],
                ) = pipe.execute()
        if partition_count > 1:
            partitions = {}
            for p in range(partition_count):
                n = int(admitted.get(str(p).encode(), 0))
                done = int(completed.get(str(p).encode(), 0))
                partitions[p] = dict(
                    admitted=n, completed=done, outstanding=n - done, lag=0, pending=0
                )
            for key in keys[:-1]:
                part = partitions[int(key.rsplit(":", 2)[1])]
                part["pending"] += details[key]["pending"]
                part["lag"] += details[key]["lag"]
            result["partitions"] = partitions
        return result
