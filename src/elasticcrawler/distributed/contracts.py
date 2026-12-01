"""Version-one Redis stream payloads. Binary bodies never pass through a text codec."""

import hashlib
import math
from dataclasses import dataclass

from elasticcrawler.fetch import FetchResult
from elasticcrawler.urls import normalize_url


def task_id(run_id: str, url: str) -> str:
    return hashlib.sha256(f"{run_id}\n{url}".encode()).hexdigest()


@dataclass(frozen=True)
class Frontier:
    run_id: str
    task_id: str
    canonical_url: str
    source_url: str
    depth: int
    partition: int = 0

    @classmethod
    def decode(cls, fields: dict[bytes, bytes], run_id: str) -> "Frontier":
        try:
            version = fields[b"schema_version"]
            url = fields[b"canonical_url"].decode()
            value = cls(
                fields[b"run_id"].decode(),
                fields[b"task_id"].decode(),
                url,
                fields[b"source_url"].decode(),
                int(fields[b"depth"]),
                int(fields[b"partition"]),
            )
        except (KeyError, ValueError) as exc:
            raise ValueError("invalid frontier fields") from exc
        if (
            version != b"1"
            or value.run_id != run_id
            or value.partition != 0
            or value.depth < 0
            or value.task_id != task_id(run_id, url)
            or normalize_url(url) != url
            or bool(value.source_url) != (value.depth > 0)
        ):
            raise ValueError("invalid frontier identity, partition, depth or schema")
        return value


@dataclass(frozen=True)
class Page:
    run_id: str
    task_id: str
    canonical_url: str
    source_url: str
    depth: int
    partition: int
    requested_url: str
    effective_url: str
    status: int | None
    content_type: str
    body: bytes
    fetch_attempts: int
    fetch_seconds: float
    error: str | None
    fetcher: str

    @property
    def body_bytes(self) -> int:
        return len(self.body)

    @classmethod
    def from_fetch(cls, task: Frontier, response: FetchResult, fetcher: str) -> "Page":
        return cls(
            task.run_id,
            task.task_id,
            task.canonical_url,
            task.source_url,
            task.depth,
            task.partition,
            response.requested_url,
            response.effective_url,
            response.status,
            response.content_type,
            response.body,
            response.attempts,
            response.fetch_seconds,
            response.error,
            fetcher,
        )

    @classmethod
    def decode(cls, fields: dict[bytes, bytes], run_id: str) -> "Page":
        task = Frontier.decode(fields, run_id)
        try:
            raw = fields[b"body"]
            status = fields[b"status"]
            page = cls(
                task.run_id,
                task.task_id,
                task.canonical_url,
                task.source_url,
                task.depth,
                task.partition,
                fields[b"requested_url"].decode(),
                fields[b"effective_url"].decode(),
                int(status) if status else None,
                fields[b"content_type"].decode(),
                raw,
                int(fields[b"fetch_attempts"]),
                float(fields[b"fetch_seconds"]),
                fields[b"error"].decode() or None,
                fields[b"fetcher"].decode(),
            )
            declared = int(fields[b"body_bytes"])
        except (KeyError, ValueError) as exc:
            raise ValueError("invalid pages message fields") from exc
        if (
            declared != len(raw)
            or not page.fetcher
            or page.requested_url != task.canonical_url
            or page.fetch_attempts < 0
            or not math.isfinite(page.fetch_seconds)
            or page.fetch_seconds < 0
            or (not page.error and (page.status is None or not 200 <= page.status < 300))
        ):
            raise ValueError("invalid pages message metadata")
        return page

    def encode(self) -> dict[str, str | int | bytes]:
        return {
            "schema_version": "1",
            "run_id": self.run_id,
            "task_id": self.task_id,
            "canonical_url": self.canonical_url,
            "source_url": self.source_url,
            "depth": self.depth,
            "partition": self.partition,
            "requested_url": self.requested_url,
            "effective_url": self.effective_url,
            "status": self.status or "",
            "content_type": self.content_type,
            "body": self.body,
            "body_bytes": self.body_bytes,
            "fetch_attempts": self.fetch_attempts,
            "fetch_seconds": str(self.fetch_seconds),
            "error": self.error or "",
            "fetcher": self.fetcher,
        }
