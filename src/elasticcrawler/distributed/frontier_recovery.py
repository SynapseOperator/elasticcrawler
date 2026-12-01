"""Bounded, current-layer recovery for a single Fetcher session."""

import json
import time
from pathlib import Path

from .contracts import Frontier
from .streams import Streams

SCRIPT = "\n".join(
    Path(__file__).with_name(name).read_text(encoding="utf-8")
    for name in ("authority.lua", "frontier_recovery.lua")
)


class FrontierRecovery:
    def __init__(self, streams: Streams, node: str, session: str):
        self.streams = streams
        self.node = node
        self.session = session
        self.script = streams.client.register_script(SCRIPT)
        self.cursors: dict[int, tuple[str, str]] = {}
        self.last_partition = -1
        self.next_scan = 0.0
        self.prefer_fresh = False

    def scan(
        self, leases: dict[int, int], capacity: int, busy: set[str]
    ) -> list[tuple[str, Frontier]]:
        parts = sorted(leases, key=lambda p: (p <= self.last_partition, p))[:4]
        grants = [(p, leases[p], *self.cursors.get(p, ("", "-"))) for p in parts]
        reply = self.script(
            keys=[self.streams.prefix],
            args=[
                "scan",
                self.node,
                self.session,
                capacity,
                json.dumps(dict.fromkeys(busy, True)),
                json.dumps(grants),
            ],
        )
        records = []
        for part, depth, cursor, entries in reply:
            self.cursors[int(part)] = depth.decode(), cursor.decode()
            for mid, fields in entries:
                message = dict(zip(fields[::2], fields[1::2], strict=True))
                records.append((mid.decode(), Frontier.decode(message, self.streams.run_id)))
        if parts:
            self.last_partition = (
                int(reply[-1][0]) if reply and len(records) == capacity else parts[-1]
            )
        return records

    def watermark(self, kind: str, backlog: int, in_flight: int) -> None:
        self.script(
            keys=[self.streams.prefix],
            args=["watermark", kind, self.session, self.node, backlog, in_flight],
        )

    def read(
        self, leases: dict[int, int], capacity: int, busy: set[str]
    ) -> tuple[list[tuple[str, Frontier]], int]:
        # Give fresh work the next turn even when only one slot is available.
        tried_fresh = self.prefer_fresh
        self.prefer_fresh = False
        if tried_fresh:
            fresh = self.streams.read_owned(self.node, self.session, leases, capacity)
            if fresh:
                return fresh, 0
        now = time.monotonic()
        if now >= self.next_scan:
            self.next_scan = now + 0.1
            reclaimed = self.scan(leases, capacity, busy)
            if reclaimed:
                self.prefer_fresh = True
                return reclaimed, len(reclaimed)
        if tried_fresh:
            return [], 0
        return self.streams.read_owned(self.node, self.session, leases, capacity), 0
