"""Grant a single Parser session a bounded batch of immutable Pages entries."""

from pathlib import Path

from .contracts import Page
from .streams import LeaseLost, Streams

LUA = "\n".join(
    Path(__file__).with_name(name).read_text(encoding="utf-8")
    for name in ("authority.lua", "parser_authority.lua", "parser_recovery.lua")
)


class ParserRecovery:
    def __init__(self, streams: Streams):
        self.streams = streams
        self._script = streams.client.register_script(LUA)
        self.cursor = "-"
        self.fresh_first = False

    def _call(self, op, *args):
        return self._script(keys=[self.streams.prefix], args=[op, *args])

    def expire(self) -> None:
        self._call("expire")

    def register(self, node: str, session: str, ttl_ms: int) -> bool:
        return bool(self._call("register", node, session, ttl_ms))

    def heartbeat(self, node: str, session: str) -> bool:
        return bool(self._call("heartbeat", node, session))

    def leave(self, node: str, session: str) -> None:
        self._call("leave", node, session)

    def drain(self, node: str, session: str, drain_ms: int) -> None:
        self._call("drain", node, session, drain_ms)

    def read(self, node: str, session: str, limit: int) -> tuple[list[tuple[str, Page, int]], int]:
        """A session calls read only after settling its previous local batch."""
        reply = self._call(
            "read",
            node,
            session,
            limit,
            self.cursor,
            "fresh" if self.fresh_first else "claim",
            self.streams.run_id,
        )
        if not reply:
            raise LeaseLost("Parser session lost or run stopped")
        cursor, rows, replays = reply
        self.cursor = cursor.decode()
        self.fresh_first = not self.fresh_first
        batch = [
            (
                mid.decode(),
                Page.decode(dict(zip(fields[::2], fields[1::2], strict=True)), self.streams.run_id),
                epoch,
            )
            for mid, fields, epoch in rows
        ]
        return batch, replays
