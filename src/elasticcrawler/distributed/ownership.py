"""Run-scoped Redis membership, generation CAS, partition leases and event history."""

import json
from pathlib import Path

from .ring import assign
from .streams import Streams

LUA = (
    Path(__file__).with_name("authority.lua").read_text(encoding="utf-8")
    + "\n"
    + Path(__file__).with_name("ownership.lua").read_text(encoding="utf-8")
)


class Ownership:
    def __init__(self, streams: Streams):
        self.client = streams.client
        self.prefix = streams.prefix
        self._script = self.client.register_script(LUA)

    def _call(self, op: str, *args):
        return self._script(keys=[self.prefix], args=[op, *args])

    def setup(
        self,
        partition_count: int = 64,
        virtual_nodes: int = 128,
        member_ttl_ms: int = 10000,
        lease_ttl_ms: int = 15000,
        drain_ms: int = 10000,
    ) -> None:
        config = dict(
            partition_count=partition_count,
            virtual_nodes=virtual_nodes,
            member_ttl_ms=member_ttl_ms,
            lease_ttl_ms=lease_ttl_ms,
            drain_ms=drain_ms,
        )
        if any(type(v) is not int or v <= 0 for v in config.values()):
            raise ValueError("expected positive control parameters")
        self._call("setup", json.dumps(config, sort_keys=True))

    def register(self, node: str, session: str) -> bool:
        if not (0 < len(node) <= 128 and 0 < len(session) <= 128):
            raise ValueError("member node and session names must have 1 to 128 characters")
        return bool(self._call("register", node, session))

    def heartbeat(self, node: str, session: str) -> bool:
        return bool(self._call("heartbeat", node, session))

    def drain(self, node: str, session: str) -> bool:
        return bool(self._call("drain", node, session))

    def leave(self, node: str, session: str) -> bool:
        return bool(self._call("leave", node, session))

    def membership(self) -> tuple[int, int, int, list[str]]:
        version, generation, assigned, nodes = self._call("members")
        return version, generation, assigned, [n.decode() for n in nodes]

    def commit_assignment(self, version: int, generation: int, desired: dict[int, str]) -> int:
        """Compare both versions; -1 asks the coordinator to discard its obsolete computation."""
        return self._call("assign", version, generation, json.dumps(desired))

    def generation(self) -> int:
        return int(self.client.hget(self.prefix + ":control", "generation"))

    def coordinate(self) -> int:
        version, generation, assigned, nodes = self.membership()
        if version == assigned:
            return generation
        config = json.loads(self.client.hget(self.prefix + ":control", "config"))
        result = self.commit_assignment(
            version, generation, assign(nodes, config["partition_count"], config["virtual_nodes"])
        )
        return result if result >= 0 else self.generation()

    def acquire(self, partition: int, node: str, session: str) -> int | None:
        return self._call("acquire", node, session, partition) or None

    def renew(self, partition: int, node: str, session: str, token: int) -> bool:
        return bool(self._call("renew", node, session, partition, token))

    def release(self, partition: int, node: str, session: str, token: int) -> bool:
        return bool(self._call("release", node, session, partition, token))

    def validate(
        self, partition: int, node: str, session: str, token: int, reading: bool = False
    ) -> bool:
        return bool(self._call("validate", node, session, partition, token, int(reading)))

    def plan(self, node: str, session: str) -> tuple[int, set[int]]:
        s = self.snapshot(include_events=False)
        m = s["members"].get(node)
        owned = {int(p) for p, owner in s["desired"].items() if owner == node}
        return s["generation"], owned if m and m["session"] == session and m["valid"] and m[
            "status"
        ] == "ACTIVE" else set()

    def sync(
        self, node: str, session: str, tokens: dict[int, int]
    ) -> tuple[int, set[int], dict[int, int]]:
        """One control tick renews local tokens and probes desired partitions."""
        result = json.loads(self._call("sync", node, session, json.dumps(tokens)))
        return (
            result["generation"],
            set(result["desired"]),
            {int(p): t for p, t in result["leases"].items()},
        )

    def snapshot(self, include_events: bool = True) -> dict:
        prefix = self.prefix + ":"
        with self.client.pipeline(transaction=True) as pipe:
            pipe.time()
            pipe.hget(prefix + "meta", "status")
            for key in (
                "control",
                "members",
                "desired",
                "leases",
                "ownership_counters",
                "handoffs",
            ):
                pipe.hgetall(prefix + key)
            if include_events:
                pipe.xrange(prefix + "ownership_events")
            clock, status, ctl, members, desired, leases, counters, handoffs, *history = (
                pipe.execute()
            )
        now = clock[0] * 1000 + clock[1] // 1000
        members = {k.decode(): json.loads(v) for k, v in members.items()}
        leases = {k.decode(): json.loads(v) for k, v in leases.items()}
        for m in members.values():
            m["valid"] = (
                status == b"running"
                and m["status"] in ("ACTIVE", "DRAINING")
                and m["expires_ms"] > now
            )
        for lease in leases.values():
            m = members.get(lease["node"])
            lease["valid"] = bool(
                status == b"running"
                and m
                and m["valid"]
                and m["session"] == lease["session"]
                and lease["expires_ms"] > now
            )
        result = {
            "now_ms": now,
            "generation": int(ctl.get(b"generation", 0)),
            "member_version": int(ctl.get(b"version", 0)),
            "assigned_version": int(ctl.get(b"assigned_version", -1)),
            "active_members": sum(m["status"] == "ACTIVE" and m["valid"] for m in members.values()),
            "members": members,
            "leases": leases,
            "desired": {k.decode(): v.decode() for k, v in desired.items()},
            "counters": {k.decode(): int(v) for k, v in counters.items()},
            "handoffs": {k.decode(): json.loads(v) for k, v in handoffs.items()},
        }
        if include_events:
            result["events"] = [
                {**json.loads(fields[b"event"]), "event_id": mid.decode()}
                for mid, fields in history[0]
            ]
        return result
