"""Read the Redis data and control planes without invoking any protocol transitions."""

import json
from collections import Counter, deque

from redis import Redis

EVENT_WINDOW = 512
EVENT_BATCH = 256
MAX_STREAMS = 2048
MAX_SESSIONS = 2048


class RedisSource:
    def __init__(self, client: Redis, run_id: str):
        self.client = client
        self.run_id = run_id
        self.prefix = f"ec:{{{run_id}}}:"
        self.cursors = {"ownership_events": "0-0", "recovery_events": "0-0"}
        self.events = deque(maxlen=EVENT_WINDOW)
        self.counts = {"fetcher": Counter(), "parser": Counter()}
        self.claims = {}
        self.last_latency = {}
        self.handoffs = {}
        self.departures = {}
        self.last_handoff = None
        self.previous = None

    def read(self) -> dict:
        # Clients use decode_responses=True. Never fetch page bodies, URLs or task registries.
        prefix = self.prefix
        pipe = self.client.pipeline(transaction=False)
        pipe.info("memory")
        pipe.info("clients")
        pipe.info("stats")
        pipe.info("cpu")
        pipe.hlen(prefix + "workers")
        pipe.hlen(prefix + "parser_sessions")
        pipe.hlen(prefix + "layers")
        pipe.scard(prefix + "frontiers")
        memory, clients, stats, cpu, workers_n, parsers_n, layers_n, streams_n = pipe.execute()
        infrastructure = {
            key: source.get(key)
            for key, source in (
                ("used_memory", memory),
                ("connected_clients", clients),
                ("total_commands_processed", stats),
                ("used_cpu_user", cpu),
                ("used_cpu_sys", cpu),
            )
        }
        if max(workers_n, parsers_n) > MAX_SESSIONS or max(layers_n, streams_n) > MAX_STREAMS:
            raise ValueError("run exceeds bounded Redis snapshot")
        # One transaction snapshots the clock, membership and leases at the same instant.
        keys = (
            "meta",
            "layers",
            "partition_admitted",
            "partition_completed",
            "control",
            "members",
            "desired",
            "leases",
            "ownership_counters",
            "handoffs",
            "parser_sessions",
            "workers",
        )
        pipe = self.client.pipeline(transaction=True)
        pipe.time()
        for key in keys:
            pipe.hgetall(prefix + key)
        pipe.smembers(prefix + "frontiers")
        for key in (
            "delivery_epochs",
            "parser_deliveries",
            "recovered_frontier",
            "recovered_pages",
        ):
            pipe.hlen(prefix + key)
        values = pipe.execute()
        clock = values[0]
        now = clock[0] * 1000 + clock[1] // 1000
        data = dict(zip(keys, values[1 : 1 + len(keys)], strict=True))
        meta = data["meta"]
        if not meta:
            self.previous = None
            return {"redis": infrastructure, "summary": None}
        depth = int(meta["depth"])
        n = int(meta.get("partition_count", 1))
        registry = (
            sorted(values[-5]) if n > 1 else [f"{prefix}frontier:0:{d}" for d in data["layers"]]
        )
        if len(registry) > MAX_STREAMS or n > MAX_STREAMS:
            raise ValueError("run exceeds bounded partition snapshot")
        # XINFO GROUPS supplies lag and pending together. XLEN is retained stream history.
        streams = [*registry, prefix + "pages"]
        pipe = self.client.pipeline(transaction=False)
        for key in streams:
            pipe.xlen(key)
            pipe.xinfo_groups(key)
        groups = pipe.execute()
        active = meta["status"] == "running"

        def member(row):
            if row["status"] in {"ACTIVE", "DRAINING"}:
                if not active:
                    return "INACTIVE"
                if min(row["expires_ms"], row.get("drain_until_ms", row["expires_ms"])) <= now:
                    return "EXPIRED"
            return row["status"]

        workers = {}
        for role, field in (("fetcher", "members"), ("parser", "parser_sessions")):
            for raw in data[field].values():
                m = json.loads(raw)
                workers[m["session"]] = dict(
                    role=role,
                    node=m["node"],
                    session=m["session"],
                    status=member(m),
                    heartbeat_ms=m["heartbeat_ms"],
                    expires_ms=m["expires_ms"],
                    owned_partitions=0,
                    metrics={},
                )
        for session, raw in data["workers"].items():
            m = json.loads(raw)
            # Metrics are checkpoints. Expired sessions' last samples survive for diagnosis.
            row = workers.setdefault(
                session,
                dict(
                    role=m["role"],
                    node=m.get("node_id"),
                    session=session,
                    status="UNKNOWN",
                    heartbeat_ms=None,
                    expires_ms=None,
                    owned_partitions=0,
                ),
            )
            row["metrics"] = {k: v for k, v in m.items() if type(v) in (int, float, bool)}
        parts = []
        for p in range(n):
            key = str(p)
            lease = json.loads(data["leases"].get(key, "{}"))
            w = workers.get(lease.get("session"))
            valid = bool(
                w
                and w["node"] == lease["node"]
                and w["status"] in {"ACTIVE", "DRAINING"}
                and lease["expires_ms"] > now
            )
            if valid:
                w["owned_partitions"] += 1
            admitted = (
                int(data["partition_admitted"].get(key, 0)) if n > 1 else int(meta["admitted"])
            )
            done = (
                int(data["partition_completed"].get(key, 0))
                if n > 1
                else int(meta["succeeded"]) + int(meta["failed"])
            )
            parts.append(
                dict(
                    partition=p,
                    desired=data["desired"].get(key),
                    owner=lease.get("node") if valid else None,
                    session=lease.get("session"),
                    token=lease.get("token"),
                    valid=valid,
                    ttl_seconds=(lease["expires_ms"] - now) / 1000 if valid else None,
                    admitted=admitted,
                    completed=done,
                    outstanding=admitted - done,
                    lag=0,
                    pending=0,
                    handoff=json.loads(data["handoffs"].get(key, "null")),
                )
            )
        frontier = dict(length=0, lag=0, pending=0)
        for key, length, rows in zip(streams, groups[::2], groups[1::2], strict=True):
            is_pages = key == streams[-1]
            group = next(
                row for row in rows if row["name"] == ("parsers" if is_pages else "fetchers")
            )
            lag, pending = group.get("lag"), group["pending"]
            if is_pages:
                pages = dict(
                    length=length,
                    lag=lag,
                    pending=pending,
                    backlog=int(meta["pages_backlog"]),
                    delivery_work=None if lag is None else lag + pending,
                )
            else:
                part = parts[int(key.rsplit(":", 2)[1])]
                for counter in (part, frontier):
                    counter["pending"] += pending
                    counter["lag"] = (
                        counter["lag"] + lag
                        if counter["lag"] is not None and lag is not None
                        else None
                    )
                frontier["length"] += length
        queues = dict(
            frontier=frontier,
            pages=pages,
            current_layer=int(data["layers"].get(str(depth), 0)),
            next_layer=int(data["layers"].get(str(depth + 1), 0)),
        )
        queues.update(
            zip(
                ("frontier_bindings", "parser_bindings", "recovering_frontier", "recovering_pages"),
                values[-4:],
                strict=True,
            )
        )
        if not int(meta.get("automatic_recovery", 0)):
            for key in ("parser_bindings", "recovering_frontier", "recovering_pages"):
                queues[key] = None
        if n == 1:
            queues["frontier_bindings"] = None
        succeeded = int(meta["succeeded"])
        current = None
        if self.previous:
            before, earlier, digest = self.previous
            if now > before and succeeded >= earlier and meta["digest"] == digest:
                current = (succeeded - earlier) * 1000 / (now - before)
        self.previous = now, succeeded, meta["digest"]
        summary = {
            k: int(meta[k])
            for k in ("admitted", "succeeded", "failed", "outstanding", "depth", "duplicates")
        }
        summary.update(
            status=meta["status"],
            sealed=bool(int(meta["sealed"])),
            partition_count=n,
            automatic_recovery=bool(int(meta.get("automatic_recovery", 0))),
            current_pages_s=current,
            generation=int(data["control"].get("generation", 0)),
            member_version=int(data["control"].get("version", 0)),
        )
        # Bounded incremental read. A restarted Observer rebuilds counters from the event log.
        pipe = self.client.pipeline(transaction=False)
        for key, start in self.cursors.items():
            pipe.xrange(prefix + key, min="(" + start, count=EVENT_BATCH)
        batches = pipe.execute()
        caught_up = all(len(batch) < EVENT_BATCH for batch in batches)
        for stream, rows in zip(self.cursors, batches, strict=True):
            for mid, fields in rows:
                e = json.loads(fields["event"])
                e["stream_source"] = stream
                e["event_id"] = mid
                e.setdefault("role", "fetcher")
                self.events.append(e)
                self.cursors[stream] = mid
                if e["kind"] in {"expired", "left"} and e.get("session"):
                    if len(self.departures) >= MAX_SESSIONS:
                        self.departures.pop(next(iter(self.departures)))
                    self.departures[e["session"]] = e["kind"].upper()
                if e["kind"] == "moved":
                    self.handoffs[e["partition"]] = e
                    self.last_handoff = e["wait_ms"] / 1000
                if stream != "recovery_events":
                    continue
                self.counts[e["role"]][e["kind"]] += 1
                identity = (e.get("stream"), e.get("mid"))
                if e["kind"] == "claim":
                    prior = self.claims.get(identity)
                    if not prior and len(self.claims) >= MAX_SESSIONS:
                        self.claims.pop(next(iter(self.claims)))
                    # P4 Parser completions carry the previous session, but no epoch.
                    ambiguous = bool(
                        prior
                        and e["role"] == "parser"
                        and prior[0]["session"] == e["session"]
                        and prior[0].get("from_session") == e.get("from_session")
                    )
                    self.claims[identity] = (e, ambiguous)
                elif e["kind"] == "recovered":
                    claim = self.claims.get(identity)
                    if claim:
                        grant, ambiguous = claim
                        fields = (
                            "role",
                            "task_id",
                            "session",
                            "token" if e["role"] == "fetcher" else "from_session",
                        )
                        if all(k in e and e[k] == grant.get(k) for k in fields):
                            del self.claims[identity]
                            if not ambiguous and e["at_ms"] >= grant["at_ms"]:
                                self.last_latency[e["role"]] = (e["at_ms"] - grant["at_ms"]) / 1000
        # Fetcher membership is keyed by stable node name. A later session replaces the
        # previous row; the earlier terminal membership event remains authoritative.
        for w in workers.values():
            if w["status"] == "UNKNOWN" and w["session"] in self.departures:
                w["status"] = self.departures[w["session"]]
        recovering = {entry.get("partition") for entry, _ in self.claims.values()}
        for row in parts:
            p = row["partition"]
            row["last_handoff"] = self.handoffs.get(p)
            if p in recovering:
                state = "recovering"
            elif row["handoff"] or (row["owner"] and row["owner"] != row["desired"]):
                state = "handoff"
            elif not row["valid"]:
                state = "unassigned"
            elif not row["outstanding"]:
                state = "idle"
            else:
                state = "owned"
            row["state"] = state
        return dict(
            redis=infrastructure,
            summary=summary,
            queues=queues,
            workers=sorted(
                workers.values(), key=lambda w: (w["role"], w["node"] or "", w["session"])
            ),
            partitions=parts,
            events=sorted(self.events, key=lambda e: e["at_ms"], reverse=True),
            ownership=dict(
                counters={k: int(v) for k, v in data["ownership_counters"].items()},
                last_handoff_seconds=self.last_handoff,
            ),
            recovery=dict(
                counters={role: dict(counts) for role, counts in self.counts.items()},
                caught_up=caught_up,
                last_claim_to_completion_seconds=dict(self.last_latency),
            ),
        )
