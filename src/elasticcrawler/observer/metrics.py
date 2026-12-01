"""Prometheus view of one cached run. Scraping never contacts a business store."""

from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily

STATUSES = (
    "initializing",
    "running",
    "completed",
    "completed_with_failures",
    "limited",
    "cancelled",
    "error",
)
ROLES = ("fetcher", "parser")
MEMBER_STATES = ("active", "draining", "expired", "left", "inactive", "unknown")
LEASE_EVENTS = ("acquired", "renewed", "released", "plan", "moved", "expired", "acquire_failed")
RECOVERY_EVENTS = {
    "fetcher": ("claim", "recovered", "backpressure_pause", "backpressure_resume"),
    "parser": ("claim", "recovered", "expired", "denied"),
}


class SnapshotMetrics:
    def __init__(self, snapshot: dict):
        self.snapshot = snapshot

    def collect(self):
        s = self.snapshot
        sources = s["sources"]
        run = str(s.get("run_id") or "")
        families = {}

        def emit(name, help_text, value, *, counter=False, scoped=True, **labels):
            if not isinstance(value, (int, float)) or (scoped and not run):
                return
            if scoped:
                labels = {"run_id": run, **labels}
            if name not in families:
                cls = CounterMetricFamily if counter else GaugeMetricFamily
                families[name] = cls("elasticcrawler_" + name, help_text, labels=list(labels))
            families[name].add_metric([str(v) for v in labels.values()], value)

        for source in ("redis", "postgres", "simweb"):
            info = sources.get(source, {})
            emit(
                "source_up",
                "Collector reached this source, even when the selected run was absent.",
                info.get("state") in ("ok", "absent"),
                scoped=False,
                source=source,
            )
            for state in ("ok", "stale", "unavailable", "disabled", "absent"):
                emit(
                    "source_state",
                    "One-hot state of the source sample.",
                    info.get("state") == state,
                    scoped=False,
                    source=source,
                    state=state,
                )
            emit(
                "source_last_success_timestamp_seconds",
                "Unix time of last successful sample.",
                info.get("sampled_at") if info.get("state") != "disabled" else None,
                scoped=False,
                source=source,
            )
            emit(
                "source_collection_seconds",
                "Duration of the latest collection attempt.",
                info.get("duration_seconds"),
                scoped=False,
                source=source,
            )
            emit(
                "source_collection_errors",
                "Failed attempts since Observer startup.",
                info.get("failures"),
                counter=True,
                scoped=False,
                source=source,
            )

        if sources.get("redis", {}).get("state") in ("ok", "absent"):
            redis = s.get("redis", {})
            for name, field, help_text in (
                (
                    "redis_used_memory_bytes",
                    "used_memory",
                    "Redis allocator memory across the instance.",
                ),
                (
                    "redis_connected_clients",
                    "connected_clients",
                    "Connected clients across the Redis instance.",
                ),
                (
                    "redis_commands",
                    "total_commands_processed",
                    "Commands processed by this Redis server.",
                ),
            ):
                emit(
                    name,
                    help_text,
                    redis.get(field),
                    counter=field == "total_commands_processed",
                    scoped=False,
                )
            for field in ("sys", "user"):
                emit(
                    "redis_cpu_seconds",
                    "CPU seconds consumed by the Redis server.",
                    redis.get("used_cpu_" + field),
                    counter=True,
                    scoped=False,
                    mode=field,
                )
        if sources.get("redis", {}).get("state") == "ok":
            summary, queues = s.get("summary", {}), s.get("queues", {})
            if summary.get("status") in STATUSES:
                for status in STATUSES:
                    emit(
                        "run_status",
                        "One-hot authoritative Redis run status.",
                        int(summary["status"] == status),
                        status=status,
                    )
            for field in ("admitted", "succeeded", "failed"):
                emit(
                    "run_" + field + "_tasks",
                    "Cumulative logical tasks in this run, from Redis.",
                    summary.get(field),
                    counter=True,
                )
            for name, field, description in (
                ("run_outstanding_tasks", "outstanding", "Admitted logical tasks still owed."),
                ("run_bfs_depth", "depth", "Current global BFS layer."),
                ("run_sealed", "sealed", "External seed admission has closed."),
                (
                    "configured_partitions",
                    "partition_count",
                    "Fixed partition count in the run configuration.",
                ),
                ("assignment_generation", "generation", "Current desired assignment generation."),
                ("membership_version", "member_version", "Current Fetcher membership version."),
            ):
                emit(name, description, summary.get(field))
            if sources.get("postgres", {}).get("state") == "ok":
                emit(
                    "run_elapsed_seconds",
                    "Elapsed time from run creation.",
                    summary.get("elapsed_seconds"),
                )
            emit(
                "duplicate_discoveries",
                "Redis deduplicated URL admission attempts.",
                summary.get("duplicates"),
                counter=True,
            )
            for bound in ("high", "low"):
                emit(
                    "pages_watermark_tasks",
                    "Configured Pages backlog watermark.",
                    summary.get(bound + "_water"),
                    bound=bound,
                )
            for stage in ("frontier", "pages"):
                queue = queues.get(stage, {})
                for name, key, desc in (
                    (
                        "stream_entries",
                        "length",
                        "Retained stream entries including acknowledged history.",
                    ),
                    ("stream_lag", "lag", "Entries not yet delivered to the group."),
                    (
                        "stream_pending",
                        "pending",
                        "Delivered entries still in the pending entries list.",
                    ),
                ):
                    emit(name, desc, queue.get(key), stage=stage)
                binding = "frontier_bindings" if stage == "frontier" else "parser_bindings"
                emit(
                    "delivery_bindings",
                    "Unfinished authoritative delivery bindings.",
                    queues.get(binding),
                    stage=stage,
                )
                emit(
                    "recovering_tasks",
                    "Currently tracked reclaimed tasks.",
                    queues.get("recovering_" + stage),
                    stage=stage,
                )
            pages = queues.get("pages", {})
            if pages.get("lag") is not None and pages.get("pending") is not None:
                emit(
                    "pages_delivery_work",
                    "Pages group lag plus PEL from the same group reading.",
                    pages["lag"] + pages["pending"],
                )
            emit(
                "pages_backlog",
                "Published Pages awaiting a terminal transition in Redis.",
                pages.get("backlog"),
            )
            for layer in ("current", "next"):
                emit(
                    "bfs_layer_tasks",
                    "Outstanding tasks in the current or next BFS layer.",
                    queues.get(layer + "_layer"),
                    layer=layer,
                )
            partitions = s.get("partitions") or []
            partitioned = summary.get("partition_count", 1) > 1
            automatic = summary.get("automatic_recovery", False)
            if partitions and partitioned:
                emit(
                    "valid_leases",
                    "Partitions with an effective lease at Redis time.",
                    sum(bool(p["valid"]) for p in partitions),
                )
                emit(
                    "unleased_partitions",
                    "Partitions with no effective lease.",
                    sum(not p["valid"] for p in partitions),
                )
                emit(
                    "handoff_partitions",
                    "Desired owner differs from effective owner.",
                    sum(
                        p.get("desired") != (p.get("owner") if p["valid"] else None)
                        for p in partitions
                    ),
                )
            for p in partitions:
                label = p["partition"]
                for field in ("admitted", "completed", "outstanding", "lag", "pending"):
                    emit(
                        "partition_tasks",
                        "Partition task or group count by class.",
                        p.get(field),
                        partition=label,
                        state=field,
                    )
                emit(
                    "lease_ttl_seconds",
                    "Effective lease duration remaining at Redis TIME.",
                    p.get("ttl_seconds") if p["valid"] else None,
                    partition=label,
                )
            ownership = s.get("ownership") or {}
            if partitioned and "counters" in ownership:
                counters = ownership["counters"]
                for event in LEASE_EVENTS:
                    emit(
                        "ownership_events",
                        "Authoritative cumulative ownership events.",
                        counters.get(event, 0),
                        counter=True,
                        kind=event,
                    )
                denied = sum(v for k, v in counters.items() if k.startswith("rejected_"))
                emit(
                    "fetcher_denials",
                    "Rejected Fetcher authority operations.",
                    denied,
                    counter=True,
                )
            emit(
                "last_handoff_seconds",
                "Duration of the latest observed partition handoff.",
                ownership.get("last_handoff_seconds"),
            )
            recovery = s.get("recovery", {})
            emit(
                "recovery_history_caught_up",
                "Observer reached the head of the recovery event stream.",
                recovery.get("caught_up") if automatic else None,
            )
            for role in ROLES:
                if not partitioned or (role == "parser" and not automatic):
                    continue
                records = [w for w in s.get("workers", []) if w["role"] == role]
                for state in MEMBER_STATES:
                    emit(
                        "worker_members",
                        "Sessions by Redis authority state.",
                        sum(str(w["status"]).lower() == state for w in records),
                        role=role,
                        state=state,
                    )
                # Rank is bounded and deliberately identifies load distribution, not a session.
                active = sorted(
                    (
                        w
                        for w in records
                        if str(w["status"]).lower() in ("active", "draining")
                        and w.get("metrics", {}).get("completed") is not None
                    ),
                    key=lambda w: (-w["metrics"]["completed"], w["node"]),
                )
                for rank, worker in enumerate(active[:16], start=1):
                    checkpoint = worker["metrics"]
                    for metric, field, help_text in (
                        (
                            "worker_completed_tasks",
                            "completed",
                            "Last checkpoint of a live Worker, ranked by completed work.",
                        ),
                        (
                            "worker_deliveries",
                            "deliveries",
                            "Last checkpoint of message deliveries.",
                        ),
                        ("worker_replays", "replays", "Last checkpoint of message replays."),
                        (
                            "worker_peak_rss_bytes",
                            "peak_parent_rss_bytes",
                            "Peak sampled parent-process RSS.",
                        ),
                        (
                            "worker_peak_buffer_bytes",
                            "peak_batch_body_bytes",
                            "Peak sampled batch of raw response bodies.",
                        ),
                        (
                            "worker_peak_batch",
                            "peak_batch",
                            "Peak local message batch or in-flight count.",
                        ),
                        (
                            "worker_last_sample_timestamp_seconds",
                            "sampled_at",
                            "Unix time of the last Worker checkpoint.",
                        ),
                        (
                            "worker_http_requests",
                            "http_requests",
                            "HTTP requests at last Fetcher checkpoint.",
                        ),
                        ("worker_retries", "retries", "HTTP retries at last Fetcher checkpoint."),
                        (
                            "worker_rss_bytes",
                            "rss_bytes",
                            "Sampled parent-process resident memory.",
                        ),
                        (
                            "worker_in_flight",
                            "in_flight",
                            "Locally in-flight tasks at the last checkpoint.",
                        ),
                        (
                            "worker_buffer_bytes",
                            "batch_body_bytes",
                            "Raw batch bodies retained at the last checkpoint.",
                        ),
                    ):
                        emit(metric, help_text, checkpoint.get(field), role=role, rank=rank)
                    emit(
                        "worker_owned_partitions",
                        "Effective leases held by this ranked Worker.",
                        worker.get("owned_partitions"),
                        role=role,
                        rank=rank,
                    )
                    for stage, total, calls in (
                        ("http", "http_seconds", "http_requests"),
                        ("parse", "parse_seconds", "parse_calls"),
                    ):
                        if checkpoint.get(calls) and checkpoint.get(total) is not None:
                            emit(
                                "worker_mean_duration_seconds",
                                "Cumulative mean duration from a live process checkpoint.",
                                checkpoint[total] / checkpoint[calls],
                                role=role,
                                rank=rank,
                                stage=stage,
                            )
                if automatic and recovery.get("caught_up"):
                    counts = recovery.get("counters", {}).get(role, {})
                    for event in RECOVERY_EVENTS[role]:
                        emit(
                            "recovery_events",
                            "Run-scoped Redis recovery events by worker role and kind.",
                            counts.get(event, 0),
                            counter=True,
                            role=role,
                            kind=event,
                        )
                emit(
                    "last_reclaim_to_completion_seconds",
                    "Latest matched claim to reliable recovery completion.",
                    recovery.get("last_claim_to_completion_seconds", {}).get(role),
                    role=role,
                )

        if sources.get("postgres", {}).get("state") == "ok":
            sql = s.get("postgres", {})
            for name, key, desc in (
                ("outbox_pending", "outbox_pending", "Unpublished SQL intents for this run."),
                (
                    "outbox_published",
                    "outbox_published",
                    "Published SQL intents reported by a result census.",
                ),
                (
                    "outbox_oldest_seconds",
                    "oldest_outbox_seconds",
                    "Age of the oldest unpublished intent.",
                ),
                ("sql_pages", "pages", "Persisted pages from a low-frequency or final census."),
                ("sql_edges", "edges", "Persisted edges from a low-frequency or final census."),
                ("sql_failures", "failures", "Persisted failures from a result census."),
                (
                    "sql_mean_parse_seconds",
                    "mean_parse_seconds",
                    "Mean parser duration across the reported SQL pages.",
                ),
                (
                    "sql_mean_fetch_seconds",
                    "mean_fetch_seconds",
                    "Mean fetch duration across the reported SQL pages.",
                ),
            ):
                emit(name, desc, sql.get(key))
        if sources.get("postgres", {}).get("state") in ("ok", "absent"):
            sql = s.get("postgres", {})
            emit(
                "postgres_database_bytes",
                "Total connected database size.",
                sql.get("database_bytes"),
                scoped=False,
            )
            emit(
                "postgres_connections",
                "Connections to the database.",
                sql.get("connections"),
                scoped=False,
            )
        if sources.get("simweb", {}).get("state") == "ok":
            wire = s.get("simweb", {})
            if wire.get("run_id") == run:
                for kind in ("page", "robots", "retry", "redirect"):
                    emit(
                        "simweb_requests",
                        "Requests observed at the receiver by class (classes may overlap).",
                        wire.get(kind + "_requests"),
                        counter=True,
                        kind=kind,
                    )
                emit(
                    "simweb_duplicate_page_requests",
                    "Repeat physical page GETs observed at SimWeb.",
                    wire.get("duplicate_page_requests"),
                    counter=True,
                )
                emit(
                    "simweb_unique_page_urls",
                    "Unique logical targets seen by the HTTP receiver.",
                    wire.get("unique_page_urls"),
                )
        yield from families.values()


def render(snapshot: dict) -> bytes:
    registry = CollectorRegistry()
    registry.register(SnapshotMetrics(snapshot))
    return generate_latest(registry)
