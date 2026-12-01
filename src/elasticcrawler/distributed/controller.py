"""Run creation, partition coordination, BFS advancement and post-run evidence."""

import hashlib
import json
import time
from collections import Counter
from pathlib import Path

from .ownership import Ownership
from .storage import Storage
from .streams import Streams


def digest(config: dict) -> str:
    return hashlib.sha256(
        json.dumps(config, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _init_streams(streams: Streams, config: dict, fingerprint: str) -> None:
    streams.init(
        fingerprint,
        allowed_hosts=config["hosts"],
        max_depth=config["max_depth"],
        max_pages=config["max_pages"],
        per_host_pages=config["per_host_pages"],
        max_url_length=config["max_url_length"],
        partition_count=config.get("partition_count", 1),
        automatic_recovery=config.get("automatic_recovery", False),
    )
    if config.get("partition_count", 1) > 1:
        Ownership(streams).setup(
            **{
                name: config[name]
                for name in (
                    "partition_count",
                    "virtual_nodes",
                    "member_ttl_ms",
                    "lease_ttl_ms",
                    "drain_ms",
                )
            }
        )


def initialize(db: Storage, streams: Streams, run_id: str, config: dict, revision: str) -> None:
    fingerprint = digest(config)
    run = db.create_run(run_id, config["seeds"], config, fingerprint, revision)
    if run["status"] == "initializing":
        _init_streams(streams, config, fingerprint)
    snapshot = streams.snapshot()
    if snapshot["digest"] != fingerprint:
        raise ValueError("Redis and PostgreSQL run configurations differ")
    if snapshot["status"] != "running":
        # Recover a lost SQL acknowledgement after a Redis close or cancellation.
        db.set_status(run_id, snapshot["status"])
        return
    if run["status"] == "running":
        streams.check(fingerprint)
        return
    if run["status"] != "initializing":
        raise ValueError("terminal SQL run has live Redis state")
    if not snapshot["sealed"]:
        streams.admit(config["seeds"], source_url="", depth=0)
        streams.seal()
    db.set_status(run_id, "running")


def cancel_run(db: Storage, streams: Streams, run: dict) -> str:
    if run["status"] == "initializing":
        _init_streams(streams, run["config"], run["config_digest"])
    # Redis serializes cancellation with closure and admission. Record the winner.
    status = streams.abort("cancelled")
    db.set_status(run["run_id"], status)
    return status


def inspect_outbox(db: Storage, streams: Streams, cursor: str, ttl_ms: int) -> str:
    tasks = db.stale_outbox(streams.run_id, cursor, ttl_ms)
    for task in tasks:
        if not streams._apply("outbox_path", task):
            # Publication may have committed since the SQL scan. Only an intent
            # still unpublished on re-read is inconsistent with the missing path.
            committed = db.lookup(streams.run_id, task)
            if committed and not committed.published:
                streams.client.hset(streams.prefix + ":diagnostics", "orphan_outbox", task)
                db.set_status(streams.run_id, streams.abort("error"))
                raise RuntimeError(f"unpublished outbox {task} has no recoverable Pages delivery")
    return tasks[-1] if len(tasks) == 32 else ""


def wait_run(db: Storage, streams: Streams, run_id: str, directory: Path, interval: float) -> str:
    directory.mkdir(parents=True, exist_ok=True)
    run = db.get_run(run_id)
    if not run:
        raise ValueError("unknown run")
    if run["status"] == "initializing":
        raise ValueError("repeat run-create to finish initialization")
    client = streams.client
    ownership = Ownership(streams) if run["config"].get("partition_count", 1) > 1 else None
    recovery = run["config"].get("automatic_recovery", False)
    if recovery:
        from .parser_recovery import ParserRecovery

        parsers = ParserRecovery(streams)
    cursor = ""
    with (directory / "progress.jsonl").open("a", encoding="utf-8", buffering=1) as log:
        report_at = 0.0
        while True:
            if ownership and streams.status() == "running":
                ownership.coordinate()
                if recovery and time.monotonic() >= report_at:
                    parsers.expire()
                    cursor = inspect_outbox(db, streams, cursor, run["config"]["member_ttl_ms"])
            # Between evidence samples Lua only needs the global counters. The
            # authoritative layer/close transition checks the streams itself.
            if ownership and time.monotonic() < report_at:
                status_raw, sealed, remaining, successes, failures, admitted = client.hmget(
                    streams.meta,
                    ["status", "sealed", "outstanding", "succeeded", "failed", "admitted"],
                )
                snap = dict(
                    status=status_raw.decode(),
                    sealed=bool(int(sealed)),
                    outstanding=int(remaining),
                    succeeded=int(successes),
                    failed=int(failures),
                    admitted=int(admitted),
                )
            else:
                snap = streams.snapshot()
            if snap["status"] == "running":
                pending = db.pending_count(run_id)
                # Once input is sealed, outstanding zero is stable. Validate the other
                # store before allowing Redis to close admission under its own atomic check.
                allow_close = snap["sealed"] and snap["outstanding"] == 0
                if allow_close:
                    stats = db.stats(run_id)
                    if (
                        stats["pages"] != snap["succeeded"]
                        or stats["failures"] != snap["failed"]
                        or stats["outbox"] != snap["admitted"]
                        or stats["outbox_pending"]
                        or pending
                    ):
                        db.set_status(run_id, streams.abort("error"))
                        raise RuntimeError(
                            "terminal SQL results/outbox disagree with Redis accounting"
                        )
                status = streams.advance(pending, allow_close=allow_close)
            else:
                status = snap["status"]
            if time.monotonic() >= report_at or status != "running":
                if ownership:
                    snap = streams.snapshot()
                    control = ownership.snapshot(include_events=False)
                    snap["generation"] = control["generation"]
                    snap["active_members"] = control["active_members"]
                    if recovery:
                        sessions = [
                            json.loads(v) for v in client.hvals(streams.prefix + ":parser_sessions")
                        ]
                        snap["redis_time_ms"] = control["now_ms"]
                        snap["active_parsers"] = sum(
                            s["status"] == "ACTIVE" and s["expires_ms"] > control["now_ms"]
                            for s in sessions
                        )
                        snap["outbox_pending"] = db.pending_count(run_id)
                        snap["waiting_for"] = [
                            role
                            for role, count in (
                                ("fetcher", snap["active_members"]),
                                ("parser", snap["active_parsers"]),
                            )
                            if not count and snap["outstanding"] and status == "running"
                        ]
                    # The final state export retains the full per-stream detail.
                    snap.pop("streams", None)
                    snap.pop("partitions", None)
                row = {
                    "run_id": run_id,
                    "time": time.time(),
                    **snap,
                    "status": status,
                    "redis_used_memory": client.info("memory")["used_memory"],
                }
                log.write(json.dumps(row, separators=(",", ":")) + "\n")
                print(
                    json.dumps(
                        {
                            k: row[k]
                            for k in (
                                "status",
                                "depth",
                                "admitted",
                                "succeeded",
                                "failed",
                                "outstanding",
                                "pages_backlog",
                            )
                        }
                    ),
                    flush=True,
                )
                report_at = time.monotonic() + 2
            if status != "running":
                db.set_status(run_id, status)
                return status
            time.sleep(interval)


def export_run(db: Storage, streams: Streams, run_id: str, directory: Path) -> dict:
    run = db.get_run(run_id)
    if not run or run["status"] in {"running", "initializing"}:
        raise ValueError("export requires a terminal run")
    directory.mkdir(parents=True, exist_ok=True)
    client = streams.client
    prefix = streams.prefix
    nodes = {
        key.decode(): json.loads(value)
        for key, value in client.hgetall(prefix + ":workers").items()
    }
    snap = streams.snapshot()
    if snap["status"] != run["status"] or snap["digest"] != run["config_digest"]:
        raise ValueError("Redis and SQL terminal run identity or state differ")
    sql = db.stats(run_id)
    state = {"redis": snap, "postgres": sql, "workers": nodes}
    if run["config"].get("partition_count", 1) > 1:
        state["ownership"] = Ownership(streams).snapshot()
    if run["config"].get("automatic_recovery"):
        state["parser_sessions"] = {
            k.decode(): json.loads(v)
            for k, v in client.hgetall(prefix + ":parser_sessions").items()
        }
        state["recovery_events"] = [
            json.loads(fields[b"event"]) for _, fields in client.xrange(prefix + ":recovery_events")
        ]
        state["diagnostics"] = {
            k.decode(): v.decode() for k, v in client.hgetall(prefix + ":diagnostics").items()
        }
    fetchers = [n for n in nodes.values() if n["role"] == "fetcher"]
    # Node totals cover only reported HTTP activity. If a process was lost its
    # final incomplete interval cannot be reconstructed from unique database rows.
    complete_metrics = (
        bool(fetchers)
        and all(n["status"] == "stopped" for n in fetchers)
        and sql["fetcher_tasks"].keys() <= nodes.keys()
    )
    http = {
        field: sum(n[field] for n in fetchers)
        if complete_metrics and all(field in n for n in fetchers)
        else None
        for field in (
            "http_requests",
            "robots_requests",
            "page_requests",
            "redirect_requests",
            "retries",
            "retry_requests",
            "failed_requests",
            "successful_html_responses",
            "initial_page_gets",
        )
    }
    successful_urls = client.scard(prefix + ":http:effective")
    peaks = Counter()
    progress = directory / "progress.jsonl"
    if progress.exists():
        with progress.open(encoding="utf-8") as log:
            for line in log:
                point = json.loads(line)
                if point.get("run_id", run_id) != run_id:
                    raise ValueError("progress log belongs to another run")
                for field in (
                    "redis_used_memory",
                    "frontier_pending",
                    "pages_pending",
                    "pages_backlog",
                ):
                    peaks[field] = max(peaks[field], point[field])
    elapsed = (run["finished_at"] - run["started_at"]).total_seconds()
    all_workers_stopped = bool(nodes) and all(n["status"] == "stopped" for n in nodes.values())
    metrics = {
        "run_id": run_id,
        "status": run["status"],
        "elapsed_seconds": elapsed,
        "succeeded": sql["pages"],
        "failed": sql["failures"],
        "edges": sql["edges"],
        "pages_per_second": sql["pages"] / elapsed if elapsed else None,
        "duplicate_discoveries": snap["duplicates"],
        "http_metrics_complete": complete_metrics,
        **http,
        "duplicate_html_responses": http["successful_html_responses"] - successful_urls
        if http["successful_html_responses"] is not None
        else None,
        "duplicate_fetches": http["initial_page_gets"] - client.scard(prefix + ":http:requested")
        if http["initial_page_gets"] is not None
        else None,
        "worker_deliveries": sum(n["deliveries"] for n in nodes.values())
        if all_workers_stopped
        else None,
        "worker_replays": sum(n["replays"] for n in nodes.values())
        if all_workers_stopped
        else None,
        "sampled_peaks": dict(peaks),
        "fetcher_tasks": sql["fetcher_tasks"],
        "parser_tasks": sql["parser_tasks"],
        "outstanding": snap["outstanding"],
        "outbox_pending": sql["outbox_pending"],
        "redis_used_memory": client.info("memory")["used_memory"],
        "database_bytes": sql["database_bytes"],
    }
    state_json = json.dumps(state, indent=2)
    metrics_json = json.dumps(metrics, indent=2)
    db.export(run_id, directory)
    (directory / "distributed-state.json").write_text(state_json + "\n", encoding="utf-8")
    (directory / "metrics.json").write_text(metrics_json + "\n", encoding="utf-8")
    return metrics
