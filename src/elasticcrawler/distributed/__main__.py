"""Control local Redis Streams crawls and inspect live partition authority."""

import argparse
import asyncio
import json
import math
import os
import socket
import tomllib
from pathlib import Path

from redis import Redis

from ..fetch import FetchOptions
from ..urls import in_scope, normalize_url
from .controller import cancel_run, digest, export_run, initialize, wait_run
from .ownership import Ownership
from .partition_worker import default_node_id, partition_worker
from .storage import Storage
from .streams import Streams
from .workers import fetch_worker, parse_worker


def main(argv: list[str] | None = None) -> int:
    cli = argparse.ArgumentParser(prog="elasticcrawler distributed")
    sub = cli.add_subparsers(dest="command", required=True)
    sub.add_parser("migrate", help="apply versioned PostgreSQL migrations")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--run-id", default=os.environ.get("EC_RUN_ID"), help="explicit run or EC_RUN_ID"
    )
    create = sub.add_parser("run-create", parents=[common])
    create.add_argument("--profile", type=Path, default=Path("configs/small.toml"))
    create.add_argument("--seed", action="append")
    create.add_argument("--revision", required=True, help="git SHA used to build the worker images")
    create.add_argument("--parser-mode", choices=["thread", "process"], default="thread")
    create.add_argument("--parser-workers", type=int, default=4)
    create.add_argument("--prefetch", type=int, default=8)
    create.add_argument(
        "--demo-parser-delay-ms",
        type=int,
        default=0,
        help="experiment only: delay each delivered Parser batch, keeping heartbeats active",
    )
    create.add_argument("--concurrency", type=int, default=8)
    create.add_argument("--per-host", type=int, default=2)
    create.add_argument("--rate", type=float, default=30)
    create.add_argument("--timeout", type=float, default=5)
    create.add_argument("--retries", type=int, default=2)
    create.add_argument("--max-depth", type=int, default=200000)
    create.add_argument("--max-pages", type=int, default=200000)
    create.add_argument("--per-host-pages", type=int, default=200000)
    create.add_argument("--max-url-length", type=int, default=4096)
    create.add_argument("--high-water", type=int, default=256)
    create.add_argument("--low-water", type=int, default=128)
    create.add_argument("--local-faults", action="store_true")
    create.add_argument(
        "--automatic-recovery",
        action="store_true",
        help="enable fenced Worker recovery for this partitioned run",
    )
    create.add_argument("--partitions", type=int, choices=(1, 64), default=64)
    create.add_argument("--virtual-nodes", type=int, default=128)
    create.add_argument("--heartbeat-ms", type=int, default=2000)
    create.add_argument("--member-ttl-ms", type=int, default=10000)
    create.add_argument("--lease-ttl-ms", type=int, default=15000)
    create.add_argument("--renew-ms", type=int, default=3000)
    create.add_argument("--drain-ms", type=int, default=10000)
    for role in ["fetch-worker", "parse-worker"]:
        worker = sub.add_parser(role, parents=[common])
        worker.add_argument("--node-id", default=os.environ.get("EC_NODE_ID"))
        worker.add_argument(
            "--claim-stopped-consumer",
            help="explicit operator assertion that the named old process has stopped",
        )
    sub.add_parser("run-status", parents=[common])
    for name in ("members", "partitions", "leases", "rebalance-status"):
        sub.add_parser(name, parents=[common])
    sub.add_parser("run-cancel", parents=[common])
    wait = sub.add_parser("run-wait", aliases=["coordinator"], parents=[common])
    wait.add_argument("--interval", type=float, default=0.25)
    for proc in [wait, sub.add_parser("export-run", parents=[common])]:
        proc.add_argument(
            "--output", type=Path, help="local evidence directory; default artifacts/runs/<run_id>"
        )
    args = cli.parse_args(argv)
    if args.command != "migrate" and not args.run_id:
        cli.error("--run-id or EC_RUN_ID is required")
    if args.command == "migrate":
        with Storage() as db:
            db.migrate()
        print("PostgreSQL migrations applied")
        return 0
    with Redis.from_url(
        os.environ.get("EC_REDIS_URL", "redis://redis:6379/0"), protocol=2
    ) as redis:
        streams = Streams(redis, args.run_id)
        with Storage() as db:
            if args.command == "run-create":
                with args.profile.open("rb") as f:
                    profile = tomllib.load(f)
                sites = profile["sites"]
                if type(sites) is not int or not 1 <= sites <= 200:
                    cli.error("use 1 to 200 virtual sites on the Compose network")
                hosts = [f"site-{i:03}.sim" for i in range(1, sites + 1)]
                seeds = list(
                    dict.fromkeys(
                        normalize_url(u) for u in args.seed or ["http://site-001.sim/p/0"]
                    )
                )
                if any(not in_scope(u, hosts) or len(u) > args.max_url_length for u in seeds):
                    cli.error("seed outside configured scope or URL length limit")
                if (
                    min(args.max_pages, args.per_host_pages, args.parser_workers, args.prefetch) < 1
                    or args.max_depth < 0
                    or not 0 <= args.low_water < args.high_water
                ):
                    cli.error("invalid run limits")
                network = dict(
                    concurrency=args.concurrency,
                    per_host=args.per_host,
                    rate=args.rate,
                    timeout=args.timeout,
                    retries=args.retries,
                    fault_mode=args.local_faults,
                    max_url_length=args.max_url_length,
                )
                FetchOptions(frozenset(hosts), "127.0.0.1", **network)
                if args.automatic_recovery and args.partitions == 1:
                    cli.error("automatic recovery requires a partitioned run")
                if args.automatic_recovery and args.prefetch > 4096:
                    cli.error("automatic recovery supports a maximum Parser prefetch of 4096")
                if args.demo_parser_delay_ms and (
                    not args.automatic_recovery or not 0 < args.demo_parser_delay_ms <= 30000
                ):
                    cli.error("demo parser delay requires automatic recovery and 1–30000 ms")
                config = {
                    "schema_version": 1,
                    "profile": profile,
                    "seeds": seeds,
                    "hosts": hosts,
                    "network": network,
                    **{
                        k: getattr(args, k)
                        for k in (
                            "parser_mode",
                            "parser_workers",
                            "prefetch",
                            "max_depth",
                            "max_pages",
                            "per_host_pages",
                            "max_url_length",
                            "high_water",
                            "low_water",
                        )
                    },
                }
                if args.partitions > 1:
                    if args.demo_parser_delay_ms:
                        config["demo_parser_delay_ms"] = args.demo_parser_delay_ms
                    if args.automatic_recovery:
                        config["automatic_recovery"] = True
                        network["observe_requests"] = True
                    if (
                        not 1 <= args.virtual_nodes <= 4096
                        or not 0 < args.heartbeat_ms < args.member_ttl_ms
                        or not 0 < args.renew_ms < args.lease_ttl_ms
                        or args.drain_ms < 1
                    ):
                        cli.error("invalid virtual-node count or membership and lease intervals")
                    config.update(
                        schema_version=2,
                        partition_count=args.partitions,
                        partition_algorithm="sha256-64be-v1",
                        **{
                            k: getattr(args, k)
                            for k in (
                                "virtual_nodes",
                                "heartbeat_ms",
                                "member_ttl_ms",
                                "lease_ttl_ms",
                                "renew_ms",
                                "drain_ms",
                            )
                        },
                    )
                initialize(db, streams, args.run_id, config, args.revision)
                print(json.dumps({"run_id": args.run_id, "digest": digest(config)}))
                return 0
            run = db.get_run(args.run_id)
            if not run:
                cli.error("unknown run")
            config = run["config"]
            fingerprint = digest(config)
            if fingerprint != run["config_digest"]:
                cli.error("stored configuration digest mismatch")
            partitioned = config.get("partition_count", 1) > 1
            if args.command in {"members", "partitions", "leases", "rebalance-status"}:
                if not partitioned:
                    cli.error("partition authority is available on partitioned runs")
                view = Ownership(streams).snapshot(
                    include_events=args.command == "rebalance-status"
                )
                fields = {
                    "members": ("active_members", "members"),
                    "leases": ("leases",),
                    "partitions": ("desired", "leases"),
                    "rebalance-status": ("counters", "events"),
                }[args.command]
                data = {k: view[k] for k in ("generation", "now_ms", *fields)}
                if args.command == "partitions":
                    data["partitions"] = streams.snapshot()["partitions"]
                print(json.dumps(data, indent=2))
                return 0
            if args.command in ("fetch-worker", "parse-worker"):
                if run["status"] != "running":
                    cli.error("worker requires a running SQL run")
                streams.check(fingerprint)
                if args.command == "fetch-worker":
                    network = FetchOptions(
                        frozenset(config["hosts"]),
                        socket.gethostbyname("simweb"),
                        **config["network"],
                    )
                    worker = partition_worker if partitioned else fetch_worker
                    extra = (
                        {
                            "node_id": args.node_id or default_node_id(),
                            "heartbeat_ms": config["heartbeat_ms"],
                            "renew_ms": config["renew_ms"],
                            "automatic_recovery": config.get("automatic_recovery", False),
                        }
                        if partitioned
                        else {}
                    )
                    asyncio.run(
                        worker(
                            streams,
                            fingerprint,
                            network,
                            high_water=config["high_water"],
                            low_water=config["low_water"],
                            old_consumer=args.claim_stopped_consumer,
                            **extra,
                        )
                    )
                else:
                    asyncio.run(
                        parse_worker(
                            streams,
                            db,
                            fingerprint,
                            mode=config["parser_mode"],
                            workers=config["parser_workers"],
                            prefetch=config["prefetch"],
                            old_consumer=args.claim_stopped_consumer,
                            **(
                                {
                                    "automatic_recovery": True,
                                    "node_id": args.node_id or default_node_id(),
                                    "heartbeat_ms": config["heartbeat_ms"],
                                    "member_ttl_ms": config["member_ttl_ms"],
                                    "drain_ms": config["drain_ms"],
                                    "demo_delay_ms": config.get("demo_parser_delay_ms", 0),
                                }
                                if config.get("automatic_recovery")
                                else {}
                            ),
                        )
                    )
                return 0
            if args.command == "run-status":
                print(
                    json.dumps(
                        {"redis": streams.snapshot(), "postgres": db.stats(args.run_id)},
                        indent=2,
                        default=str,
                    )
                )
                return 0
            if args.command == "run-cancel":
                print(json.dumps({"run_id": args.run_id, "status": cancel_run(db, streams, run)}))
                return 0
            output = args.output or Path("artifacts/runs") / args.run_id
            if args.command in {"run-wait", "coordinator"}:
                if not math.isfinite(args.interval) or args.interval <= 0:
                    cli.error("poll interval must be finite and positive")
                return (
                    0
                    if wait_run(db, streams, args.run_id, output, args.interval) == "completed"
                    else 1
                )
            print(json.dumps(export_run(db, streams, args.run_id, output), indent=2))
            return 0


if __name__ == "__main__":
    raise SystemExit(main())
