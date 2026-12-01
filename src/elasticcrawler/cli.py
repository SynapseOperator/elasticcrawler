"""Command-line entry points for one local crawl and independent scoring."""

import argparse
import asyncio
import json
import socket
import sys
import tomllib
import uuid
from pathlib import Path

from .reconcile import reconcile


def main() -> int:
    if sys.argv[1:2] == ["distributed"]:
        from .distributed.__main__ import main as distributed

        return distributed(sys.argv[2:])
    parser = argparse.ArgumentParser(prog="elasticcrawler")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("distributed", help="manage Redis/SQL runs and workers")
    job = commands.add_parser("crawl", help="discover pages on the self-hosted SimWeb endpoint")
    job.add_argument("--seed", action="append", help="repeat to add another seed")
    job.add_argument(
        "--profile",
        type=Path,
        default=Path("configs/small.toml"),
        help="use only the virtual site count to define allowed hostnames",
    )
    job.add_argument(
        "--allow-host", action="append", help="override the profile's allowlist; repeat as needed"
    )
    transport = job.add_mutually_exclusive_group()
    transport.add_argument(
        "--endpoint-port", type=int, help="connect only to this loopback port (default 8080)"
    )
    transport.add_argument(
        "--compose", action="store_true", help="use the local Compose simweb service on port 80"
    )
    job.add_argument("--concurrency", type=int, default=16)
    job.add_argument("--per-host", type=int, default=4)
    job.add_argument("--rate", type=float, default=50, help="request starts per second per host")
    job.add_argument("--timeout", type=float, default=5)
    job.add_argument("--retries", type=int, default=2)
    job.add_argument("--backoff", type=float, default=0.05)
    job.add_argument("--max-bytes", type=int, default=2_097_152)
    job.add_argument("--max-redirects", type=int, default=5)
    job.add_argument("--max-url-length", type=int, default=4096)
    job.add_argument(
        "--local-faults", action="store_true", help="allow explicit /fault/ fixtures on SimWeb"
    )
    job.add_argument("--parser-mode", choices=("thread", "process"), default="thread")
    job.add_argument("--parser-workers", type=int, default=4)
    job.add_argument("--parse-buffer", type=int, default=8)
    job.add_argument("--max-depth", type=int, default=200000)
    job.add_argument("--max-pages", type=int, default=200000)
    job.add_argument("--per-host-pages", type=int, default=200000)
    job.add_argument(
        "--output", type=Path, help="fresh run directory; default artifacts/runs/<uuid>"
    )
    score = commands.add_parser("reconcile", help="compare a finished run with an exported oracle")
    score.add_argument("--run", type=Path, required=True)
    score.add_argument("--truth", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "reconcile":
        report = reconcile(args.run, args.truth)
        print(json.dumps(report, indent=2))
        return 0 if report["ok"] else 1
    from .engine import CrawlOptions, crawl
    from .fetch import FetchOptions
    from .urls import normalize_host

    try:
        if args.allow_host:
            hosts = frozenset(normalize_host(h) for h in args.allow_host)
        else:
            with args.profile.open("rb") as stream:
                sites = tomllib.load(stream)["sites"]
            if type(sites) is not int or sites < 1:
                parser.error("profile sites must be a positive integer")
            hosts = frozenset(f"site-{i:03}.sim" for i in range(1, sites + 1))
        ip = socket.gethostbyname("simweb") if args.compose else "127.0.0.1"
        port = 80 if args.compose else (8080 if args.endpoint_port is None else args.endpoint_port)
        fetch = FetchOptions(
            allowed_hosts=hosts,
            endpoint_ip=ip,
            endpoint_port=port,
            concurrency=args.concurrency,
            per_host=args.per_host,
            rate=args.rate,
            timeout=args.timeout,
            retries=args.retries,
            backoff=args.backoff,
            max_bytes=args.max_bytes,
            max_redirects=args.max_redirects,
            max_url_length=args.max_url_length,
            fault_mode=args.local_faults,
        )
        options = CrawlOptions(
            parser_mode=args.parser_mode,
            parser_workers=args.parser_workers,
            parse_buffer=args.parse_buffer,
            max_depth=args.max_depth,
            max_pages=args.max_pages,
            per_host_pages=args.per_host_pages,
        )
        output = args.output or Path("artifacts/runs") / uuid.uuid4().hex
        result = asyncio.run(
            crawl(args.seed or ["http://site-001.sim/p/0"], fetch, options, output)
        )
    except (ValueError, OSError, KeyError) as error:
        parser.exit(2, f"{error}\n")
    except KeyboardInterrupt:
        return 130
    print(
        json.dumps({"output": str(output), "run_id": result["run_id"], "status": result["status"]})
    )
    return 0 if result["status"] == "completed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
