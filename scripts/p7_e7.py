"""Redis SET/Bloom experiments. Only measured HTTP responses feed crawl admission."""

import argparse
import asyncio
import gzip
import json
import math
import os
import re
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from itertools import batched
from pathlib import Path
from urllib.request import urlopen

from redis import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError

from elasticcrawler.engine import write_row
from elasticcrawler.fetch import Fetcher, FetchOptions
from elasticcrawler.parser import ParseInput, parse_page
from elasticcrawler.reconcile import reconcile
from elasticcrawler.simweb.audit import export_truth
from elasticcrawler.simweb.model import Config
from elasticcrawler.urls import in_scope

RATES = {"exact": None, "p01": 0.01, "p001": 0.001, "p0001": 0.0001}
INPUT_SEEDS = (101, 202, 303)
BATCH = 1024
REDIS_IMAGE = (
    "redis:8.4.8-trixie@sha256:b9e537e7a39419c7cc2da1b359932a69de48a891c91f3fb605e19021148bc0fb"
)


def save(path: Path, data: object) -> None:
    path.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n", encoding="utf-8")


@contextmanager
def trial_redis(run_id: str, existing: str | None):
    """The standalone CLI owns a fresh Redis. An integration test can supply its own DB."""
    with ExitStack() as stack:
        if existing is None:
            name = f"ec-p7-e7-{run_id}"
            launch = [
                "docker",
                "run",
                "-d",
                "--rm",
                "--name",
                name,
                "--label",
                "ec.p7=e7",
                "--tmpfs",
                "/data",
                "-p",
                "127.0.0.1::6379",
                REDIS_IMAGE,
                "redis-server",
                "--save",
                "",
                "--appendonly",
                "no",
                "--maxmemory-policy",
                "noeviction",
            ]
            cid = subprocess.check_output(launch, text=True).strip()
            stack.callback(
                subprocess.run, ["docker", "stop", cid], check=True, stdout=subprocess.DEVNULL
            )
            address = subprocess.check_output(
                ["docker", "port", cid, "6379/tcp"], text=True
            ).strip()
            existing = f"redis://{address}/0"
        db = stack.enter_context(Redis.from_url(existing, protocol=2, socket_timeout=10))
        for _ in range(100):
            try:
                db.ping()
                break
            except RedisConnectionError:
                time.sleep(0.1)
        else:
            raise RuntimeError("dedicated Redis never became ready")
        yield db


@contextmanager
def trial_site(profile: Path, run_id: str, out: Path) -> Iterator[int]:
    """Start the actual fixture in another process on an OS-assigned loopback port."""
    command = [
        sys.executable,
        "-m",
        "elasticcrawler.simweb",
        "serve",
        "--bind",
        "127.0.0.1",
        "--port",
        "0",
        "--config",
        str(profile),
    ]
    log_path = out / "simweb.log"
    with log_path.open("xb") as log:
        env = dict(os.environ, EC_OBSERVE_RUN=run_id)
        env.pop("EC_OBSERVATION_PORT", None)
        proc = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(200):
                match = re.search(rb"at 127\.0\.0\.1:(\d+)", log_path.read_bytes())
                if match:
                    yield int(match[1])
                    return
                if proc.poll() is not None:
                    break
                time.sleep(0.05)
            raise RuntimeError(f"SimWeb failed to announce its port, see {log_path}")
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=10)


def capabilities(db: Redis, key: str) -> dict:
    """Probe single-item commands and the observable NONSCALING capacity error."""
    if db.exists(key):
        raise ValueError("capability probe key exists")
    db.execute_command("BF.RESERVE", key, 0.001, 1, "NONSCALING")
    added = db.execute_command("BF.ADD", key, "probe-0")
    exists = db.execute_command("BF.EXISTS", key, "probe-0")
    # Some builds round the requested capacity to a larger physical allocation.
    overflow = None
    for i in range(1, 1025):
        try:
            db.execute_command("BF.ADD", key, f"probe-{i}")
        except ResponseError as exc:
            if "full" not in str(exc).lower():
                raise
            overflow = str(exc)
            break
    result = {
        "redis_version": db.info("server")["redis_version"],
        "add": added,
        "exists": exists,
        "allocated_bytes": db.execute_command("BF.INFO", key, "SIZE")[0],
        "memory_usage_bytes": db.memory_usage(key, samples=0),
        "nonscaling_capacity_error": overflow,
    }
    if not (added and exists and overflow):
        raise RuntimeError(f"incomplete Redis Bloom capability probe: {result}")
    return result


def url_sample(seed: int, label: str, count: int) -> Iterator[str]:
    # The set identity and disjoint partition marker have equal length in all trials.
    for index in range(count):
        yield f"http://site-{index % 200 + 1:03d}.sim/sets/{seed:03d}/{label}/{index:08d}"


def micro(
    db: Redis, key: str, mode: str, rep: int, n: int, negatives: int, *, raw: Path | None = None
) -> dict:
    rate = RATES[mode]
    seed = INPUT_SEEDS[rep - 1]
    if db.exists(key):
        raise ValueError("nonempty initial membership key")
    before = db.info("memory")["used_memory"]
    if rate is not None:
        db.execute_command("BF.RESERVE", key, rate, n, "NONSCALING")
    added = 0
    started = time.perf_counter()
    for values in batched(url_sample(seed, "p", n), BATCH):
        added += (
            db.sadd(key, *values)
            if rate is None
            else sum(db.execute_command("BF.MADD", key, *values))
        )
    insert_s = time.perf_counter() - started
    used = db.info("memory")["used_memory"]
    key_bytes = db.memory_usage(key, samples=0)
    positives = {}
    durations = {}
    discrepancies = {}
    for label, size in (("p", n), ("n", negatives)):
        tick = time.perf_counter()
        hits = 0
        offset = 0
        unexpected = []
        for values in batched(url_sample(seed, label, size), BATCH):
            replies = db.execute_command(
                "SMISMEMBER" if rate is None else "BF.MEXISTS", key, *values
            )
            if len(replies) != len(values):
                raise RuntimeError("incomplete membership query response")
            hits += sum(replies)
            unexpected.extend(
                offset + i for i, v in enumerate(replies) if bool(v) != (label == "p")
            )
            offset += len(values)
        positives[label] = hits
        durations[label] = time.perf_counter() - tick
        discrepancies[label] = unexpected
    if raw is not None:
        save(
            raw,
            {
                "positive_count": n,
                "negative_count": negatives,
                "false_negative_indices": discrepancies["p"],
                "false_positive_indices": discrepancies["n"],
            },
        )
    bits = -n * math.log(rate) / math.log(2) ** 2 if rate is not None else None
    info = (
        {
            field.lower(): db.execute_command("BF.INFO", key, field)[0]
            for field in ("CAPACITY", "SIZE", "ITEMS", "FILTERS")
        }
        if rate is not None
        else {}
    )
    return {
        "input_seed": seed,
        "attempted_unique_urls": n,
        "accepted_adds": added,
        "positive_queries": n,
        "negative_queries": negatives,
        "false_negative_queries": n - positives["p"],
        "false_positive_queries": positives["n"],
        "measured_fpr": positives["n"] / negatives,
        "target_fpr": rate,
        "key_memory_bytes": key_bytes,
        "bytes_per_attempted_url": key_bytes / n if key_bytes is not None else None,
        "instance_memory_before_bytes": before,
        "instance_memory_after_bytes": used,
        "instance_memory_change_bytes": used - before,
        "bloom_allocated_bytes": info.get("size"),
        "bloom_reported_items": info.get("items"),
        "bloom_capacity": info.get("capacity"),
        "bloom_filters": info.get("filters"),
        "theoretical_bits": bits,
        "theoretical_hash_functions": (bits / n) * math.log(2) if bits is not None else None,
        "insertion_seconds": insert_s,
        "insert_urls_per_second": n / insert_s,
        "positive_query_seconds": durations["p"],
        "negative_query_seconds": durations["n"],
        "positive_queries_per_second": n / durations["p"],
        "negative_queries_per_second": negatives / durations["n"],
    }


def add_candidates(db: Redis, key: str, mode: str, urls: list[str]) -> list[int]:
    """One reply per candidate, including repeats within this batch, in submission order."""
    if mode != "exact":
        return db.execute_command("BF.MADD", key, *urls)
    with db.pipeline(transaction=False) as pipe:
        for url in urls:
            pipe.sadd(key, url)
        return pipe.execute()


async def discover(
    db: Redis, key: str, mode: str, profile: Config, run_id: str, port: int, out: Path
) -> dict:
    """Bounded batches in global BFS order; the policy reply alone schedules each child."""
    rate = RATES[mode]
    if db.exists(key):
        raise ValueError("nonempty initial membership key")
    if rate is not None:
        db.execute_command("BF.RESERVE", key, rate, profile.pages, "NONSCALING")
    hosts = frozenset(f"site-{i:03}.sim" for i in range(1, profile.sites + 1))
    options = FetchOptions(
        hosts, "127.0.0.1", port, concurrency=32, per_host=4, rate=100, observe_requests=True
    )
    seed = "http://site-001.sim/p/0"
    observed = set()
    first_rejects = set()
    n_candidates = n_accepted = n_reject = n_failures = 0
    started = time.perf_counter()
    with ExitStack() as stack:
        pages, edges, failures = (
            stack.enter_context((out / f"{f}.jsonl").open("x", encoding="utf-8", newline="\n"))
            for f in ("pages", "edges", "failures")
        )
        audit = stack.enter_context(
            gzip.open(out / "candidate-decisions.jsonl.gz", "xt", encoding="utf-8", compresslevel=1)
        )

        def admit(source: str | None, candidates: list[str], depth: int) -> list[str]:
            nonlocal n_candidates, n_accepted, n_reject
            decisions = add_candidates(db, key, mode, candidates)
            new = []
            for url, accepted in zip(candidates, decisions, strict=True):
                first = url not in observed
                observed.add(url)
                if accepted:
                    new.append(url)
                    n_accepted += 1
                else:
                    n_reject += 1
                    if first:
                        first_rejects.add(url)
                n_candidates += 1
                write_row(
                    audit,
                    source_url=source,
                    candidate_url=url,
                    depth=depth,
                    accepted=bool(accepted),
                    first_discovery=first,
                )
            return new

        frontier = admit(None, [seed], 0)
        depth = 0
        async with Fetcher(options) as client:
            while frontier:
                children = []
                for batch in batched(sorted(frontier), options.concurrency):
                    for item in await asyncio.gather(*(client.fetch(url) for url in batch)):
                        url = item.requested_url
                        if item.error:
                            write_row(failures, canonical_url=url, error=item.error)
                            n_failures += 1
                            continue
                        parsed = parse_page(
                            ParseInput(
                                url, item.effective_url, item.status, item.content_type, item.body
                            )
                        )
                        write_row(
                            pages,
                            canonical_url=url,
                            effective_url=item.effective_url,
                            status=item.status,
                            body_bytes=parsed.body_bytes,
                            body_sha256=parsed.body_sha256,
                            parse_status=parsed.parse_status,
                        )
                        if parsed.error:
                            write_row(failures, canonical_url=url, error=parsed.error)
                            n_failures += 1
                            continue
                        scoped = []
                        for target in parsed.links:
                            write_row(edges, source_url=url, destination_url=target)
                            if in_scope(target, hosts):
                                scoped.append(target)
                        if scoped:
                            children.extend(admit(url, scoped, depth + 1))
                frontier = children
                depth += 1
    elapsed = time.perf_counter() - started
    save(
        out / "run.json",
        {
            "run_id": run_id,
            "seed_url": seed,
            "status": "completed_with_failures" if n_failures else "completed",
            "mode": mode,
        },
    )
    save(out / "first-rejections.json", sorted(first_rejects))
    save(out / "client-http.json", client.metrics)
    return {
        "candidate_occurrences": n_candidates,
        "distinct_candidates": len(observed),
        "accepted_urls": n_accepted,
        "rejected_occurrences": n_reject,
        "direct_false_positive_urls": len(first_rejects),
        "crawl_seconds": elapsed,
        "target_fpr": rate,
        "key_memory_bytes": db.memory_usage(key, samples=0),
    }


def score_crawl(out: Path, profile: Config) -> dict:
    # The HTTP run and all admission decisions have already ended when this is called.
    started = time.perf_counter()
    truth = out / "truth.jsonl"
    export_truth(profile, truth)
    exported = time.perf_counter()
    score = reconcile(out, truth)
    missing = set(score["differences"]["missing_pages"])
    direct = set(json.loads((out / "first-rejections.json").read_text(encoding="utf-8")))
    # A reachable but never encountered page is classified as indirect only in a
    # fault-free run where every accepted page and all its edges were verified.
    audit = {
        "direct_missing": sorted(missing & direct),
        "never_discovered_missing": sorted(missing - direct),
        "first_rejections_not_missing": sorted(direct - missing),
    }
    save(out / "missing-causes.json", audit)
    with truth.open(encoding="utf-8") as stream:
        next(stream)
        expected_missing_edges = sum(
            len(row["links"]) for line in stream if (row := json.loads(line))["url"] in missing
        )
    ok = not any(
        score[k]
        for k in (
            "wrong_body_bytes",
            "wrong_sha256",
            "extra_pages",
            "extra_edges",
            "duplicate_successes",
            "duplicate_edge_records",
            "invalid_page_records",
            "unsuccessful_tasks",
        )
    )
    ok = (
        ok
        and not audit["first_rejections_not_missing"]
        and score["missing_edges"] == expected_missing_edges
    )
    return {
        "valid_observed_subgraph": bool(ok),
        "exact_graph_match": score["ok"],
        "coverage": score["coverage"],
        "successful_pages": score["successful_pages"],
        "missing_pages": len(missing),
        "missing_edges": score["missing_edges"],
        "indirect_missing_urls": len(audit["never_discovered_missing"]),
        "expected_pages": score["target_pages"],
        "expected_edges": score["expected_edges"],
        "observed_edges": score["observed_edges"],
        "truth_generation_seconds": exported - started,
        "reconciliation_seconds": time.perf_counter() - exported,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiment", choices=("micro", "crawl"))
    parser.add_argument("--mode", choices=RATES, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--rep", type=int, choices=(1, 2, 3), required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--config", type=Path, default=Path("configs/p7-scale.toml"))
    parser.add_argument("--insertions", type=int, default=160_000)
    parser.add_argument("--negatives", type=int, default=1_000_000)
    parser.add_argument(
        "--redis-url", help="use an explicitly selected test instance instead of starting Docker"
    )
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", args.run_id):
        parser.error("run ID must be a lowercase DNS label of up to 63 characters")
    if min(args.insertions, args.negatives) < 1:
        parser.error("sample counts must be positive")
    args.out.mkdir(parents=True, exist_ok=True)
    if {p.name for p in args.out.iterdir()} - {"trial.json", "stdout.log"}:
        parser.error("output already contains experiment data")
    key = f"ec:p7:e7:{{{args.run_id}}}"
    inputs = {
        "run_id": args.run_id,
        "experiment": args.experiment,
        "mode": args.mode,
        "rep": args.rep,
        "input_seed": INPUT_SEEDS[args.rep - 1]
        if args.experiment == "micro"
        else Config.from_file(args.config).seed,
        "insertions": args.insertions if args.experiment == "micro" else None,
        "negative_queries": args.negatives if args.experiment == "micro" else None,
        "profile": str(args.config) if args.experiment == "crawl" else None,
        "python_version": sys.version.split()[0],
        "batch": BATCH,
        "redis_image": REDIS_IMAGE if not args.redis_url else None,
    }
    save(args.out / "inputs.json", inputs)
    with trial_redis(args.run_id, args.redis_url) as db:
        save(args.out / "redis-capability.json", capabilities(db, key + ":probe"))
        if args.experiment == "micro":
            metrics = micro(
                db,
                key,
                args.mode,
                args.rep,
                args.insertions,
                args.negatives,
                raw=args.out / "query-discrepancies.json",
            )
            valid = metrics["false_negative_queries"] == 0 and (
                args.mode != "exact"
                or (
                    metrics["false_positive_queries"] == 0
                    and metrics["accepted_adds"] == args.insertions
                )
            )
            save(args.out / "micro.json", metrics)
            evidence = [
                "inputs.json",
                "redis-capability.json",
                "micro.json",
                "query-discrepancies.json",
            ]
        else:
            profile = Config.from_file(args.config)
            with trial_site(args.config, args.run_id, args.out) as port:
                metrics = asyncio.run(
                    discover(db, key, args.mode, profile, args.run_id, port, args.out)
                )
                with urlopen(f"http://127.0.0.1:{port}/__observations", timeout=5) as response:
                    observed = json.load(response)
            save(args.out / "simweb-observations.json", observed)
            scored = score_crawl(args.out, profile)
            valid = (
                scored.pop("valid_observed_subgraph")
                and observed["run_id"] == args.run_id
                and observed["unique_page_urls"]
                == scored["successful_pages"]
                == metrics["accepted_urls"]
            )
            full = scored.pop("exact_graph_match")
            if args.mode == "exact":
                valid = valid and full
            metrics.update(scored)
            metrics.update(
                page_requests=observed["page_requests"],
                robots_requests=observed["robots_requests"],
                duplicate_physical_requests=observed["duplicate_page_requests"],
            )
            evidence = [
                "inputs.json",
                "redis-capability.json",
                "run.json",
                "candidate-decisions.jsonl.gz",
                "first-rejections.json",
                "missing-causes.json",
                "reconciliation.json",
                "simweb-observations.json",
            ]
    save(
        args.out / "metrics.json",
        dict(run_id=args.run_id, valid=valid, metrics=metrics, evidence=evidence),
    )
    print(json.dumps({"run_id": args.run_id, "valid": valid, "metrics": metrics}))
    return 0 if valid else 1


if __name__ == "__main__":
    raise SystemExit(main())
