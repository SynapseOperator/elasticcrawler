"""Run or summarize the preregistered E4 Fetcher lifetime sensitivity supplement."""

import argparse
import csv
import hashlib
import random
import statistics
import subprocess
import sys
import tomllib
import uuid
from pathlib import Path

from p7 import OUT, ROOT, exclusive, read, save, utc
from p7_compose import Trial

PROTOCOL = ROOT / "experiments/e4-ttl.toml"
OUTCOMES = (
    "detection_ms",
    "takeover_ms",
    "first_recovery_ms",
    "drain_ms",
    "recoveries",
    "other_expired_sessions",
    "heartbeats_per_second",
    "renewals_per_second",
    "redis_commands_per_second",
    "duplicate_page_requests",
    "business_seconds",
    "coverage",
    "missing_pages",
    "duplicate_edge_records",
)


def tuning(spec, condition):
    p = {k: spec[k] for k in ("heartbeat_ms", "renew_ms", "drain_ms")}
    p.update(spec[condition])
    if not 0 < p["heartbeat_ms"] < p["member_ttl_ms"] or not 0 < p["renew_ms"] < p["lease_ttl_ms"]:
        raise ValueError("session/lease TTL must exceed heartbeat/renew cadence")
    return p


def plan(spec):
    for rep in range(1, spec["replicates"] + 1):
        group = ["short", "long"]
        random.Random(f"{spec['order_seed']}/{rep}").shuffle(group)
        for condition in group:
            yield condition, rep


def evidence(folder, spec, condition):
    result = read(folder / "metrics.json")
    state = read(folder / "storage/export/distributed-state.json")
    config = read(folder / "storage/export/run.json")["config"]
    for k, v in tuning(spec, condition).items():
        if config[k] != v:
            raise ValueError(f"{folder.name}: SQL {k} disagrees with supplement")
    fault = read(folder / "faults.json")[0]
    recovery = read(folder / "recovery.json")
    if len(fault["held"]) != recovery["recoveries"] or not result["valid"]:
        raise ValueError("missing recovery of a frozen delivery")
    metrics = result["metrics"]
    actual = [
        e
        for e in state["ownership"]["events"] + state["recovery_events"]
        if e["kind"] in {"expired", "parser_expired"}
    ]
    metrics.update(
        other_expired_sessions=len(
            {e["session"] for e in actual if e["session"] != fault["session"]}
        ),
        heartbeats_per_second=state["ownership"]["counters"]["heartbeat"]
        / metrics["business_seconds"],
        renewals_per_second=state["ownership"]["counters"]["renewed"] / metrics["business_seconds"],
    )
    return {k: metrics[k] for k in OUTCOMES}


def attempts():
    return sorted((OUT / "supplement" / "e4-ttl").glob("*/*/*/trial.json"))


def execute(spec, condition, rep):
    parent = OUT / "supplement" / "e4-ttl" / condition / f"r{rep}"
    fingerprint = hashlib.sha256(PROTOCOL.read_bytes()).hexdigest()
    for file in sorted(parent.glob("*/trial.json")):
        previous = read(file)
        if previous["status"] == "valid":
            if previous["supplement_sha256"] != fingerprint:
                raise ValueError("registered supplement differs from existing valid trial")
            evidence(file.parent, spec, condition)
            return
        if previous["status"] == "running":
            previous.update(status="interrupted", reason="previous scheduler ended early")
            save(file, previous)
    run = f"p7-e4-ttl-{condition}-{rep}-{uuid.uuid4().hex[:7]}"
    out = parent / run
    out.mkdir(parents=True)
    record = dict(
        experiment_id="E4TTL",
        run_id=run,
        condition_id=condition,
        replicate=rep,
        start_utc=utc(),
        status="running",
        profile=spec["profile"],
        supplement_sha256=fingerprint,
        code_revision=subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True, cwd=ROOT
        ).strip(),
        parameters=tuning(spec, condition),
    )
    save(out / "trial.json", record)
    print(f"{utc()} start {run}", flush=True)
    try:
        # Isolate potentially expensive full scoring and native process resources per trial.
        with (out / "stdout.log").open("x", encoding="utf-8") as log:
            subprocess.run(
                [sys.executable, __file__, "one", "--condition", condition, "--output", str(out)],
                stdout=log,
                stderr=subprocess.STDOUT,
                check=True,
                cwd=ROOT,
            )
        evidence(out, spec, condition)
    except Exception as exc:
        record.update(status="failed", reason=str(exc), end_utc=utc())
        save(out / "trial.json", record)
        raise
    record.update(status="valid", end_utc=utc())
    save(out / "trial.json", record)
    print(f"{utc()} valid {run}", flush=True)


def summarize(spec):
    raw = []
    primary = sorted((OUT / "E4" / "fetcher").glob("*/*/trial.json"))
    for file in [*primary, *attempts()]:
        record = read(file)
        condition = "default" if file in primary else record["condition_id"]
        row = dict(
            condition=condition,
            replicate=record["replicate"],
            run_id=record["run_id"],
            status=record["status"],
            reason=record.get("reason", ""),
            member_ttl_ms=tuning(spec, condition)["member_ttl_ms"],
            lease_ttl_ms=tuning(spec, condition)["lease_ttl_ms"],
        )
        if row["status"] == "valid":
            row.update(evidence(file.parent, spec, condition))
        raw.append(row)
    target = OUT / "supplement"
    target.mkdir(exist_ok=True)
    with (target / "e4-ttl-trials.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "condition",
                "replicate",
                "run_id",
                "status",
                "reason",
                "member_ttl_ms",
                "lease_ttl_ms",
                *OUTCOMES,
            ],
        )
        writer.writeheader()
        writer.writerows(raw)
    with (target / "e4-ttl-summary.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "condition",
                "metric",
                "n",
                "mean",
                "sample_sd",
                "median",
                "min",
                "max",
                "failed",
            ],
        )
        writer.writeheader()
        for c in ("short", "default", "long"):
            group = [x for x in raw if x["condition"] == c]
            valid = [x for x in group if x["status"] == "valid"]
            if len({x["replicate"] for x in valid}) != len(valid):
                raise ValueError("duplicate valid TTL replicate")
            for k in OUTCOMES:
                values = [x[k] for x in valid if x[k] is not None]
                writer.writerow(
                    dict(
                        condition=c,
                        metric=k,
                        n=len(values),
                        mean=statistics.mean(values) if values else None,
                        sample_sd=statistics.stdev(values) if len(values) > 1 else None,
                        median=statistics.median(values) if values else None,
                        min=min(values, default=None),
                        max=max(values, default=None),
                        failed=sum(x["status"] in {"failed", "interrupted"} for x in group),
                    )
                )
    print(f"Retained {len(raw)} default and supplementary attempts.")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("run", "status", "summarize", "one"))
    cli.add_argument("--condition", choices=("short", "long"))
    cli.add_argument("--rep", type=int, choices=(1, 2, 3))
    cli.add_argument("--output", type=Path, help=argparse.SUPPRESS)
    args = cli.parse_args()
    with PROTOCOL.open("rb") as f:
        spec = tomllib.load(f)
    if args.action == "run":
        with exclusive():
            for c, r in plan(spec):
                if args.condition in (None, c) and args.rep in (None, r):
                    execute(spec, c, r)
    elif args.action == "status":
        for file in attempts():
            row = read(file)
            print(row["run_id"], row["status"])
    elif args.action == "summarize":
        summarize(spec)
    else:
        if not args.output or not args.condition:
            cli.error("the scheduler must supply one fresh attempt")
        directory = args.output.resolve()
        directory.relative_to(OUT / "supplement/e4-ttl" / args.condition)
        record = read(directory / "trial.json")
        if record["status"] != "running" or record["run_id"] != directory.name:
            raise ValueError("trial identity/state mismatch")
        trial = Trial(record["run_id"], directory, spec["profile"], 5400)
        result = trial.execute("E4", "fetcher", spec["fetchers"], ttl=tuning(spec, args.condition))
        save(directory / "metrics.json", result)


if __name__ == "__main__":
    main()
