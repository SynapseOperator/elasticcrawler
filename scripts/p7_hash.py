"""E5 reuses the production ring and the predeclared P3 membership cohorts."""

import argparse
import json
import statistics
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

from elasticcrawler.distributed.ring import assign, host_partition, modulo

ROOT = Path(__file__).resolve().parents[1]
WEIGHTS = ROOT / "experiments/formal-host-pages.json"


def host_counts(export):
    counts = Counter()
    with export.open(encoding="utf8") as source:
        for line in source:
            counts[urlsplit(json.loads(line)["canonical_url"]).hostname] += 1
    if len(counts) != 200 or sum(counts.values()) != 160000:
        raise ValueError("expected a previously reconciled formal SQL export")
    return dict(sorted(counts.items()))


def measure(old, new, algorithm, weights):
    def mapping(nodes):
        return (
            modulo(nodes)
            if algorithm == "modulo"
            else assign(nodes, 64, int(algorithm.split("-")[1]))
        )

    before, after = mapping(old), mapping(new)
    moved = [p for p in before if before[p] != after[p]]
    common = set(old).intersection(new)
    unnecessary = sum(before[p] in common and after[p] in common for p in moved)
    if algorithm != "modulo" and unnecessary:
        raise ValueError("ring moved partitions between unchanged members")
    partitions = Counter(after.values())
    hosts, pages = Counter(), Counter()
    for h, count in weights.items():
        owner = after[host_partition(h)]
        hosts[owner] += 1
        pages[owner] += count
    metrics = dict(
        moved_partitions=len(moved),
        migration_fraction=len(moved) / 64,
        unnecessary_moves=unnecessary,
        min_partitions=min(partitions[n] for n in new),
        max_partitions=max(partitions[n] for n in new),
    )
    loads = {}
    for label, counts in (("partition", partitions), ("host", hosts), ("page", pages)):
        values = [counts[n] for n in new]
        loads[label] = dict(zip(new, values, strict=True))
        metrics[label + "_cv"] = statistics.pstdev(values) / statistics.mean(values)
    return metrics, dict(old=old, new=new, before=before, after=after, moved=moved, loads=loads)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--weights-from", type=Path)
    cli.add_argument("--condition")
    cli.add_argument("--rep", type=int, choices=[1, 2, 3])
    cli.add_argument("--run-id")
    cli.add_argument("--output", type=Path)
    args = cli.parse_args()
    if args.weights_from:
        WEIGHTS.write_text(
            json.dumps(host_counts(args.weights_from), indent=2) + "\n", encoding="utf8"
        )
        return
    if not all((args.condition, args.rep, args.run_id, args.output)):
        cli.error("provide a matrix condition, replicate, run ID and output directory")
    old, new, algorithm = args.condition.split("-", 2)
    prefix = ("fetcher", "replica", "node")[args.rep - 1]
    nodes = [f"{prefix}-{n}" for n in range(1, 6)]
    metrics, raw = measure(
        nodes[: int(old)], nodes[: int(new)], algorithm, json.loads(WEIGHTS.read_text("utf8"))
    )
    for name, data in (
        ("assignments", raw),
        (
            "metrics",
            dict(run_id=args.run_id, valid=True, metrics=metrics, evidence=["assignments.json"]),
        ),
    ):
        with (args.output / (name + ".json")).open("x", encoding="utf8") as f:
            json.dump(data, f, indent=2)


if __name__ == "__main__":
    main()
