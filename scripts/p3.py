"""Run a partitioned crawl or reproduce the fixed 64-partition hash comparison."""

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

from p2 import main as run

from elasticcrawler.distributed.ring import assign, modulo


def hash_study(argv: list[str]) -> None:
    cli = argparse.ArgumentParser(description="Compare the same partition keys and member sets")
    cli.add_argument("--output", type=Path, default=Path("artifacts/p3/hash-study.json"))
    args = cli.parse_args(argv)
    rows = []
    for label in ("fetcher", "replica", "node"):
        for old_count, new_count in ((4, 5), (5, 4), (2, 3)):
            old_nodes = [f"{label}-{i + 1}" for i in range(old_count)]
            new_nodes = [f"{label}-{i + 1}" for i in range(new_count)]
            for replicas in (None, 1, 8, 32, 128, 256):
                before, after = [
                    modulo(nodes, 64) if replicas is None else assign(nodes, 64, replicas)
                    for nodes in (old_nodes, new_nodes)
                ]
                moved = [p for p in range(64) if before[p] != after[p]]
                counts = Counter(after.values())
                load = {node: counts[node] for node in new_nodes}
                rows.append(
                    dict(
                        algorithm="modulo" if replicas is None else "ring",
                        members_before=old_nodes,
                        members_after=new_nodes,
                        vnodes=replicas,
                        before=before,
                        after=after,
                        moved=moved,
                        count=len(moved),
                        fraction=len(moved) / 64,
                        load=load,
                        minimum=min(load.values()),
                        maximum=max(load.values()),
                    )
                )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")
    print(f"{len(rows)} comparisons across 64 fixed partitions saved to {args.output}")


if __name__ == "__main__":
    if sys.argv[1:2] == ["hash-study"]:
        hash_study(sys.argv[2:])
    else:
        raise SystemExit(run(partitioned=True))
