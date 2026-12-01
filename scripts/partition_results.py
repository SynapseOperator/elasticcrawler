"""Check a completed partitioned run against its SQL export and Redis event history."""

import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

from elasticcrawler.distributed.ring import assign


def resize_report(scale, ownership, virtual_nodes, by_session, checks):
    """Reconstruct the first settled ownership map after the requested in-flight resize."""
    before = scale["before"]
    desired = {int(p): node for p, node in before["desired"].items()}
    leases = {int(p): lease for p, lease in before["leases"].items() if lease["valid"]}
    actual_before = {p: lease["node"] for p, lease in leases.items()}
    events = ownership["events"]
    assignments = [e for e in events if e["kind"] == "assignment"]
    prev = next(e for e in assignments if e["generation"] == before["generation"])
    target = next(
        e
        for e in assignments
        if e["generation"] > prev["generation"] and len(e["nodes"]) == scale["to"]
    )
    goal = assign(target["nodes"], len(desired), virtual_nodes)
    old_nodes, new_nodes = set(prev["nodes"]), set(target["nodes"])
    moved = {p for p in goal if desired[p] != goal[p]}
    checks["scale_started_with_outstanding_work"] = (
        scale["progress"]["succeeded"] > 0
        and scale["progress"]["outstanding"] > 0
        and len(old_nodes) == scale["from"]
        and actual_before == desired
    )
    old_ids, new_ids = (set(scale[name]) for name in ("containers_before", "containers_after"))
    checks["surviving_containers_kept_ids"] = (
        len(old_ids) == scale["from"]
        and len(new_ids) == scale["to"]
        and len(old_ids & new_ids) == min(scale["from"], scale["to"])
    )
    settled = None
    actual = dict(actual_before)
    for event in events:
        if event["at_ms"] < before["now_ms"]:
            continue
        kind = event["kind"]
        if kind == "acquired":
            p = event["partition"]
            actual[p] = event["node"]
            leases[p] = event
        elif kind == "released":
            p = event["partition"]
            if leases.get(p, {}).get("token") == event["token"]:
                actual.pop(p, None)
                leases.pop(p, None)
        if event["at_ms"] >= target["at_ms"] and actual == goal:
            settled = event["at_ms"]
            break
    checks["new_desired_map_settled"] = settled is not None
    plan = [
        e
        for e in events
        if e["kind"] == "plan" and prev["generation"] < e["generation"] <= target["generation"]
    ]
    transfers = []
    for event in events:
        if (
            event["kind"] != "moved"
            or not prev["generation"] < event["generation"] <= target["generation"]
        ):
            continue
        p = event["partition"]
        # A release can precede the coordinator CAS on a graceful node departure.
        old_token = before["leases"].get(str(p), {}).get("token")
        history = [e for e in events if e.get("partition") == p]
        acquired = next(
            e for e in history if e["kind"] == "acquired" and e["token"] == event["token"]
        )
        released = next(
            (e for e in history if e["kind"] == "released" and e["token"] == old_token), None
        )
        previous_authority = any(
            e["kind"] == "acquired"
            and e["session"] == acquired["session"]
            and e["token"] < acquired["token"]
            for e in history
        )
        transfers.append(
            {
                "partition": p,
                "from": event["from_node"],
                "to": event["to_node"],
                "old_token": old_token,
                "new_token": acquired["token"],
                "released_ms": released["at_ms"] if released else None,
                "acquired_ms": acquired["at_ms"],
                "wait_ms": event["wait_ms"],
                "sql_pages_after_first_acquisition": None
                if previous_authority
                else by_session[acquired["session"], p],
            }
        )
    actual_moved = {e["partition"] for e in transfers}
    checks["graceful_handoffs_observed"] = moved <= actual_moved and all(
        e["released_ms"] is not None
        and e["released_ms"] <= e["acquired_ms"]
        and e["old_token"] is not None
        and e["old_token"] < e["new_token"]
        for e in transfers
    )
    by_node = Counter()
    for (session, _), count in by_session.items():
        registered = next(
            e for e in events if e["kind"] == "registered" and e["session"] == session
        )
        by_node[registered["node"]] += count
    joined, departed = sorted(new_nodes - old_nodes), sorted(old_nodes - new_nodes)
    lifecycle = [
        e
        for e in events
        if e.get("node") in set(joined + departed)
        and e["kind"] in {"registered", "draining", "left", "expired"}
    ]
    checks["new_nodes_processed_pages"] = all(by_node[node] > 0 for node in joined)
    checks["departing_nodes_drained_and_left"] = all(
        {"draining", "left"} <= {e["kind"] for e in lifecycle if e["node"] == node}
        for node in departed
    )
    return {
        "nodes_before": sorted(old_nodes),
        "nodes_after": sorted(new_nodes),
        "joined": joined,
        "departed": departed,
        "lifecycle": lifecycle,
        "generation_before": prev["generation"],
        "generation_after": target["generation"],
        "desired_before": desired,
        "actual_before": actual_before,
        "desired_after": goal,
        "actual_at_settlement": actual if settled is not None else None,
        "planned_partitions": sorted({e["partition"] for e in plan}),
        "actual_moved_partitions": sorted(actual_moved),
        "transfers": transfers,
        "assignment_ms": target["at_ms"],
        "settled_ms": settled,
        "assignment_to_settlement_ms": settled - target["at_ms"] if settled is not None else None,
        "compose_seconds": scale["finished"] - scale["started"],
        "sql_pages_by_node_over_run": dict(by_node),
    }


def audit(directory: Path) -> dict:
    run = json.loads((directory / "run.json").read_text(encoding="utf-8"))
    state = json.loads((directory / "distributed-state.json").read_text(encoding="utf-8"))
    redis, sql, ownership = state["redis"], state["postgres"], state["ownership"]
    count = run["config"]["partition_count"]
    partitions = redis["partitions"]
    by_session, by_parser, by_partition, hosts = Counter(), Counter(), Counter(), Counter()
    mapping = {}
    with (directory / "pages.jsonl").open(encoding="utf-8") as pages:
        for line in pages:
            page = json.loads(line)
            host = urlsplit(page["canonical_url"]).hostname
            if host not in mapping:
                # The exported URL is already canonical. Compute the documented hash independently.
                hashed = hashlib.sha256(host.encode("utf-8")).digest()
                mapping[host] = int.from_bytes(hashed[:8], "big") % count
            p = mapping[host]
            by_session[page["fetcher"], p] += 1
            by_parser[page["parser"]] += 1
            by_partition[p] += 1
            hosts[host] += 1
    workers = Counter(
        {
            (session, int(p)): n
            for session, worker in state["workers"].items()
            if worker["role"] == "fetcher"
            for p, n in worker["partition_tasks"].items()
        }
    )
    grants = {
        (e["session"], e["partition"]) for e in ownership["events"] if e["kind"] == "acquired"
    }
    checks = {
        "normal_closure": run["status"] == redis["status"] == "completed" and redis["sealed"],
        "logical_and_sql_counts": (
            by_partition.total()
            == redis["admitted"]
            == redis["succeeded"]
            == sql["pages"]
            == sql["outbox"]
            and sql["failures"] == 0
        ),
        "per_session_partition_matches_sql": workers == by_session and set(by_session) <= grants,
        "parser_totals_match_sql": by_parser == sql["parser_tasks"],
        "all_partitions_accounted": set(partitions) == {str(p) for p in range(count)}
        and all(
            r["admitted"] == r["completed"] == by_partition[int(p)]
            and r["outstanding"] == r["pending"] == r["lag"] == 0
            for p, r in partitions.items()
        ),
        "no_pending_work": not any(
            redis[k]
            for k in (
                "outstanding",
                "pages_backlog",
                "frontier_lag",
                "pages_lag",
                "frontier_pending",
                "pages_pending",
                "next_layer",
                "failed",
            )
        )
        and not any(redis["layers"].values())
        and sql["outbox_pending"] == 0,
    }
    result = {
        "run_id": run["run_id"],
        "checks": checks,
        "logical_partitions": count,
        "active_partitions": len(by_partition),
        "pages": by_partition.total(),
        "hosts": {
            host: {"partition": mapping[host], "pages": hosts[host]} for host in sorted(hosts)
        },
        "sql_pages_per_partition": dict(sorted(by_partition.items())),
    }
    if (directory / "scale.json").exists():
        scale = json.loads((directory / "scale.json").read_text(encoding="utf-8"))
        result["resize"] = resize_report(
            scale, ownership, run["config"]["virtual_nodes"], by_session, checks
        )
    result["ok"] = all(checks.values())
    (directory / "partition-audit.json").write_text(
        json.dumps(result, indent=2) + "\n", encoding="utf-8"
    )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    result = audit(parser.parse_args().directory)
    print(json.dumps(result["checks"], indent=2))
    raise SystemExit(0 if result["ok"] else 1)
