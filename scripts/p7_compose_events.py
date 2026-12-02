"""Run-scoped fault injection and lease handoff evidence for Compose trials."""

import json
import time
from collections import Counter
from urllib.parse import urlsplit

from p4_evidence import save
from partition_results import resize_report

from elasticcrawler.distributed.ring import host_partition


def fault(trial, role, gate):
    session = gate["session"]
    container = None
    for cid in trial.compose("ps", "-q", role).splitlines():
        # Inspect only the target's identity; environment values never enter evidence.
        info = json.loads(trial.docker("inspect", cid))[0]
        config = info["Config"]
        if (
            config["Labels"].get("com.docker.compose.project") == trial.project
            and config["Labels"].get("com.docker.compose.service") == role
            and "EC_RUN_ID=" + trial.run_id in config["Env"]
            and session.startswith(f"{role}-{config['Hostname']}-")
            and info["HostConfig"]["RestartPolicy"]["Name"] in {"no", ""}
        ):
            container = info["Id"]
            break
    if not container:
        raise ValueError("gated session does not belong to a running, non-restarting trial worker")
    before = trial.probe(session)
    trial.docker("pause", container)
    try:
        frozen = trial.probe(session)
        if not any(
            e["task_id"] == gate["task_id"] and e["mid"] == gate["mid"] for e in frozen["held"]
        ):
            raise RuntimeError("gated delivery absent from frozen PEL")
        trial.docker("kill", container)
    finally:
        if trial.docker("inspect", "--format", "{{.State.Paused}}", container) == "true":
            trial.docker("unpause", container)
    after = trial.probe(session)
    trial.redis("DEL", trial.prefix + ":fault:hit")
    return {
        "kind": "kill",
        "run_id": trial.run_id,
        "role": role,
        "container": container,
        "session": session,
        "gate": gate,
        "held": frozen["held"],
        "leases": frozen["leases"],
        "succeeded_before": before["succeeded"],
        "at_ms": before["at_ms"],
        "freeze_confirmed_ms": frozen["at_ms"],
        "kill_confirmed_ms": after["at_ms"],
    }


def resize(trial, old, new, state):
    before = json.loads(trial.compose(*trial.controller, "partitions"))
    if not (
        len(before["desired"]) == 64
        and len(set(before["desired"].values())) == old
        and sum(session.startswith("fetcher-") for session in state["members"]) == old
        and all(
            before["leases"].get(p, {}).get("valid") and before["leases"][p]["node"] == node
            for p, node in before["desired"].items()
        )
    ):
        return None
    prior = trial.compose("ps", "-q", "fetcher").splitlines()
    start = time.time()
    trial.compose("up", "-d", "--no-deps", "--no-recreate", "--scale", f"fetcher={new}", "fetcher")
    return dict(
        before=before,
        progress=state,
        started=start,
        finished=time.time(),
        **{"from": old, "to": new},
        containers_before=prior,
        containers_after=trial.compose("ps", "-q", "fetcher").splitlines(),
    )


def score_resizes(export, changes, state):
    by_session = Counter()
    with (export / "pages.jsonl").open(encoding="utf-8") as pages:
        for line in pages:
            row = json.loads(line)
            part = host_partition(urlsplit(row["canonical_url"]).hostname, 64)
            by_session[row["fetcher"], part] += 1
    reports = []
    metrics = {}
    for change in changes:
        checks = {}
        report = resize_report(change, state["ownership"], 128, by_session, checks)
        reports.append({"checks": checks, **report})
        name = "growth" if change["to"] > change["from"] else "shrink"
        metrics.update(
            {
                name + "_planned_partitions": len(report["planned_partitions"]),
                name + "_moved_partitions": len(report["actual_moved_partitions"]),
                name + "_settlement_ms": report["assignment_to_settlement_ms"],
            }
        )
        if name == "growth":
            metrics["new_fetcher_pages"] = sum(
                report["sql_pages_by_node_over_run"][n] for n in report["joined"]
            )
    save(export.parents[1] / "handoffs.json", reports)
    if not all(all(report["checks"].values()) for report in reports):
        raise ValueError("runtime handoff verification failed; inspect handoffs.json")
    return metrics
