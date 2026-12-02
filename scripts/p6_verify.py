"""Check the SQL score, terminal protocol invariants and both real KEDA metrics."""

import argparse
import json

from p6 import OUT, guard_cluster, kubectl, namespace


def verify(run_id):
    guard_cluster()
    ns = namespace(run_id)
    path = OUT / run_id
    state = json.loads((path / "export/distributed-state.json").read_text(encoding="utf-8"))
    report = json.loads((path / "export/reconciliation.json").read_text(encoding="utf-8"))
    redis = state["redis"]
    zero = {
        key: redis[key]
        for key in (
            "outstanding",
            "frontier_lag",
            "frontier_pending",
            "pages_lag",
            "pages_pending",
            "pages_backlog",
            "frontier_bindings",
            "parser_bindings",
        )
    }
    zero["outbox_pending"] = state["postgres"]["outbox_pending"]
    if (
        report["run_id"] != run_id
        or not report["ok"]
        or redis["status"] != "completed"
        or any(value != 0 for value in zero.values())
    ):
        raise ValueError(f"Terminal reconciliation failed for {run_id}: {zero}")
    so = json.loads(kubectl("get", "scaledobject/elasticcrawler-parser", "-o", "json", ns=ns))
    hpa = json.loads(kubectl("get", "hpa/keda-hpa-elasticcrawler-parser", "-o", "json", ns=ns))
    if not any(ref["uid"] == so["metadata"]["uid"] for ref in hpa["metadata"]["ownerReferences"]):
        raise ValueError("HPA owner UID differs from the run's ScaledObject")
    metrics = {}
    for metric in so["status"]["externalMetricNames"]:
        query = f"/apis/external.metrics.k8s.io/v1beta1/namespaces/{ns}/{metric}?labelSelector=scaledobject.keda.sh%2Fname%3Delasticcrawler-parser"
        items = json.loads(kubectl("get", "--raw", query, ns=ns))["items"]
        if len(items) != 1 or "value" not in items[0]:
            raise ValueError(f"Missing external metric {metric}")
        metrics[metric] = items[0]["value"]
    if len(metrics) != 3 or sum("redis-streams" in key for key in metrics) != 2:
        raise ValueError("Expected native lag and pending metrics plus the freshness guard")
    evidence = dict(
        run_id=run_id, terminal=zero, external_metrics=metrics, reconciliation=report["ok"]
    )
    (path / "verified.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    print(json.dumps(evidence))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    verify(parser.parse_args().run_id)
