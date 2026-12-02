"""Verify live Kubernetes targets, run metrics and provisioned Grafana panels."""

import argparse
import json
import time
from urllib.parse import urlencode

from p6 import LABEL, OUT, guard_cluster, kubectl, namespace


def verify(run_id, *, require_hpa=False):
    ns = namespace(run_id)
    guard_cluster()
    labels = json.loads(kubectl("get", "namespace", ns, "-o", "json"))["metadata"]["labels"]
    if labels.get(LABEL) != run_id:
        raise SystemExit("Expected an initialized ElasticCrawler run namespace")

    def service(name, port, path):
        url = f"/api/v1/namespaces/{ns}/services/http:{name}:{port}/proxy/{path}"
        return json.loads(kubectl("get", "--raw", url, ns=ns))

    deadline = time.monotonic() + 45
    while True:
        targets = service("prometheus", 9090, "api/v1/targets")["data"]["activeTargets"]
        health = {t["labels"]["job"]: t["health"] for t in targets}
        if all(
            health.get(job) == "up"
            for job in ("elasticcrawler", "elasticcrawler-kube", "prometheus")
        ):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Prometheus targets did not become healthy: {health}")
        time.sleep(1)
    ready = service("observer", 8080, "readyz")
    assert ready["ready"], ready
    searches = service("grafana", 3000, "api/search?type=dash-db")
    dashboards = {}
    for uid in sorted(s["uid"] for s in searches):
        dashboard = service("grafana", 3000, "api/dashboards/uid/" + uid)["dashboard"]
        counts = {}
        for panel in dashboard["panels"]:
            for expr in (t["expr"] for t in panel.get("targets", [])):
                query = urlencode({"query": expr.replace("$run", run_id)})
                result = service(
                    "grafana", 3000, "api/datasources/proxy/uid/ec-prometheus/api/v1/query?" + query
                )
                assert result["status"] == "success"
                counts.setdefault(panel["title"], []).append(len(result["data"]["result"]))
        assert any(any(sizes) for sizes in counts.values()), uid
        dashboards[uid] = counts
    assert set(dashboards) == {
        "ec-overview",
        "ec-queues",
        "ec-partitions",
        "ec-recovery",
        "ec-resources",
        "ec-autoscaling",
    }

    def query(name):
        path = "api/v1/query?" + urlencode({"query": name + '{run_id="' + run_id + '"}'})
        return service("prometheus", 9090, path)["data"]["result"]

    replica_rows = query("elasticcrawler_kube_parser_replicas")
    sources = {row["metric"]["source"]: row["value"] for row in replica_rows}
    expected = {"deployment_desired", "deployment_actual", "deployment_ready"}
    if require_hpa:
        expected.update(("hpa_current", "hpa_desired"))
    assert expected <= sources.keys(), sources
    work = query("elasticcrawler_pages_delivery_work")
    assert len(work) == 1
    output = {
        "targets": health,
        "ready": ready,
        "dashboards": dashboards,
        "replica_samples": sources,
        "work_sample": work[0]["value"],
    }
    path = OUT / run_id / "monitoring-smoke.json"
    path.write_text(json.dumps(output, indent=2), encoding="utf-8")
    print(
        f"Verified {len(dashboards)} Grafana dashboards, {len(health)} targets and {len(sources)} replica samples"
    )


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--run-id", required=True)
    cli.add_argument("--require-hpa", action="store_true")
    args = cli.parse_args()
    verify(args.run_id, require_hpa=args.require_hpa)
