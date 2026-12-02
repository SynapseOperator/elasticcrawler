"""Measure KEDA error responses against a disposable Redis in a new diagnostic namespace."""

import argparse
import json
import time
from datetime import UTC, datetime

from p6 import OUT, apply, guard_cluster, kubectl, namespace
from p6_monitoring import HPA, autoscaling
from p6_workloads import BASE, secrets


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--run-id", default="scaler-probe")
    run = cli.parse_args().run_id
    ns = namespace(run)
    guard_cluster()
    if kubectl("get", "namespace", ns, "--ignore-not-found"):
        raise SystemExit("Choose a fresh diagnostic run-id; existing namespace is preserved")
    apply([{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns}}], None, create=True)
    credentials = [
        r for r in secrets(run) if r["metadata"]["name"] in ("ec-app", "ec-redis-acl", "ec-keda")
    ]
    apply(credentials, ns, create=True, secret=True)
    db = json.loads((BASE / "redis.json").read_text("utf-8"))
    # This Redis holds calibration entries only and mounts no business PVC.
    del db["spec"]["volumeClaimTemplates"]
    db["spec"]["template"]["spec"]["volumes"].append({"name": "data", "emptyDir": {}})
    image = db["spec"]["template"]["spec"]["containers"][0]["image"]
    network = json.loads((BASE / "network.json").read_text())["items"]
    target = {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": "parser"},
        "spec": {
            "replicas": 1,
            "selector": {"matchLabels": {"app": "probe"}},
            "template": {
                "metadata": {"labels": {"app": "probe"}},
                "spec": {
                    "automountServiceAccountToken": False,
                    "containers": [
                        {"name": "probe", "image": image, "command": ["sleep", "infinity"]}
                    ],
                },
            },
        },
    }
    apply(
        [db, target, *(r for r in network if r["metadata"]["name"] in ("redis", "redis-headless"))],
        ns,
    )
    kubectl("rollout", "status", "sts/redis", "--timeout=180s", ns=ns, timeout=190)
    key = f"ec:{{{run}}}:pages"

    def redis(*args):
        return json.loads(
            kubectl("exec", "redis-0", "--", "redis-cli", "-e", "--json", *args, ns=ns)
        )

    auth, scaled = autoscaling(run, max_replicas=1)
    # This diagnostic isolates the two native scalers. The business stack
    # deploys a third signal which checks the Observer's real, fresh lag.
    scaled["spec"]["triggers"] = [
        t for t in scaled["spec"]["triggers"] if t["type"] == "redis-streams"
    ]
    redis("XGROUP", "CREATE", key, "parsers", "0", "MKSTREAM")
    apply([auth, scaled], ns)
    kubectl(
        "wait",
        "--for=condition=Ready",
        "scaledobject/elasticcrawler-parser",
        "--timeout=90s",
        ns=ns,
    )
    hpa = json.loads(kubectl("get", "hpa/" + HPA, "-o", "json", ns=ns))
    names = [m["external"]["metric"]["name"] for m in hpa["spec"]["metrics"]]
    directory = OUT / run
    directory.mkdir(parents=True, exist_ok=True)
    records = {}

    def sample(label, expected):
        deadline = time.monotonic() + 45
        while True:
            values = []
            for name in names:
                path = (
                    f"/apis/external.metrics.k8s.io/v1beta1/namespaces/{ns}/{name}"
                    "?labelSelector=scaledobject.keda.sh%2Fname%3Delasticcrawler-parser"
                )
                try:
                    items = json.loads(kubectl("get", "--raw", path, ns=ns, timeout=15))["items"]
                    value = items[0]["value"] if items else None
                except RuntimeError:
                    value = None
                values.append(value)
            if values == expected or time.monotonic() >= deadline:
                groups = redis("XINFO", "GROUPS", key) if redis("EXISTS", key) else None
                records[label] = {
                    "at": datetime.now(UTC).isoformat(),
                    "metric_names": names,
                    "metric_values": values,
                    "xinfo_groups": groups,
                }
                (directory / "scaler-probe.json").write_text(
                    json.dumps(records, indent=2), encoding="utf-8"
                )
                if values != expected:
                    raise AssertionError(f"{label}: measured {values}, expected {expected}")
                print(f"{label}: {values}", flush=True)
                return
            time.sleep(1)

    sample("empty_valid_group", ["0", "0"])
    redis("DEL", key)
    sample("missing_stream", ["0", None])
    redis("XADD", key, "1-0", "diagnostic", "first")
    redis("XADD", key, "2-0", "diagnostic", "last")
    sample("missing_group_xlen_denied", [None, None])
    redis("XGROUP", "CREATE", key, "parsers", "1-1")
    sample("unknown_lag", ["0", "0"])
    redis("XGROUP", "SETID", key, "parsers", "0-0", "ENTRIESREAD", "0")
    sample("known_lag", ["2", "0"])
    redis("XREADGROUP", "GROUP", "parsers", "probe", "STREAMS", key, ">")
    sample("pending_only", ["0", "2"])
    # Disable only the disposable reader and force a fresh authentication handshake.
    redis("ACL", "SETUSER", "ec_keda", "off")
    redis("CLIENT", "KILL", "USER", "ec_keda")
    sample("authentication_failure", [None, None])


if __name__ == "__main__":
    main()
