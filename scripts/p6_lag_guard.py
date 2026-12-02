"""Calibrate HPA downscale protection in a fresh small run with two explicit HTTP seeds."""

import argparse
import copy
import json
import time
from urllib.parse import urlencode

from p6 import CONFIG, CONTEXT, OUT, apply, guard_cluster, kubectl, namespace
from p6_experiments import Cluster
from p6_monitoring import HPA, autoscaling
from p6_workloads import resources


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--run-id", required=True)
    run = cli.parse_args().run_id
    if not run.startswith("lag-guard-"):
        cli.error("use a dedicated lag-guard-* calibration run")
    guard_cluster()
    ns = namespace(run)
    c = Cluster(run, ns, CONTEXT, CONFIG)
    out = OUT / run
    inputs = json.loads((out / "inputs.json").read_text("utf-8"))
    if inputs["profile"] != "configs/small.toml" or inputs["create_args"].count("--seed") != 2:
        cli.error("initialize the small fixture with two distinct seed URLs")
    existing = kubectl("get", "deploy/parser", "--ignore-not-found", "-o", "json", ns=ns)
    if (
        existing
        and json.loads(existing)["spec"]["template"]["spec"]["containers"][0]["name"] != "standby"
    ):
        raise SystemExit("This diagnostic requires an initialized run without Parsers")
    objects = {x["metadata"]["name"]: x for x in resources(**inputs)}
    parser = objects["parser"]
    standby = copy.deepcopy(parser)
    standby["spec"]["replicas"] = 2
    pod = standby["spec"]["template"]["spec"]
    pod["containers"] = [
        {
            "name": "standby",
            "image": parser["spec"]["template"]["spec"]["containers"][0]["image"],
            "command": ["sleep", "infinity"],
        }
    ]
    apply([standby, objects["coordinator"], objects["fetcher"]], ns)
    c.call("rollout", "status", "deploy/parser", "--timeout=90s")
    key = f"ec:{{{run}}}:pages"

    def groups():
        return json.loads(
            c.call("exec", "redis-0", "--", "redis-cli", "-e", "--json", "XINFO", "GROUPS", key)
        )[0]

    deadline = time.monotonic() + 90
    while (group := groups())["lag"] != 2:
        if time.monotonic() >= deadline:
            raise TimeoutError("the two real HTTP seed responses did not arrive")
        time.sleep(1)
    if group["last-delivered-id"] != "0-0" or group["pending"] != 0 or group["consumers"] != 0:
        raise RuntimeError("source group must be pristine before the cursor calibration")
    statuses = c.redis(
        "EVAL",
        "local r={}; for _,e in ipairs(redis.call('XRANGE',KEYS[1],'-','+','COUNT',2)) do "
        "for i=1,#e[2],2 do if e[2][i]=='status' then table.insert(r,e[2][i+1]) end end end; return r",
        "1",
        key,
    ).splitlines()
    if statuses != ["200", "200"]:
        raise ValueError(f"Expected two successful seed responses, received {statuses}")
    # Snapshot real stream entries and the untouched group before changing the
    # cursor in this disposable run. No application Parser has started.
    backup = key + ":before-probe"
    if c.redis("COPY", key, backup) != "1":
        raise RuntimeError("Expected a fresh stream backup key")
    first_id = c.redis(
        "EVAL", "return redis.call('XRANGE',KEYS[1],'-','+','COUNT',1)[1][1]", "1", key
    )
    timestamp, sequence = first_id.split("-")
    observed = []
    try:
        c.redis("XGROUP", "DESTROY", key, "parsers")
        c.redis("XGROUP", "CREATE", key, "parsers", f"{timestamp}-{int(sequence) + 1}")
        assert groups()["lag"] is None, "calibration failed to produce an unknown lag"
        auth, scaled = autoscaling(run, max_replicas=2)
        expr = scaled["spec"]["triggers"][-1]["metadata"]["query"]
        path = (
            f"/api/v1/namespaces/{ns}/services/http:prometheus:9090/proxy/api/v1/query?"
            + urlencode({"query": expr})
        )
        deadline = time.monotonic() + 40
        while json.loads(c.call("get", "--raw", path))["data"]["result"]:
            if time.monotonic() >= deadline:
                raise TimeoutError("Prometheus still exposes a known lag")
            time.sleep(1)
        apply([auth, scaled], ns)
        # A deliberately unavailable metric can set ScaledObject Ready=False.
        # The HPA object itself provides the observation boundary for this test.
        c.call("wait", "--for=create", "hpa/" + HPA, "--timeout=90s")
        metric_names = [
            m["external"]["metric"]["name"] for m in c.obj("get", "hpa/" + HPA)["spec"]["metrics"]
        ]
        deadline = time.monotonic() + 70
        while time.monotonic() < deadline:
            values = [c.external(name)["value"] for name in metric_names]
            hpa = c.obj("get", "hpa/" + HPA)
            desired = c.obj("get", "deployment/parser")["spec"]["replicas"]
            observed.append(
                {
                    "time": time.time(),
                    "metrics": values,
                    "desired": desired,
                    "conditions": hpa["status"].get("conditions", []),
                }
            )
            assert desired == 2, "the HPA scaled down while Redis lag was unknown"
            time.sleep(3)
        assert any(
            r["metrics"] == [0, 0, None]
            and any(cond["reason"] == "FailedGetExternalMetric" for cond in r["conditions"])
            for r in observed
        ), "HPA did not report a failed metric with zero native values"
    finally:
        # Standby Pods could never read the stream. Restore all original stream
        # entries and group bookkeeping before launching a real Parser.
        c.redis("RENAME", backup, key)
        (out / "lag-guard.json").write_text(json.dumps(observed, indent=2), encoding="utf-8")
    assert groups() == group
    deadline = time.monotonic() + 100
    while c.obj("get", "deployment/parser")["spec"]["replicas"] != 1:
        if time.monotonic() >= deadline:
            raise TimeoutError("HPA did not allow a scale-down after restoring measurable lag")
        time.sleep(2)
    evidence = {
        "measurable_group": groups(),
        "metrics_after_restore": [c.external(name) for name in metric_names],
        "deployment_replicas": 1,
        "hpa": c.obj("get", "hpa/" + HPA)["status"],
        "hpa_events": c.obj(
            "get", "events", "--field-selector=involvedObject.kind=HorizontalPodAutoscaler"
        )["items"],
    }
    (out / "lag-restored.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    parser["spec"]["replicas"] = 1
    apply([parser], ns)
    print(
        f"{len(observed)} guarded observations; known lag restored, HPA at one; real Parsers released"
    )


if __name__ == "__main__":
    main()
