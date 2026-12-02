"""Observe and perturb one initialized ElasticCrawler run in its private kind namespace."""

import argparse
import json
import os
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path

from p4_evidence import PROBE, recovery_report, save
from p6 import CONFIG, CONTEXT, LABEL, ROOT, guard_cluster

SCALED = "elasticcrawler-parser"
HPA = "keda-hpa-" + SCALED
APP = "app.kubernetes.io/name"

# Redis TIME timestamps one coherent sample of the authoritative fields. An unknown lag is null.
SAMPLE = """
local p=KEYS[1]..':'
local m=redis.call('HMGET',p..'meta','status','succeeded','outstanding','depth','admitted','pages_backlog')
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local r={at_ms=now,status=m[1] or cjson.null,succeeded=tonumber(m[2]),outstanding=tonumber(m[3]),
  depth=tonumber(m[4]),admitted=tonumber(m[5]),backlog=tonumber(m[6]),
  members={},workers={},lag=cjson.null,pel=cjson.null}
for _,k in ipairs({'members','parser_sessions'}) do
 for _,v in ipairs(redis.call('HVALS',p..k)) do
  local x=cjson.decode(v)
  if x.status=='ACTIVE' and x.expires_ms>now then r.members[x.session]=x.node end
 end
end
for _,v in ipairs(redis.call('HVALS',p..'workers')) do
 local x=cjson.decode(v)
 r.workers[x.consumer]={role=x.role,node=x.node_id,completed=x.completed,
    deliveries=x.deliveries,rss_bytes=x.rss_bytes,sampled_at=x.sampled_at}
end
local s=p..'pages'
if redis.call('EXISTS',s)==1 then
 for _,g in ipairs(redis.call('XINFO','GROUPS',s)) do
  local f={}
  for i=1,#g,2 do f[g[i]]=g[i+1] end
  if f.name=='parsers' then r.lag=f.lag or cjson.null; r.pel=f.pending end
 end
end
r.redis_memory_bytes=tonumber(string.match(redis.call('INFO','memory'),'used_memory:(%d+)'))
r.generation=tonumber(redis.call('HGET',p..'control','generation'))
return cjson.encode(r)
"""


class Cluster:
    def __init__(self, run, namespace, context, kubeconfig):
        if (
            context != CONTEXT
            or Path(kubeconfig).resolve() != CONFIG.resolve()
            or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,53}[a-z0-9])?", run)
            or namespace != "ec-p6-" + run
        ):
            raise ValueError("use the dedicated kind context and ec-p6-<run-id> namespace")
        guard_cluster()
        self.namespace = namespace
        self.run = run
        self.prefix = "ec:{" + run + "}"
        self.cmd = [
            "kubectl",
            "--kubeconfig",
            str(kubeconfig),
            "--context",
            context,
            "--namespace",
            namespace,
        ]
        if self.obj("get", "namespace", namespace)["metadata"]["labels"].get(LABEL) != run:
            raise ValueError("namespace is not owned by the requested experiment")
        config = self.obj("get", "configmap/ec-run")
        if config["data"].get("EC_RUN_ID") != run:
            raise ValueError("namespace configuration names a different run")

    def call(self, *args, timeout=40, stdin=None):
        return subprocess.run(
            [*self.cmd, *args],
            check=True,
            input=stdin,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=timeout,
        ).stdout.strip()

    def obj(self, *args):
        return json.loads(self.call(*args, "-o", "json"))

    def redis(self, *args):
        out = self.call("exec", "redis-0", "--", "redis-cli", "-e", "--raw", *args)
        return out

    def sql(self, statement):
        return self.call(
            "exec", "postgres-0", "--", "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-c", statement
        )

    def records(self, name):
        # P4 event streams only. Use bounded pages; these contain no HTML bodies.
        start = "-"
        events = []
        while True:
            rows = json.loads(
                self.call(
                    "exec",
                    "redis-0",
                    "--",
                    "redis-cli",
                    "-e",
                    "--json",
                    "XRANGE",
                    self.prefix + ":" + name,
                    start,
                    "+",
                    "COUNT",
                    "500",
                )
            )
            for mid, fields in rows:
                events.append(json.loads(fields[1]))
                start = "(" + mid
            if len(rows) < 500:
                return events

    def external(self, metric):
        path = (
            f"/apis/external.metrics.k8s.io/v1beta1/namespaces/{self.namespace}/"
            f"{metric}?labelSelector=scaledobject.keda.sh%2Fname%3D{SCALED}"
        )
        try:
            items = json.loads(self.call("get", "--raw", path, timeout=12))["items"]
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            return {"value": None, "error": "external metric unavailable"}
        if len(items) != 1:
            return {"value": None, "error": f"expected one metric, received {len(items)}"}
        value = items[0]["value"]
        return {
            "value": float(Decimal(value[:-1]) / 1000 if value.endswith("m") else Decimal(value)),
            "timestamp": items[0]["timestamp"],
        }

    def snapshot(self, external):
        with ThreadPoolExecutor(max_workers=3) as pool:
            app = pool.submit(self.redis, "EVAL", SAMPLE, "1", self.prefix)
            resources = self.obj("get", "deployment,pod,hpa,scaledobject")
            row = json.loads(app.result())
            row.update(kube_sample(resources["items"]))
            external_reads = {
                name: pool.submit(self.external, name) for name in row["hpa_targets"] if external
            }
            row["external"] = {k: v.result() for k, v in external_reads.items()}
        row["delivery_work"] = (
            row["lag"] + row["pel"] if None not in (row["lag"], row["pel"]) else None
        )
        return row

    def resources(self, sample):
        usage = {}
        for node in sorted({p["node"] for p in sample["pods"].values() if p["node"]}):
            # Local experiment controller holds the dedicated kind admin kubeconfig.
            stats = json.loads(
                self.call("get", "--raw", f"/api/v1/nodes/{node}/proxy/stats/summary")
            )
            for p in stats.get("pods", []):
                if p["podRef"]["namespace"] == self.namespace:
                    usage[p["podRef"]["name"]] = {
                        "cpu_nanocores": p.get("cpu", {}).get("usageNanoCores"),
                        "cpu_sample_time": p.get("cpu", {}).get("time"),
                        "memory_working_set_bytes": p.get("memory", {}).get("workingSetBytes"),
                        "memory_sample_time": p.get("memory", {}).get("time"),
                    }
        return usage


def kube_sample(items):
    pods, deploy, targets = {}, {}, {}
    current = suggested = ready = minimum = maximum = last_scale = None
    for x in items:
        meta, spec, status = x["metadata"], x.get("spec", {}), x.get("status", {})
        name = meta["name"]
        if x["kind"] == "Pod":
            conditions = status.get("conditions", [])
            rc = next((c for c in conditions if c["type"] == "Ready"), {})
            pods[name] = dict(
                uid=meta["uid"],
                role=meta.get("labels", {}).get(APP),
                node=spec.get("nodeName"),
                created=meta["creationTimestamp"],
                deleting=meta.get("deletionTimestamp"),
                ready=rc.get("status") == "True",
                ready_changed=rc.get("lastTransitionTime"),
                phase=status.get("phase"),
                restarts=sum(c["restartCount"] for c in status.get("containerStatuses", [])),
            )
        elif x["kind"] == "Deployment":
            deploy[name] = {
                "desired": spec["replicas"],
                "actual": status.get("replicas", 0),
                "ready": status.get("readyReplicas", 0),
            }
        elif x["kind"] == "HorizontalPodAutoscaler" and name == HPA:
            current, suggested = status.get("currentReplicas"), status.get("desiredReplicas")
            minimum, maximum = spec["minReplicas"], spec["maxReplicas"]
            last_scale = status.get("lastScaleTime")
            targets = {
                m["external"]["metric"]["name"]: float(m["external"]["target"]["averageValue"])
                for m in spec["metrics"]
                if m["type"] == "External"
            }
        elif x["kind"] == "ScaledObject" and name == SCALED:
            ready = next(
                (c["status"] for c in status.get("conditions", []) if c["type"] == "Ready"), None
            )
    return dict(
        pods=pods,
        deployments=deploy,
        hpa_current=current,
        hpa_desired=suggested,
        hpa_minimum=minimum,
        hpa_maximum=maximum,
        hpa_targets=targets,
        scaled_ready=ready,
        hpa_last_scale=last_scale,
    )


def append(path, row):
    with path.open("a", encoding="utf-8") as out:
        out.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")


def active_names(row, role):
    return {node for session, node in row["members"].items() if session.startswith(role + "-")}


def measured_work(row, role):
    return {
        w["node"]
        for w in row["workers"].values()
        if w["role"] == role and w.get("completed", 0) > 0 and w.get("node")
    }


def scale_summary(rows):
    """Milestones are first observations on Redis sample time; API fetches are not atomic."""
    live = [r for r in rows if "parser" in r["deployments"]]
    if not live:
        raise ValueError("no Parser Deployment observed")
    initial = next(
        (
            r
            for r in live
            if r["deployments"]["parser"]["desired"] == 1 and active_names(r, "parser")
        ),
        None,
    )
    if initial is None:
        raise ValueError("one initial registered Parser was not observed")
    initial_names = active_names(initial, "parser")
    first = {}
    prior = None
    replica_seconds = 0.0
    maximum = 0
    high = False
    new_workers = set()
    for row in live:
        clock = row["at_ms"]
        n = row["deployments"]["parser"]["desired"]
        parser_pods = {
            k: p for k, p in row["pods"].items() if p["role"] == "parser" and not p["deleting"]
        }
        if row["hpa_minimum"] is not None and not row["hpa_minimum"] <= n <= row["hpa_maximum"]:
            raise ValueError("observed Parser spec outside HPA bounds")
        if prior:
            replica_seconds += (
                prior["deployments"]["parser"]["desired"] * (clock - prior["at_ms"]) / 1000
            )
        prior = row
        maximum = max(maximum, n)
        if clock < initial["at_ms"]:
            continue

        def mark(key, condition):
            if condition:
                first.setdefault(key, clock)

        over = any(
            m.get("value") is not None and m["value"] > row["hpa_targets"][k]
            for k, m in row["external"].items()
        )
        # KEDA v2.21 embeds triggerIndex and stream name in metric names.
        ordered = sorted(
            (k, v) for k, v in row["hpa_targets"].items() if k.startswith(("s0-", "s1-"))
        )
        if len(ordered) == 2:
            mark(
                "work_over_target",
                any(
                    v is not None and v > target
                    for v, (_, target) in zip((row["lag"], row["pel"]), ordered, strict=True)
                ),
            )
        mark("external_over_target", over)
        mark("hpa_scale_up", row["hpa_desired"] is not None and row["hpa_desired"] > 1)
        mark("deployment_scale_up", n > 1)
        if n > 1:
            high = True
        added = set(parser_pods) - initial_names
        mark("new_pod_observed", bool(added))
        mark("new_pod_ready", any(parser_pods[p]["ready"] for p in added))
        mark("new_parser_registered", bool(active_names(row, "parser") - initial_names))
        new_workers |= measured_work(row, "parser") - initial_names
        mark("new_parser_work_observed", bool(new_workers))
        if high and "external_over_target" in first:
            mark("first_zero_delivery_work_after_scale", row["delivery_work"] == 0)
            mark("hpa_recommends_minimum", n == 1 and row["hpa_desired"] == 1)
            mark(
                "only_one_parser_pod_remaining",
                n == 1
                and len(parser_pods) == 1
                and len([p for p in row["pods"].values() if p["role"] == "parser"]) == 1,
            )

    def elapsed(a, b):
        if a not in first or b not in first or first[b] < first[a]:
            return None
        return (first[b] - first[a]) / 1000

    # Layer boundaries can briefly clear the Pages queue. Work backwards to distinguish the
    # final low-water period from those temporary gaps when measuring downscale stabilization.
    low_since = empty_since = None
    for r in reversed(live):
        if r["delivery_work"] != 0:
            break
        empty_since = r["at_ms"]
    for r in reversed(live):
        native = sorted(v for v in r["hpa_targets"] if v.startswith(("s0-", "s1-")))
        if len(native) != 2 or any(
            value is None or value > r["hpa_targets"][name]
            for value, name in zip((r["lag"], r["pel"]), native, strict=True)
        ):
            break
        low_since = r["at_ms"]
    if empty_since is not None:
        first["final_zero_delivery_work"] = empty_since
    if low_since is not None:
        first["final_below_targets"] = low_since
    for a, b in zip(live, live[1:]):
        if b["deployments"]["parser"]["desired"] < a["deployments"]["parser"]["desired"]:
            first["first_deployment_downscale"] = b["at_ms"]
            break
    return dict(
        initial=initial["deployments"]["parser"]["desired"],
        maximum_desired=maximum,
        final=live[-1]["deployments"]["parser"],
        milestones_ms=first,
        decision_seconds=elapsed("work_over_target", "deployment_scale_up"),
        pod_ready_seconds=elapsed("deployment_scale_up", "new_pod_ready"),
        capacity_seconds=elapsed("deployment_scale_up", "new_parser_work_observed"),
        first_empty_seconds=elapsed("work_over_target", "first_zero_delivery_work_after_scale"),
        final_empty_seconds=elapsed("work_over_target", "final_zero_delivery_work"),
        low_to_first_downscale_seconds=elapsed("final_below_targets", "first_deployment_downscale"),
        first_downscale_to_one_seconds=elapsed(
            "first_deployment_downscale", "only_one_parser_pod_remaining"
        ),
        scale_down_seconds=elapsed("hpa_recommends_minimum", "only_one_parser_pod_remaining"),
        desired_replica_seconds=replica_seconds,
        added_processing_nodes=sorted(new_workers),
        max_ready=max(r["deployments"]["parser"]["ready"] for r in live),
        peak_backlog=max(
            (r["backlog"] for r in live if r.get("backlog") is not None), default=None
        ),
        peak_lag=max((r["lag"] for r in live if r["lag"] is not None), default=None),
        peak_pel=max((r["pel"] for r in live if r["pel"] is not None), default=None),
        peak_delivery_work=max(
            (r["delivery_work"] for r in live if r["delivery_work"] is not None), default=None
        ),
    )


class Trial:
    def __init__(self, cluster, directory, timeout, interval):
        self.c = cluster
        self.directory = directory
        self.deadline = time.monotonic() + timeout
        self.interval = interval
        self.samples = []
        self.last_resource = 0

    def until(self, predicate, *, after_close=False):
        while time.monotonic() < self.deadline:
            begin = time.monotonic()
            r = self.c.snapshot(external=True)
            if r["status"] not in ("running", "completed", None):
                raise ValueError(f"unexpected application state {r['status']}")
            if not self.samples or self.samples[-1]["at_ms"] != r["at_ms"]:
                if (
                    self.samples
                    and self.samples[-1].get("succeeded") is not None
                    and r.get("succeeded") is not None
                ):
                    previous = self.samples[-1]
                    r["pages_per_second"] = (
                        1000
                        * (r["succeeded"] - previous["succeeded"])
                        / (r["at_ms"] - previous["at_ms"])
                    )
                append(self.directory / "samples.jsonl", r)
                self.samples.append(r)
            if begin - self.last_resource >= 15:
                append(
                    self.directory / "resources.jsonl",
                    dict(at_ms=r["at_ms"], pods=self.c.resources(r)),
                )
                self.last_resource = begin
            if predicate(r):
                return r
            if r["status"] == "completed" and not after_close:
                raise ValueError("application finished before the experiment condition")
            time.sleep(max(0.05, self.interval - (time.monotonic() - begin)))
        raise TimeoutError("experiment deadline exceeded; retained original run and samples")

    def event(self, kind, row, **extra):
        append(self.directory / "interventions.jsonl", dict(kind=kind, at_ms=row["at_ms"], **extra))

    def arm(self, stage):
        if self.c.redis("SET", self.c.prefix + ":fault:arm", stage, "NX") != "OK":
            raise ValueError("another experiment gate is already armed")

        def gate(row):
            hit = self.c.redis("GET", self.c.prefix + ":fault:hit")
            return hit and json.loads(hit)["stage"] == stage

        return self.until(gate), json.loads(self.c.redis("GET", self.c.prefix + ":fault:hit"))

    def release(self, hit):
        # Compare the task and session, so cleanup cannot release a different experiment's gate.
        script = """
        local old=redis.call('GET',KEYS[1])
        if not old then return 0 end
        local m=cjson.decode(old)
        if m.session==ARGV[1] and m.task_id==ARGV[2] then return redis.call('DEL',KEYS[1]) end
        return 0
        """
        self.c.redis(
            "EVAL", script, "1", self.c.prefix + ":fault:hit", hit["session"], hit["task_id"]
        )

    def faults(self):
        faults = []
        for role, stage in (("fetcher", "fetch_received"), ("parser", "after_sql")):
            self.until(lambda r: len(active_names(r, role)) >= 2 and r["outstanding"] > 0)
            row, hit = self.arm(stage)
            old = hit["session"]
            victim = row["members"][old]
            pod = row["pods"][victim]
            if pod["role"] != role or not old.startswith(role + "-" + victim + "-"):
                raise ValueError("Pod, role and delivery session disagree")
            held = json.loads(self.c.redis("EVAL", PROBE, "1", self.c.prefix, old))
            gated = [
                e for e in held["held"] if e["task_id"] == hit["task_id"] and e["mid"] == hit["mid"]
            ]
            if len(gated) != 1:
                raise ValueError("the gated delivery is absent from the old consumer PEL")
            # Other messages in this Pod can finish between the snapshot and deletion.
            # Claim the recovery result only for the individual synchronized delivery.
            f = dict(
                role=role,
                node=victim,
                session=old,
                at_ms=held["at_ms"],
                pod_uid=pod["uid"],
                held=gated,
                all_pending_before_delete=held["held"],
                leases=held["leases"],
                stage=stage,
            )
            faults.append(f)
            save(self.directory / "faults.json", faults)
            try:
                self.c.call("delete", "pod", victim, "--grace-period=0", "--force", "--wait=false")
                self.event("forced_pod_deletion", row, uid=pod["uid"], session=old, held=gated)

                def successor(r):
                    if victim in r["pods"]:
                        return False
                    history = self.c.records("recovery_events")
                    return any(
                        e.get("kind") == "recovered"
                        and e.get("task_id") == hit["task_id"]
                        and e["session"] != old
                        for e in history
                    )

                self.until(successor, after_close=True)
            finally:
                self.release(hit)
        self.until(lambda r: r["status"] == "completed")
        recovered = self.c.records("recovery_events")
        ownership = self.c.records("ownership_events")
        save(self.directory / "recovery-events.json", recovered)
        save(self.directory / "ownership-events.json", ownership)
        save(
            self.directory / "takeovers.json",
            recovery_report(faults, recovered, ownership, self.samples),
        )

    def drain(self):
        ready = self.until(lambda r: len(active_names(r, "parser")) >= 2 and r["outstanding"] > 0)
        if ready["hpa_minimum"] is not None:
            raise ValueError("controlled scale-down requires a Parser Deployment without an HPA")
        row, hit = self.arm("after_sql")
        try:
            old = hit["session"]
            name = row["members"][old]
            pending = json.loads(self.c.redis("EVAL", PROBE, "1", self.c.prefix, old))
            gated = [
                e
                for e in pending["held"]
                if e["task_id"] == hit["task_id"] and e["mid"] == hit["mid"]
            ]
            if len(gated) != 1:
                raise ValueError("the synchronized SQL delivery must still be pending")
            fault = dict(
                role="parser",
                node=name,
                session=old,
                at_ms=pending["at_ms"],
                pod_uid=row["pods"][name]["uid"],
                held=gated,
                leases={},
                stage="after_sql",
            )
            save(self.directory / "gated-task.json", fault)
            # Influence ReplicaSet selection, then verify which Pod actually disappeared.
            for node in active_names(row, "parser"):
                cost = -1000 if node == name else 1000
                self.c.call(
                    "annotate",
                    "pod/" + node,
                    f"controller.kubernetes.io/pod-deletion-cost={cost}",
                    "--overwrite",
                )
            self.c.call(
                "scale", "deployment/parser", f"--replicas={len(active_names(row, 'parser')) - 1}"
            )
            self.event("controlled_parser_scale_down", row, node=name, session=old, held=gated)
            self.until(lambda r: name not in r["pods"], after_close=True)
            self.until(lambda r: r["status"] == "completed")
        finally:
            self.release(hit)
        recovered = self.c.records("recovery_events")
        save(
            self.directory / "takeovers.json", recovery_report([fault], recovered, [], self.samples)
        )

    def pel_only(self):
        # Arm immediately after run-create and before Worker activation. The sole seed produces
        # one real Pages result. Its Parser holds the delivery; BFS keeps the next layer dormant.
        row, hit = self.arm("received")
        try:

            def has_signal(r):
                pending = [v["value"] for k, v in r["external"].items() if k.startswith("s1-")]
                return (
                    r["lag"] == 0
                    and r["pel"] >= 1
                    and len(pending) == 1
                    and pending[0] is not None
                    and pending[0] >= 1
                    and r["hpa_minimum"] == 1
                )

            point = self.until(has_signal)
            save(self.directory / "pel-only.json", dict(gate=hit, sample=point))
        finally:
            self.release(hit)

    def resize(self):
        first = self.until(
            lambda r: (
                len(active_names(r, "fetcher")) >= 2 and r["succeeded"] > 0 and r["outstanding"] > 0
            )
        )
        old = active_names(first, "fetcher")
        self.c.call("scale", "deployment/fetcher", f"--replicas={len(old) + 1}")
        self.event("increase_fetchers", first, nodes=sorted(old))
        up = self.until(
            lambda r: (
                bool((active_names(r, "fetcher") - old) & measured_work(r, "fetcher"))
                and r["generation"] > first["generation"]
                and r["outstanding"] > 0
            )
        )
        before = active_names(up, "fetcher")
        self.c.call("scale", "deployment/fetcher", f"--replicas={len(old)}")
        self.event(
            "decrease_fetchers",
            up,
            nodes=sorted(before),
            new_workers=sorted(measured_work(up, "fetcher") - old),
        )
        down = self.until(
            lambda r: (
                len(active_names(r, "fetcher")) == len(old) and r["generation"] > up["generation"]
            )
        )
        retired = before - active_names(down, "fetcher")
        self.until(lambda r: r["status"] == "completed")
        events = self.c.records("ownership_events")
        save(self.directory / "ownership-events.json", events)
        if not any(e["kind"] == "draining" and e.get("node") in retired for e in events):
            raise ValueError("no draining event from the retiring Fetcher")
        if not any(e["kind"] == "acquired" and e["at_ms"] >= up["at_ms"] for e in events):
            raise ValueError("no lease acquisition after scale-down")

    def isolation(self):
        first = self.until(
            lambda r: (
                r["scaled_ready"] == "True"
                and r["succeeded"] > 0
                and r["outstanding"] > 0
                and len(r["external"]) >= 2
                and all(v["value"] is not None for v in r["external"].values())
            )
        )
        target = "scaledobject/" + SCALED
        triggers = [
            t for t in self.c.obj("get", target)["spec"]["triggers"] if t["type"] == "redis-streams"
        ]

        # Redirect only this ScaledObject's connections to a closed port. The real Redis,
        # shared KEDA operator, PELs, stream, credentials and other namespaces stay available.
        def patch(addresses):
            operations = [
                dict(op="replace", path=f"/spec/triggers/{i}/metadata/address", value=a)
                for i, a in enumerate(addresses)
            ]
            self.c.call("patch", target, "--type=json", "-p", json.dumps(operations))

        restored = {
            name: first["deployments"][name]["desired"] for name in ("observer", "prometheus")
        }
        try:
            self.c.call("scale", "deployment/observer", "deployment/prometheus", "--replicas=0")
            patch(["redis:1" for _ in triggers])
            self.event("monitoring_off_scaler_read_failure", first)
            bad = self.until(
                lambda r: (
                    all(r["deployments"][n]["ready"] == 0 for n in restored)
                    and len(r["external"]) >= 2
                    and all(x["value"] is None for x in r["external"].values())
                    and r["succeeded"] > first["succeeded"]
                    and r["outstanding"] > 0
                    and r["deployments"]["parser"]["desired"] >= 1
                )
            )
            save(self.directory / "scaler-unavailable.json", bad)
        finally:
            patch([t["metadata"]["address"] for t in triggers])
            for name, count in restored.items():
                self.c.call("scale", "deployment/" + name, f"--replicas={count}")
        after = self.until(
            lambda r: (
                all(r["deployments"][n]["ready"] >= 1 for n in restored)
                and len(r["external"]) >= 2
                and all(x["value"] is not None for x in r["external"].values())
            )
        )
        self.event("monitoring_and_metrics_restored", after)

    def autoscale(self):
        initial = self.until(
            lambda r: (
                r["scaled_ready"] == "True"
                and r["deployments"]["parser"]["desired"] == 1
                and len(active_names(r, "parser")) == 1
                and r["status"] == "running"
            )
        )
        names = active_names(initial, "parser")
        self.until(
            lambda r: (
                r["deployments"]["parser"]["ready"] > 1 and bool(measured_work(r, "parser") - names)
            )
        )
        self.until(
            lambda r: (
                r["status"] == "completed"
                and r["deployments"]["parser"] == dict(desired=1, actual=1, ready=1)
                and r["hpa_desired"] == 1
                and sum(p["role"] == "parser" for p in r["pods"].values()) == 1
            ),
            after_close=True,
        )
        report = scale_summary(self.samples)
        save(self.directory / "autoscale.json", report)
        required = {
            "work_over_target",
            "external_over_target",
            "hpa_scale_up",
            "new_parser_work_observed",
            "hpa_recommends_minimum",
            "only_one_parser_pod_remaining",
        }
        if not required.issubset(report["milestones_ms"]):
            raise ValueError("incomplete KEDA → HPA → Pod → Parser proof; see autoscale.json")


def persistence(c, directory):
    # This verification is for an initialized, quiescent namespace. Do not restart a live store.
    state = c.redis("HGET", c.prefix + ":meta", "status")
    deploy = c.obj("get", "deployments")["items"]
    if state not in ("running", "completed") or (
        state == "running"
        and any(
            d["spec"]["replicas"] for d in deploy if d["metadata"]["name"] in ("parser", "fetcher")
        )
    ):
        raise ValueError("persistence trial needs an initialized run without active work")

    def identity():
        return {
            "redis_meta_status": c.redis("HGET", c.prefix + ":meta", "status"),
            "sql_config_digest": c.sql(f"SELECT config_digest FROM ec.runs WHERE run_id='{c.run}'"),
            "pvc_uids": {
                v["metadata"]["name"]: v["metadata"]["uid"] for v in c.obj("get", "pvc")["items"]
            },
            "pod_uids": {
                n: c.obj("get", "pod/" + n)["metadata"]["uid"] for n in ("redis-0", "postgres-0")
            },
        }

    old = identity()
    if len(old["sql_config_digest"]) != 64 or not old["pvc_uids"]:
        raise ValueError("no durable baseline found")
    for name in ("redis", "postgres"):
        c.call("delete", "pod", name + "-0", "--timeout=90s", timeout=100)
        c.call("rollout", "status", "statefulset/" + name, "--timeout=180s", timeout=190)
        c.call("wait", "--for=condition=Ready", "pod/" + name + "-0", "--timeout=90s", timeout=100)
    new = identity()
    save(directory / "persistence.json", dict(before=old, after=new))
    if not all(
        new[k] == old[k] for k in ("pvc_uids", "sql_config_digest", "redis_meta_status")
    ) or any(new["pod_uids"][n] == old["pod_uids"][n] for n in new["pod_uids"]):
        raise ValueError("Pod replacement or persisted identity verification failed")


def check_hosts(c, directory):
    if c.redis("HGET", c.prefix + ":meta", "status") != "completed":
        raise ValueError(
            "check virtual Hosts after the run, to separate probes from business traffic"
        )
    program = """
import json, socket
from http.client import HTTPConnection
address=socket.gethostbyname('simweb')
rows=[]
for site in range(1,201):
    host=f'site-{site:03d}.sim'
    conn=HTTPConnection(address,80,timeout=4)
    conn.request('GET','/robots.txt',headers={'Host':host})
    r=conn.getresponse()
    data=r.read()
    if r.status!=200 or b'Allow: /p/' not in data:
        raise RuntimeError((host,r.status))
    rows.append([host,r.status,len(data)])
    conn.close()
print(json.dumps(dict(service_address=address,sites=rows)))
"""
    data = json.loads(
        c.call("exec", "deployment/simweb", "--", "python", "-c", program, timeout=120)
    )
    save(directory / "host-probes.json", data)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument(
        "scenario",
        choices=(
            "observe",
            "resize",
            "drain",
            "autoscale",
            "pel-only",
            "faults",
            "isolation",
            "persistence",
            "hosts",
        ),
    )
    cli.add_argument("--run-id", required=True)
    cli.add_argument("--context", default=CONTEXT)
    cli.add_argument("--namespace", help="defaults to ec-p6-<run-id>")
    cli.add_argument(
        "--kubeconfig",
        type=Path,
        default=Path(os.getenv("KUBECONFIG", ROOT / "artifacts/p6/kubeconfig")),
    )
    cli.add_argument("--interval", type=float, default=1.5)
    cli.add_argument("--timeout", type=int, default=1800)
    args = cli.parse_args()
    if not 0.25 <= args.interval <= 60 or args.timeout <= 0:
        cli.error("expected a positive timeout and 0.25–60 second sampling interval")
    c = Cluster(
        args.run_id, args.namespace or "ec-p6-" + args.run_id, args.context, args.kubeconfig
    )
    directory = ROOT / "artifacts/p6" / args.run_id / args.scenario
    directory.mkdir(parents=True, exist_ok=False)
    save(
        directory / "experiment.json",
        dict(
            run_id=c.run,
            namespace=c.namespace,
            context=args.context,
            scenario=args.scenario,
            interval_seconds=args.interval,
            timeout_seconds=args.timeout,
        ),
    )
    if args.scenario == "persistence":
        persistence(c, directory)
        return
    if args.scenario == "hosts":
        check_hosts(c, directory)
        return
    trial = Trial(c, directory, args.timeout, args.interval)
    if args.scenario != "observe":
        getattr(trial, args.scenario.replace("-", "_"))()
    if not trial.samples or trial.samples[-1]["status"] != "completed":
        trial.until(lambda r: r["status"] == "completed")
    terminal = trial.samples[-1]
    snapshot = json.loads(
        c.call(
            "exec",
            "deploy/simweb",
            "--",
            "python",
            "-c",
            "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:9108/observations',timeout=5).read().decode())",
        )
    )
    if snapshot["run_id"] != c.run:
        raise ValueError("physical request counters belong to a different run")
    save(directory / "physical-http.json", snapshot)
    save(directory / "final-sample.json", terminal)
    save(
        directory / "kube-events.json",
        [
            {
                k: v
                for k, v in e.items()
                if k
                in (
                    "reason",
                    "message",
                    "firstTimestamp",
                    "lastTimestamp",
                    "count",
                    "involvedObject",
                    "eventTime",
                )
            }
            for e in c.obj("get", "events")["items"]
        ],
    )
    print(f"{c.run} {args.scenario}: {terminal['succeeded']} succeeded; evidence {directory}")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as exc:
        print(exc.stderr, file=sys.stderr)
        raise SystemExit(exc.returncode) from exc
