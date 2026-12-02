"""E6 controlled, sealed-seed experiment on the P6 kind cluster."""

import argparse
import json
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

import p6
from p6_experiments import Cluster, Trial, active_names, scale_summary
from p6_monitoring import autoscaling
from p6_verify import verify
from p6_workloads import resources
from p7 import read, save
from p7_compose import validate_terminal, window_ms

# Instrument the unmodified P6 export Job. The perf counters surround the actual calls.
TIMED_EXPORT = """
import json, os, time
from pathlib import Path
from elasticcrawler import kube_runtime, reconcile
from elasticcrawler.distributed import __main__ as dist
from elasticcrawler.simweb import audit

times = {}
def time_call(module, name, label):
    original = getattr(module, name)
    def measured(*args, **kwargs):
        start = time.perf_counter()
        result = original(*args, **kwargs)
        times[label] = time.perf_counter() - start
        return result
    setattr(module, name, measured)
time_call(dist, 'main', 'sql_export_seconds')
time_call(audit, 'export_truth', 'truth_seconds')
time_call(reconcile, 'reconcile', 'reconciliation_seconds')
run = os.environ['EC_RUN_ID']
code = kube_runtime.export(run)
Path('/results', run, 'export-times.json').write_text(json.dumps(times))
raise SystemExit(code)
"""


def integrate(rows, start, end, getter):
    """Left-endpoint integral clipped to the same Redis-time observation window."""
    if end <= start or rows[0]["at_ms"] > start or rows[-1]["at_ms"] < end:
        raise ValueError("series does not span integration window")
    total = 0.0
    for row, following in zip(rows, rows[1:]):
        a, b = row["at_ms"], following["at_ms"]
        if b <= a:
            raise ValueError("series is not strictly ordered")
        overlap = min(end, b) - max(start, a)
        if overlap > 0:
            total += getter(row) * overlap / 1000
    return total


def run_trial(run, condition, revision, output, natural=False):
    def manage(action, *extra):
        subprocess.run(
            [
                sys.executable,
                "scripts/p6.py",
                action,
                "--run-id",
                run,
                "--revision",
                revision,
                *extra,
            ],
            check=True,
        )

    ns = p6.namespace(run)
    initial = 4 if condition == "fixed-4" else 1
    fetchers = 3
    started = time.perf_counter()
    tuning = [
        "--demo-parser-delay-ms",
        "0" if natural else "120",
        "--prefetch",
        "1",
        "--parser-workers",
        "1",
    ]
    manage(
        "deploy",
        "--profile",
        "configs/medium.toml",
        "--fetchers",
        str(fetchers),
        "--parsers",
        str(initial),
        *["--create-arg=" + x for x in tuning],
    )
    times = {"deployment_seconds": time.perf_counter() - started}
    c = Cluster(run, ns, p6.CONTEXT, p6.CONFIG)
    inputs = read(p6.OUT / run / "inputs.json")
    objects = {(r["kind"], r["metadata"]["name"]): r for r in resources(**inputs)}
    save(output / "inputs.json", inputs)
    started = time.perf_counter()
    p6.apply([objects["Deployment", s] for s in ("parser", "fetcher")], ns, create=True)
    initial_queue = c.snapshot(external=False)
    if initial_queue["lag"] != 0 or initial_queue["pel"] != 0:
        raise ValueError("new run needs a measurable, empty Parser consumer group")
    save(output / "initial-queue.json", initial_queue)
    if condition == "elastic":
        p6.apply(autoscaling(run, 4, 16, 8), ns, create=True)
        c.call(
            "wait", "--for=condition=Ready", "scaledobject", "--all", "--timeout=120s", timeout=130
        )
    if condition != "elastic" and c.obj("get", "hpa")["items"]:
        raise ValueError("fixed-size control has an HPA")
    trial = Trial(c, output, 1800, 1.5)
    trial.until(
        lambda r: (
            len(active_names(r, "fetcher")) == fetchers
            and len(active_names(r, "parser")) == initial
            and r["deployments"]["parser"]["ready"] == initial
            and r["deployments"]["fetcher"]["ready"] == fetchers
        )
    )
    times["worker_ready_seconds"] = time.perf_counter() - started
    p6.apply([objects["Job", "coordinator"]], ns, create=True)
    terminal = trial.until(lambda r: r["status"] == "completed")
    # Log at least 90 additional seconds so both integrals can use precise common endpoints.
    trial.until(lambda r: r["at_ms"] >= terminal["at_ms"] + 90000, after_close=True)
    exporter = objects["Job", "export"]
    exporter["spec"]["template"]["spec"]["containers"][0]["command"] = [
        "python",
        "-c",
        TIMED_EXPORT,
    ]
    p6.apply([exporter], ns, create=True)
    p6.completed(ns, "export", 360)
    export = output / "export"
    p6.kubectl(
        "cp",
        "--retries=3",
        f"results:/results/{run}",
        export.relative_to(p6.ROOT).as_posix(),
        ns=ns,
        timeout=360,
    )
    times.update(read(export / "export-times.json"))
    state = read(export / "distributed-state.json")
    score = read(export / "reconciliation.json")
    http = read(export / "observations.json")
    zero = validate_terminal(score, state, http, run)
    rows = trial.samples
    progress = [
        json.loads(line) for line in (export / "progress.jsonl").read_text("utf8").splitlines()
    ]
    start, close = window_ms(state["ownership"]["events"], progress[-1], fetchers)
    getters = {
        "desired": lambda r: r["deployments"]["parser"]["desired"],
        "pod": lambda r: sum(
            p["role"] == "parser" and p["phase"] not in ("Succeeded", "Failed")
            for p in r["pods"].values()
        ),
        "session": lambda r: len(active_names(r, "parser")),
    }
    metrics = {
        **zero,
        **times,
        "start_ms": start,
        "close_ms": close,
        "business_seconds": (close - start) / 1000,
        "pages_per_second": 1000 * score["successful_pages"] / (close - start),
        **{k: v for k, v in score.items() if type(v) in (float, int)},
        "duplicate_page_requests": http["duplicate_page_requests"],
        "max_desired": max(getters["desired"](r) for r in rows),
        "max_pods": max(getters["pod"](r) for r in rows),
        "max_ready": max(r["deployments"]["parser"]["ready"] for r in rows),
        "recovered_messages": sum(e["kind"] == "recovered" for e in state["recovery_events"]),
    }
    for key, getter in getters.items():
        for window, end in (("business", close), ("observation", close + 90000)):
            metrics[f"{key}_{window}_seconds"] = integrate(rows, start, end, getter)
    for key in ("lag", "pel", "backlog", "delivery_work"):
        metrics[f"peak_{key}"] = max(r[key] for r in rows if r[key] is not None)
    low = close
    for row in reversed([r for r in rows if start <= r["at_ms"] <= close]):
        if row["delivery_work"] != 0:
            break
        low = row["at_ms"]
    metrics["final_empty_since_start_seconds"] = (low - start) / 1000
    metrics["mean_desired_replicas"] = (
        metrics["desired_business_seconds"] / metrics["business_seconds"]
    )
    metrics["mean_actual_pods"] = metrics["pod_business_seconds"] / metrics["business_seconds"]
    metrics["full_observation_seconds"] = metrics["business_seconds"] + 90
    driver_metrics = read(export / "metrics.json")
    metrics["messages_replayed"] = driver_metrics.get("worker_replays")
    sampled_resources = [
        json.loads(line) for line in (output / "resources.jsonl").read_text("utf8").splitlines()
    ]
    pod_inventory = {r["at_ms"]: r["pods"] for r in rows}
    for role in ("parser", "fetcher", "redis", "postgres", "simweb"):
        for field, suffix, scale in (
            ("cpu_nanocores", "cpu_cores", 1e9),
            ("memory_working_set_bytes", "working_set_bytes", 1),
        ):
            totals = []
            for sample in sampled_resources:
                if start <= sample["at_ms"] <= close:
                    expected = [
                        name
                        for name, pod in pod_inventory[sample["at_ms"]].items()
                        if pod["role"] == role and pod["phase"] not in ("Succeeded", "Failed")
                    ]
                    readings = [sample["pods"].get(name, {}).get(field) for name in expected]
                    if readings and all(v is not None for v in readings):
                        totals.append(sum(readings) / scale)
            metrics[f"{role}_{suffix}_sample_peak"] = max(totals, default=None)
            metrics[f"{role}_{suffix}_sample_mean"] = statistics.fmean(totals) if totals else None
            metrics[f"{role}_{suffix}_complete_samples"] = len(totals)
    if condition == "elastic":
        scaling = scale_summary(rows)
        save(output / "autoscale.json", scaling)
        if not natural and (
            scaling["max_ready"] <= 1
            or not scaling["added_processing_nodes"]
            or any(scaling["final"][key] != 1 for key in ("ready", "actual", "desired"))
            or getters["pod"](rows[-1]) != 1
        ):
            raise ValueError("elastic run did not demonstrate capacity, work and return to minimum")
        metrics.update({k: v for k, v in scaling.items() if k.endswith("_seconds")})
    elif any(getters["desired"](r) != initial for r in rows):
        raise ValueError("fixed replica count changed")
    targets = p6.OUT / run / "export"
    targets.mkdir(exist_ok=True)
    for name in ("reconciliation.json", "distributed-state.json"):
        shutil.copyfile(export / name, targets / name)
    if condition == "elastic":
        verify(run)
        shutil.copyfile(p6.OUT / run / "verified.json", output / "keda-verified.json")
        scaled = c.obj("get", "scaledobject/elasticcrawler-parser")
        hpa = c.obj("get", "hpa/keda-hpa-elasticcrawler-parser")
        save(
            output / "scaling-authority.json",
            {
                "scaledobject_uid": scaled["metadata"]["uid"],
                "trigger_types": [t["type"] for t in scaled["spec"]["triggers"]],
                "hpa_uid": hpa["metadata"]["uid"],
                "owners": hpa["metadata"]["ownerReferences"],
                "target": hpa["spec"]["scaleTargetRef"],
                "minimum": hpa["spec"]["minReplicas"],
                "maximum": hpa["spec"]["maxReplicas"],
            },
        )
    save(
        output / "pod-images.json",
        [
            {
                "pod": p["metadata"]["name"],
                "uid": p["metadata"]["uid"],
                "images": [s["imageID"] for s in p.get("status", {}).get("containerStatuses", [])],
            }
            for p in c.obj("get", "pods")["items"]
        ],
    )
    save(output / "hpa-events.json", c.obj("get", "events"))
    from p6_monitoring_smoke import verify as verify_monitoring

    verify_monitoring(run, require_hpa=condition == "elastic")
    shutil.copyfile(p6.OUT / run / "monitoring-smoke.json", output / "monitoring-smoke.json")
    manage("park")
    save(
        output / "metrics.json",
        dict(
            run_id=run,
            metrics=metrics,
            valid=True,
            evidence=[
                "samples.jsonl",
                "resources.jsonl",
                "inputs.json",
                "initial-queue.json",
                "pod-images.json",
                "monitoring-smoke.json",
                "hpa-events.json",
                "export/reconciliation.json",
                "export/distributed-state.json",
                "export/export-times.json",
                *(
                    ["autoscale.json", "keda-verified.json", "scaling-authority.json"]
                    if condition == "elastic"
                    else []
                ),
            ],
        ),
    )


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--run-id", required=True)
    cli.add_argument("--output", required=True, type=Path)
    cli.add_argument("--condition", required=True, choices=["fixed-1", "fixed-4", "elastic"])
    cli.add_argument("--revision", required=True)
    cli.add_argument(
        "--observe-natural",
        action="store_true",
        help="supplementary no-delay observation outside the primary matrix",
    )
    args = cli.parse_args()
    if args.observe_natural:
        if not args.output.resolve().is_relative_to(p6.ROOT / "artifacts/p7/supplement"):
            cli.error("write the supplementary observation under artifacts/p7/supplement")
        args.output.mkdir(parents=True, exist_ok=False)
    run_trial(
        args.run_id, args.condition, args.revision, args.output.resolve(), args.observe_natural
    )
