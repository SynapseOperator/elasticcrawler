"""Operate the dedicated local kind cluster. One namespace contains one immutable crawl."""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "artifacts/p6"
CLUSTER = "elasticcrawler-p6"
CONTEXT = f"kind-{CLUSTER}"
CONFIG = OUT / "kubeconfig"
NODE_IMAGE = (
    "kindest/node:v1.36.4@sha256:099e049362a1526b2db71494e1947aae99bd16290d7c895f2b7ea312e3cbfaed"
)
KEDA_VERSION = "2.21.0"
LABEL = "elasticcrawler.io/run"


def binary(name):
    local = OUT / "bin" / (name + ".exe" if os.name == "nt" else name)
    return str(local) if local.exists() else shutil.which(name) or name


def shell(*args, data=None, timeout=120, quiet=False, env=None):
    result = subprocess.run(
        [str(a) for a in args],
        input=data,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        env=env,
        cwd=ROOT,
    )
    if result.returncode:
        # Kubernetes errors on an invalid Secret can include its entire payload.
        raise RuntimeError(
            "Kubernetes Secret operation failed"
            if quiet
            else result.stderr.strip() or result.stdout.strip()
        )
    return result.stdout.strip()


def kubectl(*args, ns=None, **kwargs):
    scope = ["-n", ns] if ns else []
    return shell("kubectl", "--kubeconfig", CONFIG, "--context", CONTEXT, *scope, *args, **kwargs)


def guard_cluster():
    names = json.loads(kubectl("get", "nodes", "-o", "json"))["items"]
    if not names or not all(n["metadata"]["name"].startswith(f"{CLUSTER}-") for n in names):
        raise SystemExit("Expected the project kind nodes")
    label = shell(
        "docker",
        "inspect",
        "--format",
        '{{index .Config.Labels "io.x-k8s.kind.cluster"}}',
        f"{CLUSTER}-control-plane",
    )
    if label != CLUSTER:
        raise SystemExit("Dedicated kind control plane not found")


def apply(items, ns, *, create=False, secret=False):
    if items:
        kubectl(
            "create" if create else "apply",
            "-f",
            "-",
            ns=ns,
            data=json.dumps({"apiVersion": "v1", "kind": "List", "items": items}),
            quiet=secret,
        )


def completed(ns, job, timeout):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        status = json.loads(kubectl("get", f"job/{job}", "-o", "json", ns=ns)).get("status", {})
        for condition in status.get("conditions", []):
            if condition["status"] == "True":
                if condition["type"] == "Complete":
                    return
                if condition["type"] == "Failed":
                    raise RuntimeError(f"{ns}/job/{job} failed; inspect its logs")
        time.sleep(2)
    raise TimeoutError(f"{ns}/job/{job} after {timeout}s")


def namespace(run_id):
    if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,49}[a-z0-9])?", run_id):
        raise ValueError("run-id must be a lowercase DNS label of at most 51 characters")
    return f"ec-p6-{run_id}"


def manifest_inputs(args):
    profile = (ROOT / args.profile).resolve()
    if profile.parent != ROOT / "configs" or profile.suffix != ".toml" or not profile.is_file():
        raise ValueError("select a project configs/*.toml profile")
    # The namespace, source revision, profile and protocol are fixed by the runner.
    allowed = {
        "--seed",
        "--parser-mode",
        "--parser-workers",
        "--prefetch",
        "--concurrency",
        "--per-host",
        "--rate",
        "--timeout",
        "--retries",
        "--max-depth",
        "--max-pages",
        "--per-host-pages",
        "--max-url-length",
        "--high-water",
        "--low-water",
        "--virtual-nodes",
        "--heartbeat-ms",
        "--member-ttl-ms",
        "--lease-ttl-ms",
        "--renew-ms",
        "--drain-ms",
        "--demo-parser-delay-ms",
    }
    tuning = args.create_arg
    if len(tuning) % 2 or any(
        flag not in allowed or value.startswith("--")
        for flag, value in zip(tuning[::2], tuning[1::2], strict=False)
    ):
        raise ValueError("pass explicit run-create tuning options in flag/value pairs")
    return dict(
        run_id=args.run_id,
        revision=args.revision,
        profile=profile.relative_to(ROOT).as_posix(),
        fetchers=args.fetchers,
        parsers=args.parsers,
        create_args=args.create_arg,
    )


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument(
        "command",
        choices="cluster-up cluster-status install-keda build-images deploy run wait status scale-fetchers export reconcile port-forward stop-run park".split(),
    )
    cli.add_argument("--run-id")
    cli.add_argument("--revision", default=None)
    cli.add_argument("--profile", default="configs/small.toml")
    cli.add_argument("--fetchers", type=int, default=2)
    cli.add_argument("--parsers", type=int, default=2)
    cli.add_argument("--autoscale", action="store_true")
    cli.add_argument("--max-parsers", type=int, default=6)
    cli.add_argument("--lag-target", type=int, default=32)
    cli.add_argument("--pending-target", type=int, default=32)
    cli.add_argument(
        "--create-arg",
        action="append",
        default=[],
        help="one run-create argument, e.g. --create-arg=--prefetch --create-arg=4",
    )
    cli.add_argument("--timeout", type=int, default=1200)
    cli.add_argument("--service", choices=["observer", "prometheus", "grafana"], default="observer")
    cli.add_argument("--port", type=int)
    args = cli.parse_args()
    cmd = args.command
    OUT.mkdir(parents=True, exist_ok=True)
    if cmd == "cluster-up":
        if CLUSTER not in shell(binary("kind"), "get", "clusters").splitlines():
            print(
                shell(
                    binary("kind"),
                    "create",
                    "cluster",
                    "--name",
                    CLUSTER,
                    "--config",
                    ROOT / "deploy/kubernetes/kind.yaml",
                    "--image",
                    NODE_IMAGE,
                    "--kubeconfig",
                    CONFIG,
                    "--wait",
                    "3m",
                    timeout=600,
                )
            )
        elif not CONFIG.exists():
            shell(binary("kind"), "export", "kubeconfig", "--name", CLUSTER, "--kubeconfig", CONFIG)
    guard_cluster()
    if cmd in {"cluster-up", "cluster-status"}:
        print(kubectl("get", "nodes", "-o", "wide"))
        return
    if cmd == "install-keda":
        print(
            shell(
                binary("helm"),
                "upgrade",
                "--install",
                "keda",
                "keda",
                "--repo",
                "https://kedacore.github.io/charts",
                "--version",
                KEDA_VERSION,
                "--kubeconfig",
                CONFIG,
                "--kube-context",
                CONTEXT,
                "-n",
                "keda",
                "--create-namespace",
                "--wait",
                "--timeout",
                "6m",
                timeout=410,
            )
        )
        print(kubectl("get", "apiservice/v1beta1.external.metrics.k8s.io"))
        return
    args.revision = args.revision or shell("git", "rev-parse", "HEAD")
    if cmd == "build-images":
        for target in ("crawler", "simweb"):
            image = f"elasticcrawler/{target}:{args.revision}"
            shell("docker", "build", "--target", target, "-t", image, ".", timeout=600)
            print(
                shell(binary("kind"), "load", "docker-image", "--name", CLUSTER, image, timeout=300)
            )
        return
    if not args.run_id:
        cli.error("provide --run-id for a run-scoped operation")
    ns = namespace(args.run_id)
    directory = OUT / args.run_id
    existing = kubectl("get", "namespace", ns, "--ignore-not-found", "-o", "json")
    if existing and json.loads(existing)["metadata"].get("labels", {}).get(LABEL) != args.run_id:
        raise SystemExit("Namespace exists without this experiment's identity")
    if not existing and cmd != "deploy":
        raise SystemExit("Run namespace does not exist")
    if cmd == "deploy":
        from p6_monitoring import monitoring
        from p6_workloads import resources, secrets

        inputs = manifest_inputs(args)
        if min(args.fetchers, args.parsers) < 1:
            cli.error("positive worker counts required")
        objects = resources(**inputs)
        fingerprint = hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()
        if not existing:
            apply(
                [
                    {
                        "apiVersion": "v1",
                        "kind": "Namespace",
                        "metadata": {
                            "name": ns,
                            "labels": {LABEL: args.run_id},
                            "annotations": {"elasticcrawler.io/config": fingerprint},
                        },
                    }
                ],
                None,
                create=True,
            )
        elif (
            json.loads(existing)["metadata"]["annotations"].get("elasticcrawler.io/config")
            != fingerprint
        ):
            raise SystemExit("Use a new run-id for changed initialization parameters")
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "inputs.json").write_text(json.dumps(inputs, indent=2), encoding="utf-8")
        generated = secrets(args.run_id)
        names = {
            ref.removeprefix("secret/")
            for ref in kubectl("get", "secrets", "-o", "name", ns=ns).splitlines()
        }
        required = {s["metadata"]["name"] for s in generated}
        if names & required and not required <= names:
            raise SystemExit(
                "Credential set incomplete; preserved the existing namespace for inspection"
            )
        if not required <= names:
            apply(generated, ns, create=True, secret=True)
        delayed = {"migrate", "initialize", "coordinator", "export", "parser", "fetcher"}
        apply([r for r in objects if r["metadata"]["name"] not in delayed], ns)
        for component in ("statefulset/redis", "statefulset/postgres", "deployment/simweb"):
            print(kubectl("rollout", "status", component, "--timeout=240s", ns=ns, timeout=250))
        for job in ("migrate", "initialize"):
            apply([r for r in objects if r["kind"] == "Job" and r["metadata"]["name"] == job], ns)
            completed(ns, job, 180)
        monitors = monitoring(args.run_id, f"elasticcrawler/crawler:{args.revision}")
        apply(monitors, ns)
        for name in ("observer", "prometheus", "grafana"):
            print(
                kubectl(
                    "rollout", "status", f"deployment/{name}", "--timeout=240s", ns=ns, timeout=250
                )
            )
        print(f"Initialized {ns}; use run to start work")
        return
    if cmd == "status":
        print(kubectl("get", "deploy,sts,job,pod,pvc", "-o", "wide", ns=ns))
        return
    if cmd == "port-forward":
        remote, local = {
            "observer": (8080, 28081),
            "prometheus": (9090, 29090),
            "grafana": (3000, 23000),
        }[args.service]
        subprocess.run(
            [
                "kubectl",
                "--kubeconfig",
                str(CONFIG),
                "--context",
                CONTEXT,
                "-n",
                ns,
                "port-forward",
                "--address",
                "127.0.0.1",
                f"svc/{args.service}",
                f"{args.port or local}:{remote}",
            ],
            check=True,
        )
        return
    if cmd == "scale-fetchers":
        if args.fetchers < 1:
            cli.error("keep at least one Fetcher")
        print(kubectl("scale", "deployment/fetcher", f"--replicas={args.fetchers}", ns=ns))
        return
    if cmd == "wait":
        completed(ns, "coordinator", args.timeout)
        return
    inputs = json.loads((directory / "inputs.json").read_text(encoding="utf-8"))
    from p6_workloads import resources

    objects = resources(**inputs)
    if cmd == "stop-run":
        job = next(r for r in objects if r["metadata"]["name"] == "initialize")
        job["metadata"]["name"] = "cancel"
        container = job["spec"]["template"]["spec"]["containers"][0]
        container["command"] = ["python", "-m", "elasticcrawler.distributed", "run-cancel"]
        apply([job], ns)
        completed(ns, "cancel", 60)
        return
    if cmd == "park":
        status = kubectl(
            "exec",
            "redis-0",
            "--",
            "redis-cli",
            "--raw",
            "HGET",
            f"ec:{{{args.run_id}}}:meta",
            "status",
            ns=ns,
        )
        if status not in {"completed", "cancelled", "canceled"}:
            raise SystemExit("Park requires a closed or explicitly cancelled experiment")
        if status == "completed" and not (directory / "export/reconciliation.json").exists():
            raise SystemExit("Export the closed run before parking its namespace")
        kubectl("delete", "scaledobject/elasticcrawler-parser", "--ignore-not-found", ns=ns)
        kubectl("scale", "deployment", "--all", "--replicas=0", ns=ns)
        kubectl("scale", "statefulset", "--all", "--replicas=0", ns=ns)
        print(f"Parked {ns}; persistent volumes and evidence retained")
        return
    if cmd == "run":
        # Start a Deployment once. Re-applying spec.replicas can override a live HPA.
        for component in ("parser", "coordinator", "fetcher"):
            matches = [r for r in objects if r["metadata"]["name"] == component]
            r = matches[0]
            if not kubectl("get", r["kind"], component, "--ignore-not-found", "-o", "name", ns=ns):
                apply(matches, ns, create=True)
            if component == "parser" and args.autoscale:
                from p6_monitoring import autoscaling

                groups = json.loads(
                    kubectl(
                        "exec",
                        "redis-0",
                        "--",
                        "redis-cli",
                        "--json",
                        "XINFO",
                        "GROUPS",
                        f"ec:{{{args.run_id}}}:pages",
                        ns=ns,
                    )
                )
                if not any(
                    g["name"] == "parsers" and isinstance(g.get("lag"), int) and g["lag"] >= 0
                    for g in groups
                ):
                    raise SystemExit("Parser group requires measurable lag before enabling KEDA")
                apply(
                    autoscaling(
                        args.run_id, args.max_parsers, args.lag_target, args.pending_target
                    ),
                    ns,
                )
                print(
                    kubectl(
                        "wait",
                        "--for=condition=Ready",
                        "scaledobject",
                        "--all",
                        "--timeout=90s",
                        ns=ns,
                    )
                )
        return
    target = directory / "export"
    if cmd == "export":
        completed(ns, "coordinator", args.timeout)
        apply([r for r in objects if r["metadata"]["name"] == "export"], ns)
        completed(ns, "export", args.timeout)
        # Relative destination avoids interpreting a Windows drive letter as a second pod.
        print(
            kubectl(
                "cp",
                "--retries=3",
                f"results:/results/{args.run_id}",
                target.relative_to(ROOT).as_posix(),
                ns=ns,
                timeout=args.timeout,
            )
        )
    else:
        from elasticcrawler.reconcile import reconcile
        from elasticcrawler.simweb.audit import export_truth
        from elasticcrawler.simweb.model import Config

        truth = directory / "oracle/truth.jsonl"
        export_truth(Config.from_file(ROOT / inputs["profile"]), truth)
        print(json.dumps(reconcile(target, truth), indent=2))
    result = json.loads((target / "reconciliation.json").read_text(encoding="utf-8"))
    if not result["ok"]:
        raise SystemExit("Independent reconciliation found differences")
    print(f"Verified {args.run_id} SQL export in {target}")


if __name__ == "__main__":
    main()
