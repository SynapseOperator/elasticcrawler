"""Schedule serial P7 experiments. Each attempt has a fresh ID and permanent evidence."""

import argparse
import hashlib
import itertools
import json
import os
import platform
import random
import shutil
import subprocess
import sys
import tomllib
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import psutil

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "artifacts/p7"
MATRIX = ROOT / "experiments/matrix.toml"
EXPERIMENTS = ("E1", "E2A", "E2B", "E3", "E4", "E5", "E5R", "E6", "E7A", "E7B")


def save(path, obj):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2, ensure_ascii=False, allow_nan=False), encoding="utf8")
    tmp.replace(path)


def utc():
    return datetime.now(UTC).isoformat()


def read(path):
    return json.loads(path.read_text(encoding="utf8"))


def capture(*cmd):
    return subprocess.check_output(cmd, text=True, encoding="utf8", cwd=ROOT).strip()


def matrix():
    with MATRIX.open("rb") as src:
        spec = tomllib.load(src)
    for key in EXPERIMENTS:
        group = spec[key]
        if key == "E5":
            group["conditions"] = [
                f"{t}-{a}" for t, a in itertools.product(group["transitions"], group["algorithms"])
            ]
        if not group["conditions"] or len(set(group["conditions"])) != len(group["conditions"]):
            raise ValueError(f"Invalid conditions for {key}")
    return spec


def schedule(spec, selected, condition=None, replicate=None):
    for exp in selected:
        for rep in range(1, spec["replicates"] + 1):
            if replicate is not None and rep != replicate:
                continue
            conditions = list(spec[exp]["conditions"])
            random.Random(f"{spec['order_seed']}/{exp}/{rep}").shuffle(conditions)
            for cond in conditions:
                if condition is None or cond == condition:
                    yield exp, cond, rep


def verified(directory):
    result = read(directory / "metrics.json")
    return (
        result["valid"] is True
        and bool(result["metrics"])
        and bool(result["evidence"])
        and all((directory / name).is_file() for name in result["evidence"])
    )


def ensure_workloads_stopped(record):
    """A failed controller can leave an experiment running on the shared host."""
    study, run = record["experiment_id"], record["run_id"]
    if study in {"E1", "E3", "E4", "E4TTL", "E5R"}:
        active = capture(
            "docker",
            "ps",
            "-q",
            "--filter",
            f"label=com.docker.compose.project=elasticcrawler-p7-{run}",
        )
    elif study in {"E7A", "E7B"}:
        active = capture(
            "docker",
            "ps",
            "-q",
            "--filter",
            "label=ec.p7=e7",
            "--filter",
            f"name=^/ec-p7-e7-{run}$",
        )
    elif study == "E6":
        # The retained results Pod sleeps indefinitely in a parked namespace.
        # Include Pending work as well as running resources during a failed deploy.
        active = capture(
            "kubectl",
            "--kubeconfig",
            "artifacts/p6/kubeconfig",
            "--context",
            "kind-elasticcrawler-p6",
            "-n",
            f"ec-p6-{run}",
            "get",
            "pods",
            "-l",
            "app.kubernetes.io/name!=results",
            "--field-selector=status.phase!=Succeeded,status.phase!=Failed",
            "-o",
            "name",
        )
    else:
        return
    if active:
        raise RuntimeError(
            f"Unfinished {run} still owns active workloads; inspect it before measuring"
        )


def reconcile_interrupted():
    """Run under the schedule lock. A child can outlive a killed scheduler."""
    pending = []
    for path in itertools.chain(
        OUT.glob("E*/*/r*/*/trial.json"),
        OUT.glob("supplement/e4-ttl/*/r*/*/trial.json"),
    ):
        record = read(path)
        if record["status"] == "running":
            pending.append((path, record))
        elif record["status"] == "failed":
            ensure_workloads_stopped(record)
    if not pending:
        return
    # Older attempts have no stored PID. Each runner receives its unique output
    # directory as an argument; compare full arguments, including on Windows.
    processes = list(psutil.process_iter(["pid", "cmdline", "create_time"]))
    for path, record in pending:
        output_arg = os.path.normcase(str(path.parent.resolve()))
        for process in processes:
            info = process.info
            if (
                info["pid"] == record.get("child_pid")
                and info["create_time"] == record.get("child_create_time")
            ) or any(os.path.normcase(arg) == output_arg for arg in info["cmdline"] or ()):
                raise RuntimeError(f"Existing trial {record['run_id']} still has a live runner")
        result_path = path.parent / "metrics.json"
        if result_path.is_file() and verified(path.parent):
            result = read(result_path)
            if result.get("run_id", record["run_id"]) != record["run_id"]:
                raise ValueError(f"Recovered result belongs to another run: {path}")
            record.update(
                status="valid",
                end_utc=datetime.fromtimestamp(result_path.stat().st_mtime, UTC).isoformat(),
                recovered_metadata=True,
            )
        else:
            ensure_workloads_stopped(record)
            record.update(
                status="interrupted",
                reason="scheduler stopped before the trial produced valid evidence",
            )
        save(path, record)


@contextmanager
def exclusive():
    # OS releases the lock if the scheduling process dies.
    with (OUT / "experiment.lock").open("a+b") as lock:
        lock.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def command(exp, cond, rep, run, out, spec):
    python = sys.executable
    identity = ["--run-id", run, "--output", str(out)]
    if exp in ("E1", "E3", "E4", "E5R"):
        return [
            python,
            "scripts/p7_compose.py",
            "--experiment",
            exp,
            "--condition",
            cond,
            *identity,
        ]
    if exp.startswith("E2"):
        return [
            python,
            "scripts/p7_e2.py",
            "one",
            "--condition",
            cond,
            "--corpus",
            str(OUT / "E2/input/corpus.jsonl"),
            "--output",
            str(out),
        ]
    if exp == "E5":
        return [python, "scripts/p7_hash.py", "--condition", cond, "--rep", str(rep), *identity]
    if exp == "E6":
        return [
            python,
            "scripts/p7_kube.py",
            "--condition",
            cond,
            "--revision",
            spec["application_revision"],
            *identity,
        ]
    cmd = [
        python,
        "scripts/p7_e7.py",
        "micro" if exp == "E7A" else "crawl",
        "--mode",
        cond,
        "--rep",
        str(rep),
        "--run-id",
        run,
        "--out",
        str(out),
    ]
    return cmd if exp == "E7A" else [*cmd, "--config", spec[exp]["profile"]]


def environment():
    import importlib.metadata as packages

    return dict(
        observed_at=utc(),
        platform=platform.platform(),
        python=sys.version,
        cpu=platform.processor(),
        logical_cpus=psutil.cpu_count(),
        physical_cores=psutil.cpu_count(False),
        memory_bytes=psutil.virtual_memory().total,
        free_disk_bytes=shutil.disk_usage(ROOT).free,
        cpu_temperature_c=None,
        thermal_throttling=None,
        docker=json.loads(
            capture(
                "docker",
                "info",
                "--format",
                '{"server":"{{.ServerVersion}}","cores":{{.NCPU}},"memory_bytes":{{.MemTotal}}}',
            )
        ),
        compose=capture("docker", "compose", "version"),
        running_containers=capture(
            "docker", "ps", "--format", "{{.Names}} {{.Image}}"
        ).splitlines(),
        kubernetes=json.loads(
            capture("kubectl", "--kubeconfig", "artifacts/p6/kubeconfig", "version", "-o", "json")
        ),
        nodes=capture(
            "kubectl", "--kubeconfig", "artifacts/p6/kubeconfig", "get", "nodes", "-o", "wide"
        ).splitlines(),
        keda_image=capture(
            "kubectl",
            "--kubeconfig",
            "artifacts/p6/kubeconfig",
            "-n",
            "keda",
            "get",
            "deploy",
            "keda-operator",
            "-o",
            "jsonpath={.spec.template.spec.containers[0].image}",
        ),
        packages={
            p: packages.version(p) for p in ("redis", "aiohttp", "lxml", "psutil", "psycopg")
        },
    )


def execute(spec, exp, cond, rep):
    parent = OUT / exp / cond / f"r{rep}"
    fingerprint = hashlib.sha256(MATRIX.read_bytes()).hexdigest()
    for path in sorted(parent.glob("*/trial.json")):
        old = read(path)
        if old["status"] == "valid":
            if old["matrix_sha256"] != fingerprint or not verified(path.parent):
                raise ValueError(f"Previously valid evidence/configuration changed: {path}")
            return "existing"
    run = f"p7-{exp.lower()}-{cond}-{rep}-{uuid.uuid4().hex[:7]}"
    out = parent / run
    out.mkdir(parents=True)
    cmd = command(exp, cond, rep, run, out, spec)
    profile = spec[exp]["profile"]
    row = dict(
        experiment_id=exp,
        condition_id=cond,
        replicate=rep,
        trial_id=f"{exp}/{cond}/{rep}",
        run_id=run,
        code_revision=capture("git", "rev-parse", "HEAD"),
        application_revision=spec["application_revision"],
        profile=profile,
        profile_sha256=hashlib.sha256((ROOT / profile).read_bytes()).hexdigest()
        if (ROOT / profile).is_file()
        else None,
        seed=20261130 if exp != "E7A" else rep * 101,
        parameters=cmd[2:],
        image_ref=spec["application_revision"]
        if exp in ("E1", "E3", "E4", "E5R", "E6")
        else ("redis:8.4.8" if exp.startswith("E7") else None),
        matrix_sha256=fingerprint,
        start_utc=utc(),
        status="running",
        timing="business: first nonempty assignment to coordinator terminal Redis sample"
        if exp in ("E1", "E3", "E4", "E5R", "E6")
        else "operation windows defined in experiments/protocol.md",
    )
    save(out / "trial.json", row)
    with (OUT / "execution-order.jsonl").open("a", encoding="utf8") as f:
        f.write(
            json.dumps(
                {
                    k: row[k]
                    for k in ("experiment_id", "condition_id", "replicate", "run_id", "start_utc")
                }
            )
            + "\n"
        )
    print(f"{utc()} start {run}", flush=True)
    try:
        with (out / "stdout.log").open("wb") as f:
            child = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, cwd=ROOT)
            row["child_pid"] = child.pid
            try:
                row["child_create_time"] = psutil.Process(child.pid).create_time()
            except psutil.NoSuchProcess:
                pass  # A short deterministic trial may already have exited.
            save(out / "trial.json", row)
            code = child.wait()
            if code:
                raise subprocess.CalledProcessError(code, cmd)
        if not verified(out):
            raise ValueError("invalid result or missing raw evidence")
        row["status"] = "valid"
    except (subprocess.SubprocessError, OSError, ValueError, KeyError) as exc:
        row.update(status="failed", reason=str(exc))
    finally:
        row["end_utc"] = utc()
        save(out / "trial.json", row)
    print(f"{utc()} {row['status']} {run}", flush=True)
    return row["status"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["run", "status", "environment", "verify", "analyze"])
    parser.add_argument("--experiment", nargs="+", choices=EXPERIMENTS)
    parser.add_argument("--condition")
    parser.add_argument("--rep", type=int, choices=[1, 2, 3])
    args = parser.parse_args()
    spec = matrix()
    targets = list(schedule(spec, args.experiment or EXPERIMENTS, args.condition, args.rep))
    if not targets:
        parser.error("no matching matrix entry")
    if args.action != "status":
        OUT.mkdir(parents=True, exist_ok=True)
    if args.action == "environment":
        save(OUT / "environment.json", environment())
    elif args.action == "status":
        selected = set(targets)
        for exp in args.experiment or EXPERIMENTS:
            rows = [
                r
                for p in (OUT / exp).glob("*/*/*/trial.json")
                if ((r := read(p))["experiment_id"], r["condition_id"], r["replicate"]) in selected
            ]
            print(
                exp,
                sum(t[0] == exp for t in targets),
                "planned",
                *(
                    f"{sum(r['status'] == s for r in rows)} {s}"
                    for s in ("valid", "failed", "interrupted", "running")
                ),
            )
    elif args.action in ("verify", "analyze"):
        cmd = [
            sys.executable,
            "scripts/p7_analysis.py",
            "--root",
            str(OUT),
            "--output",
            str(OUT / "summary"),
        ]
        cmd += (
            ["--require-complete"]
            if args.action == "verify"
            else ["--figures", str(OUT / "figures")]
        )
        subprocess.run(cmd, check=True)
    else:
        with exclusive():
            reconcile_interrupted()
            for exp, cond, rep in targets:
                if exp.startswith("E2") and not (OUT / "E2/input/corpus.jsonl").is_file():
                    subprocess.run(
                        [
                            sys.executable,
                            "scripts/p7_e2.py",
                            "prepare",
                            "--corpus",
                            str(OUT / "E2/input/corpus.jsonl"),
                        ],
                        check=True,
                    )
                if execute(spec, exp, cond, rep) == "failed":
                    raise SystemExit(
                        "Stopped at failed attempt; inspect stdout.log before resuming"
                    )


if __name__ == "__main__":
    main()
