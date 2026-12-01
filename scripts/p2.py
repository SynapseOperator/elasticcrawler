"""Launch a fixed Compose run and independently score its PostgreSQL export."""

import argparse
import json
import os
import re
import subprocess
import time
import uuid
from pathlib import Path

import psutil

from elasticcrawler.reconcile import reconcile
from elasticcrawler.simweb.audit import export_truth
from elasticcrawler.simweb.model import Config


def wait_workers(environment: dict[str, str], fetchers: int, parsers: int) -> None:
    # A small run can finish before the controller's process returns. Include
    # stopped workers and check the exit code printed by Docker for each ID.
    ids = []
    for service, expected in (("fetcher", fetchers), ("parser", parsers)):
        replicas = subprocess.check_output(
            ["docker", "compose", "ps", "--all", "--quiet", service], env=environment, text=True
        ).splitlines()
        if len(replicas) != expected:
            raise RuntimeError(f"expected {expected} {service} containers, found {len(replicas)}")
        ids.extend(replicas)
    codes = subprocess.check_output(
        ["docker", "wait", *ids], env=environment, text=True
    ).splitlines()
    for container, code in zip(ids, codes, strict=True):
        if code != "0":
            raise RuntimeError(f"worker container {container} exited with code {code}")


def main(*, partitioned: bool = False) -> int:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--run-id", default=f"p{3 if partitioned else 2}-{uuid.uuid4().hex}")
    cli.add_argument("--profile", type=Path, default=Path("configs/small.toml"))
    cli.add_argument("--fetchers", type=int, default=2)
    cli.add_argument("--parsers", type=int, default=2)
    cli.add_argument("--parser-mode", choices=("thread", "process"), default="thread")
    cli.add_argument("--concurrency", type=int, default=8)
    cli.add_argument("--prefetch", type=int, default=8)
    cli.add_argument("--truth", type=Path, help="existing oracle for post-export scoring")
    if partitioned:
        cli.add_argument("--automatic-recovery", action="store_true")
        cli.add_argument("--rate", type=float, default=30)
        cli.add_argument("--scale-to", type=int, help="resize the live fetcher service once")
        cli.add_argument(
            "--scale-after", type=int, default=50, help="minimum completed pages before resizing"
        )
        cli.add_argument("--virtual-nodes", type=int, default=128)
    args = cli.parse_args()
    os.chdir(Path(__file__).resolve().parents[1])
    if min(args.fetchers, args.parsers, args.concurrency, args.prefetch) < 1:
        cli.error("node counts, concurrency and prefetch must be positive")
    target = getattr(args, "scale_to", None)
    if target is not None and (target < 1 or target == args.fetchers or args.scale_after < 1):
        cli.error("select a positive, different Fetcher count and a positive progress threshold")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,96}", args.run_id):
        cli.error("invalid run ID")
    profile = args.profile.resolve().relative_to(Path("configs").resolve())
    profile = (Path("configs") / profile).as_posix()
    environment = {**os.environ, "EC_RUN_ID": args.run_id, "SIMWEB_CONFIG": profile}
    user = ["--user", f"{os.getuid()}:{os.getgid()}"] if os.name == "posix" else []
    controller = ["run", "--rm", "-T", "--no-deps", *user, "controller"]

    def compose(*parts: str, capture: bool = False):
        return subprocess.run(
            ["docker", "compose", *parts],
            check=True,
            text=True,
            encoding="utf-8",
            capture_output=capture,
            env=environment,
        )

    if compose("ps", "-q", "fetcher", "parser", capture=True).stdout.strip():
        cli.error("this Compose project already has active workers; choose a separate project")
    directory = Path("artifacts/runs") / args.run_id
    directory.mkdir(exist_ok=False, parents=True)
    revision = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], text=True, encoding="utf-8"
    ).strip()
    # This revision identifies the worker image and Compose definition. Offline
    # reports, tests and post-run scoring changes do not alter that image.
    if subprocess.check_output(
        [
            "git",
            "status",
            "--porcelain",
            "--",
            "src",
            "configs",
            "Dockerfile",
            ".dockerignore",
            "compose.yaml",
            "requirements-runtime.lock",
        ],
        text=True,
        encoding="utf-8",
    ).strip():
        revision += "+working-tree"
    compose("up", "-d", "--wait", "simweb", "redis", "postgres")
    compose("build", "controller")
    compose(*controller, "migrate")
    compose(
        *controller,
        "run-create",
        "--profile",
        profile,
        "--revision",
        revision,
        "--partitions",
        "64" if partitioned else "1",
        *(["--virtual-nodes", str(args.virtual_nodes)] if partitioned else []),
        *(["--rate", str(args.rate)] if partitioned else []),
        *(["--automatic-recovery"] if partitioned and args.automatic_recovery else []),
        "--parser-mode",
        args.parser_mode,
        "--concurrency",
        str(args.concurrency),
        "--prefetch",
        str(args.prefetch),
    )
    compose(
        "up",
        "-d",
        "--no-deps",
        "--scale",
        f"fetcher={args.fetchers}",
        "--scale",
        f"parser={args.parsers}",
        "fetcher",
        "parser",
    )
    scaled = False
    with (directory / "resources.jsonl").open("w", encoding="utf-8", buffering=1) as log:
        wait = subprocess.Popen(["docker", "compose", *controller, "run-wait"], env=environment)
        try:
            while wait.poll() is None:
                progress = directory / "progress.jsonl"
                if target and not scaled and progress.exists():
                    lines = progress.read_bytes().splitlines(keepends=True)
                    recent = next(
                        (json.loads(line) for line in reversed(lines) if line.endswith(b"\n")), {}
                    )
                    if (
                        recent.get("succeeded", 0) >= args.scale_after
                        and recent.get("outstanding", 0) > 0
                        and recent.get("active_members") == args.fetchers
                    ):
                        before = json.loads(compose(*controller, "partitions", capture=True).stdout)
                        if len(before["desired"]) != 64 or any(
                            before["leases"].get(p, {}).get("node") != owner
                            or not before["leases"][p]["valid"]
                            for p, owner in before["desired"].items()
                        ):
                            # Wait for the initial assignment to settle before measuring a change.
                            time.sleep(0.25)
                            continue
                        containers = compose(
                            "ps", "-q", "fetcher", capture=True
                        ).stdout.splitlines()
                        started = time.time()
                        compose(
                            "up",
                            "-d",
                            "--no-deps",
                            "--no-recreate",
                            "--scale",
                            f"fetcher={target}",
                            "fetcher",
                        )
                        remaining = compose("ps", "-q", "fetcher", capture=True).stdout.splitlines()
                        if len(set(containers) & set(remaining)) != min(args.fetchers, target):
                            raise RuntimeError("Compose replaced a surviving fetcher during scale")
                        event = {
                            "before": before,
                            "progress": recent,
                            "started": started,
                            "finished": time.time(),
                            "from": args.fetchers,
                            "to": target,
                            "containers_before": containers,
                            "containers_after": remaining,
                        }
                        (directory / "scale.json").write_text(
                            json.dumps(event, indent=2) + "\n", encoding="utf-8"
                        )
                        scaled = True
                ids = compose(
                    "ps", "-q", "fetcher", "parser", "simweb", "redis", "postgres", capture=True
                ).stdout.splitlines()
                stats = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    check=False,
                )
                sample = {
                    "time": time.time(),
                    "host_available_bytes": psutil.virtual_memory().available,
                    "containers": [json.loads(s) for s in stats.stdout.splitlines() if s],
                    "docker_stats_exit": stats.returncode,
                }
                log.write(json.dumps(sample) + "\n")
                rows = compose("ps", "-a", "--format", "json", "fetcher", "parser", capture=True)
                if any(
                    r.get("ExitCode") and r.get("State") == "exited"
                    for r in (json.loads(s) for s in rows.stdout.splitlines() if s)
                ):
                    raise RuntimeError(
                        "worker exited with an error; inspect Compose logs and pending work"
                    )
                try:
                    wait.wait(timeout=1 if target and not scaled else 10)
                except subprocess.TimeoutExpired:
                    continue
        finally:
            if wait.poll() is None:
                wait.terminate()
                wait.wait()
    if wait.returncode:
        raise RuntimeError(f"run-wait exited {wait.returncode}; inspect run-status")
    wait_workers(environment, target if scaled else args.fetchers, args.parsers)
    compose(*controller, "export-run")
    truth = args.truth
    if truth is None:
        truth = directory / "truth.jsonl"
        export_truth(Config.from_file(profile), truth)
    start = time.perf_counter()
    report = reconcile(directory, truth)
    if os.name == "nt":
        process_peak = psutil.Process().memory_info().peak_wset
    else:
        import resource
        import sys

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        process_peak = peak if sys.platform == "darwin" else peak * 1024
    (directory / "scoring.json").write_text(
        json.dumps(
            {
                "seconds": time.perf_counter() - start,
                "process_lifetime_peak_rss_bytes": process_peak,
                "truth": str(truth),
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    print(json.dumps(report, indent=2))
    if target and not scaled:
        raise RuntimeError("run finished before the requested live resize")
    if partitioned and report["ok"]:
        from partition_results import audit

        result = audit(directory)
        if not result["ok"]:
            print("Partition audit failed:", [k for k, ok in result["checks"].items() if not ok])
            return 1
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
