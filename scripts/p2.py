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


def main() -> int:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--run-id", default=f"p2-{uuid.uuid4().hex}")
    cli.add_argument("--profile", type=Path, default=Path("configs/small.toml"))
    cli.add_argument("--fetchers", type=int, default=2)
    cli.add_argument("--parsers", type=int, default=2)
    cli.add_argument("--parser-mode", choices=("thread", "process"), default="thread")
    cli.add_argument("--concurrency", type=int, default=8)
    cli.add_argument("--prefetch", type=int, default=8)
    cli.add_argument("--truth", type=Path, help="existing oracle for post-export scoring")
    args = cli.parse_args()
    os.chdir(Path(__file__).resolve().parents[1])
    if min(args.fetchers, args.parsers, args.concurrency, args.prefetch) < 1:
        cli.error("node counts, concurrency and prefetch must be positive")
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
    if subprocess.check_output(
        ["git", "status", "--porcelain"], text=True, encoding="utf-8"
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
    ids = compose(
        "ps", "-q", "fetcher", "parser", "simweb", "redis", "postgres", capture=True
    ).stdout.splitlines()
    with (directory / "resources.jsonl").open("w", encoding="utf-8", buffering=1) as log:
        wait = subprocess.Popen(["docker", "compose", *controller, "run-wait"], env=environment)
        try:
            while wait.poll() is None:
                stats = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    check=True,
                )
                sample = {
                    "time": time.time(),
                    "host_available_bytes": psutil.virtual_memory().available,
                    "containers": [json.loads(s) for s in stats.stdout.splitlines() if s],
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
                    wait.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    continue
        finally:
            if wait.poll() is None:
                wait.terminate()
                wait.wait()
    if wait.returncode:
        raise RuntimeError(f"run-wait exited {wait.returncode}; inspect run-status")
    compose("wait", "fetcher", "parser")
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
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
