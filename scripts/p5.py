"""Observe a real P4 crawl, preserving the business runner's SQL export and oracle."""

import argparse
import json
import os
import re
import subprocess
import sys
import time
import uuid
from http.client import HTTPException
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from elasticcrawler.simweb.model import Config


def save(path: Path, data) -> None:
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def read_url(url: str, *, timeout: int = 4):
    with urlopen(url, timeout=timeout) as response:
        return json.load(response)


def store_load(compose) -> dict:
    info = compose("exec", "-T", "redis", "redis-cli", "INFO")
    fields = dict(line.split(":", 1) for line in info.splitlines() if ":" in line)
    sql = compose(
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "elasticcrawler",
        "-At",
        "-c",
        "SELECT row_to_json(s) FROM (SELECT xact_commit,xact_rollback,tup_returned,tup_fetched "
        "FROM pg_stat_database WHERE datname=current_database()) s",
    )
    return dict(
        at=time.time(),
        redis_commands=int(fields["total_commands_processed"]),
        redis_cpu_seconds=float(fields["used_cpu_sys"]) + float(fields["used_cpu_user"]),
        redis_memory_bytes=int(fields["used_memory"]),
        postgres=json.loads(sql),
    )


def verify_export(
    run: str, expected_pages: int, console: str | None, prom: str | None, start: float
):
    evidence = Path("artifacts/p5") / run
    output = Path("artifacts/runs") / run
    scored = json.loads((output / "reconciliation.json").read_text(encoding="utf-8"))
    metrics = json.loads((output / "metrics.json").read_text(encoding="utf-8"))
    terminal = json.loads((output / "distributed-state.json").read_text(encoding="utf-8"))
    reliability = {
        k: terminal["redis"][k]
        for k in (
            "outstanding",
            "frontier_lag",
            "frontier_pending",
            "pages_lag",
            "pages_pending",
            "pages_backlog",
            "frontier_bindings",
            "parser_bindings",
            "recovering_pages",
            "recovering_frontier",
        )
    }
    reliability["outbox_pending"] = terminal["postgres"]["outbox_pending"]
    if not scored["ok"] or scored["target_pages"] != expected_pages or any(reliability.values()):
        raise ValueError("incomplete independently reconciled run")
    if console:
        # SQL export and scoring can finish between two Observer samples.
        deadline = time.monotonic() + 30 + 2 * float(os.getenv("EC_SQL_SECONDS", "10"))
        while True:
            snapshot = read_url(f"{console}/api/runs/{run}")
            score = snapshot["results"]["reconciliation"]
            if score and score["ok"] and snapshot["postgres"].get("pages") == expected_pages:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError("Observer has not sampled the scored SQL export")
            time.sleep(1)
        save(evidence / "terminal.json", snapshot)
        save(evidence / "targets.json", read_url(f"{prom}/api/v1/targets"))
        # Retain the actual selected run's scraped series; missing timestamps stay missing.
        window = int(time.time() - start) + 5
        query = urlencode({"query": '{run_id="' + run + '"}[' + str(window) + "s]"})
        save(evidence / "range.json", read_url(f"{prom}/api/v1/query?{query}", timeout=30))
        query = urlencode({"query": f'up{{job="elasticcrawler"}}[{window}s]'})
        save(evidence / "scrapes.json", read_url(f"{prom}/api/v1/query?{query}"))
    save(
        evidence / "result.json",
        dict(
            run_id=run,
            scoring=scored,
            terminal=reliability,
            elapsed_seconds=metrics["elapsed_seconds"],
            pages_per_second=metrics["pages_per_second"],
        ),
    )
    print(
        f"{run}: {scored['successful_pages']} pages, {scored['observed_edges']} edges; {evidence}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario",
        choices=("crawl", "resize", "faults", "backpressure", "isolation"),
        default="crawl",
    )
    parser.add_argument("--run-id", default="p5-" + uuid.uuid4().hex[:16])
    # The P4 runner enforces its own project namespace before signalling a container.
    parser.add_argument("--project", default="elasticcrawler-p4-p5-demo")
    parser.add_argument("--profile", type=Path, default=Path("configs/demo.toml"))
    parser.add_argument("--fetchers", type=int, default=2)
    parser.add_argument("--parsers", type=int, default=2)
    parser.add_argument("--rate", type=float, default=30)
    parser.add_argument("--truth", type=Path, help="oracle used only after export")
    parser.add_argument("--without-monitoring", action="store_true")
    args = parser.parse_args()
    os.chdir(Path(__file__).resolve().parents[1])
    if not re.fullmatch(r"elasticcrawler-p4-p5-[a-z0-9-]+", args.project):
        parser.error("select a dedicated elasticcrawler-p4-p5-* Compose project")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", args.run_id):
        parser.error("invalid run ID")
    if args.without_monitoring and args.scenario != "crawl":
        parser.error("use the crawl scenario for an unmonitored comparison")
    if min(args.fetchers, args.parsers) < 2 or args.rate <= 0:
        parser.error("at least two workers per role and a positive request rate are required")
    profile = args.profile.resolve().relative_to(Path("configs").resolve())
    profile = (Path("configs") / profile).as_posix()
    config = Config.from_file(profile)
    fault = args.scenario in {"faults", "backpressure", "isolation"}
    run = args.run_id
    env = {
        **os.environ,
        "COMPOSE_PROJECT_NAME": args.project,
        "EC_RUN_ID": run,
        "SIMWEB_CONFIG": profile,
        "EC_OBSERVE_RUN": run,
        "EC_OBSERVATION_PORT": "9108",
        "EC_TARGET_PAGES": str(config.pages),
    }
    env.setdefault("SIMWEB_PORT", "0")
    env["P4_SIMWEB_PORT"] = env["SIMWEB_PORT"]

    def compose(*parts):
        return subprocess.check_output(
            ["docker", "compose", *parts], env=env, text=True, encoding="utf-8"
        ).strip()

    def observe(operation):
        command = [sys.executable, "scripts/observe.py", operation]
        if operation == "smoke":
            command += ["--output", str(evidence / "smoke.json")]
        subprocess.run(command, env=env, check=True)

    def address(service, port):
        return "http://" + compose("port", service, port)

    if compose("ps", "-q", "fetcher", "parser"):
        parser.error("another crawl is active in the selected project")
    evidence = Path("artifacts/p5") / run
    evidence.mkdir(parents=True, exist_ok=False)
    console = prom = None
    start = time.time()
    save(
        evidence / "config.json",
        dict(
            run_id=run,
            project=args.project,
            profile=profile,
            scenario=args.scenario,
            fetchers=args.fetchers,
            parsers=args.parsers,
            monitoring=not args.without_monitoring,
            rate=args.rate if not fault else 30,
            partitions=64,
            automatic_recovery=True,
            delay_ms=config.delay_ms,
        ),
    )
    compose("up", "--build", "--wait", "-d", "simweb", "redis", "postgres")
    if args.without_monitoring:
        if compose("ps", "-q", "observer", "prometheus", "grafana"):
            observe("down")
    else:
        observe("up")
        console = address("observer", "8080")
        prom = address("prometheus", "9090")
        save(
            evidence / "addresses.json",
            dict(console=console, prometheus=prom, grafana=address("grafana", "3000")),
        )

    command = [
        sys.executable,
        "scripts/p4.py" if fault else "scripts/p3.py",
        "--run-id",
        run,
        "--profile",
        profile,
        "--fetchers",
        str(args.fetchers),
        "--parsers",
        str(args.parsers),
    ]
    if fault:
        command += [
            "--project",
            args.project,
            "--scenario",
            "backpressure" if args.scenario == "backpressure" else "consecutive",
            "--after",
            "12",
        ]
        command.append(
            "--observe-watermark" if args.scenario == "backpressure" else "--gate-consecutive"
        )
    else:
        command += ["--automatic-recovery", "--rate", str(args.rate)]
    if args.truth:
        command += ["--truth", str(args.truth)]
    save(evidence / "load-before.json", store_load(compose))
    actions = []
    next_resources = 0.0
    outage_at = None
    samples = evidence / "samples.jsonl"
    with (
        (evidence / "business.log").open("w", encoding="utf-8") as log,
        samples.open("w", encoding="utf-8") as points,
    ):
        child = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT)
        while child.poll() is None:
            now = time.time()
            point = dict(at=now)
            snapshot = {}
            if not args.without_monitoring:
                try:
                    snapshot = read_url(f"{console}/api/runs/{run}")
                    point.update(snapshot)
                    point["events"] = read_url(f"{console}/api/runs/{run}/events?limit=40")
                except (HTTPException, OSError, ValueError) as exc:
                    point["observer_error"] = (
                        str(exc.reason) if isinstance(exc, URLError) else type(exc).__name__
                    )
            points.write(json.dumps(point, separators=(",", ":")) + "\n")
            points.flush()
            if args.scenario == "resize":
                summary = snapshot.get("summary", {})
                completed = summary.get("succeeded") or 0
                threshold = config.pages * (0.1 if not actions else 0.48)
                if (
                    len(actions) < 2
                    and completed >= threshold
                    and summary.get("outstanding", 0) > 0
                ):
                    count = args.fetchers + (1 if not actions else 0)
                    before = compose("ps", "-q", "fetcher").splitlines()
                    compose(
                        "up",
                        "-d",
                        "--no-deps",
                        "--no-recreate",
                        "--scale",
                        f"fetcher={count}",
                        "fetcher",
                    )
                    after = compose("ps", "-q", "fetcher").splitlines()
                    if len(after) != count or len(set(before) & set(after)) != min(
                        len(before), count
                    ):
                        raise RuntimeError("Compose replaced a surviving Fetcher during resize")
                    actions.append(
                        dict(
                            at=now, fetchers=count, succeeded=completed, before=before, after=after
                        )
                    )
                    save(evidence / "actions.json", actions)
            if args.scenario == "isolation":
                faults = Path("artifacts/p4") / run / "faults.json"
                if not actions and faults.exists() and faults.stat().st_size:
                    # The P4 runner has frozen a real delivery. Its remaining workers continue.
                    if "kill" in faults.read_text(encoding="utf-8"):
                        compose("stop", "-t", "1", "observer", "prometheus", "grafana")
                        outage_at = time.time()
                        actions.append(dict(kind="monitoring_stopped", at=outage_at))
                        save(evidence / "actions.json", actions)
                elif outage_at and time.time() - outage_at >= 22:
                    compose("start", "observer", "prometheus", "grafana")
                    actions.append(dict(kind="monitoring_restarted", at=time.time()))
                    save(evidence / "actions.json", actions)
                    outage_at = None
            if now >= next_resources:
                ids = compose(
                    "ps",
                    "-q",
                    "fetcher",
                    "parser",
                    "redis",
                    "postgres",
                    "observer",
                    "grafana",
                    "prometheus",
                ).splitlines()
                if ids:
                    stats = subprocess.run(
                        ["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids],
                        env=env,
                        text=True,
                        capture_output=True,
                        check=False,
                    )
                    with (evidence / "resources.jsonl").open("a", encoding="utf-8") as f:
                        f.write(
                            json.dumps(
                                dict(
                                    at=now,
                                    docker_stats_exit=stats.returncode,
                                    containers=[
                                        json.loads(line) for line in stats.stdout.splitlines()
                                    ],
                                )
                            )
                            + "\n"
                        )
                next_resources = now + 10
            time.sleep(1)
    if child.returncode:
        raise SystemExit(f"business runner exited {child.returncode}; see {log.name}")
    save(evidence / "load-after.json", store_load(compose))
    if args.scenario in {"resize", "isolation"} and len(actions) != 2:
        raise RuntimeError(f"incomplete live {args.scenario} intervention; inspect {evidence}")
    if not args.without_monitoring:
        observe("smoke")
    verify_export(run, config.pages, console, prom, start)


if __name__ == "__main__":
    main()
