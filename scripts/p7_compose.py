"""Measure real, isolated P7 Compose crawls and independently score SQL exports."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import threading
import time
from pathlib import Path

import psutil
from p4_evidence import PROBE, recovery_report, save
from p7_compose_events import fault, resize, score_resizes
from p7_compose_resources import summarize

from elasticcrawler.reconcile import reconcile
from elasticcrawler.simweb.audit import export_truth
from elasticcrawler.simweb.model import Config

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = Path(__file__).with_name("p7_compose_probe.lua").read_text(encoding="utf-8")

CONDITIONS = {
    "E1": {"formal": 4},
    "E3": {"n1": 1, "n2": 2, "n4": 4, "n8": 8},
    "E4": {"control": 4, "fetcher": 4, "parser": 4},
    "E5R": {"resize": 4},
}


def window_ms(events, last_progress, nodes):
    first = next(e for e in events if e["kind"] == "assignment" and e["nodes"])
    if len(first["nodes"]) != nodes or last_progress["status"] != "completed":
        raise ValueError("initial active fleet or terminal state disagrees with protocol")
    start, stop = first["at_ms"], last_progress["redis_time_ms"]
    if stop <= start:
        raise ValueError("invalid Redis-time business interval")
    return start, stop


def validate_terminal(score, state, http, run_id):
    zero = {
        k: state["redis"][k]
        for k in (
            "frontier_lag",
            "frontier_pending",
            "pages_lag",
            "pages_pending",
            "pages_backlog",
            "outstanding",
            "frontier_bindings",
            "parser_bindings",
        )
    }
    zero["outbox_pending"] = state["postgres"]["outbox_pending"]
    if not (
        score["ok"]
        and state["redis"]["status"] == "completed"
        and http["run_id"] == run_id == score["run_id"]
        and http["unique_page_urls"] == score["target_pages"]
        and all(v == 0 for v in zero.values())
    ):
        raise ValueError(f"failed full score, HTTP identity or terminal state: {zero}")
    return zero


class Trial:
    def __init__(self, run_id, output, profile, timeout):
        self.run_id = run_id
        self.project = f"elasticcrawler-p7-{run_id}"
        self.prefix = "ec:{" + run_id + "}"
        self.output = output
        self.profile = profile
        self.deadline = time.monotonic() + timeout
        self.env = {
            **os.environ,
            "COMPOSE_PROJECT_NAME": self.project,
            "SIMWEB_CONFIG": profile,
            "SIMWEB_PORT": "0",
            "EC_RUN_ID": run_id,
            "EC_OBSERVE_RUN": run_id,
            "COMPOSE_FILE": os.pathsep.join(
                str(x) for x in (ROOT / "compose.yaml", output / "compose.json")
            ),
        }
        user = ["--user", f"{os.getuid()}:{os.getgid()}"] if os.name == "posix" else []
        self.controller = ["run", "--rm", "--no-deps", "-T", *user, "controller"]

    def docker(self, *args, timeout=None):
        return subprocess.check_output(
            ["docker", *args],
            cwd=ROOT,
            env=self.env,
            timeout=timeout or max(1, self.deadline - time.monotonic()),
            text=True,
            encoding="utf-8",
        ).strip()

    def compose(self, *args, timeout=None):
        return self.docker("compose", *args, timeout=timeout)

    def redis(self, *args):
        return self.docker("exec", self.redis_id, "redis-cli", "-e", "--raw", *args)

    def probe(self, session=""):
        # P4's targeted probe enumerates the frozen worker's precise PEL identities.
        return json.loads(
            self.redis("EVAL", PROBE if session else SAMPLE, "1", self.prefix, session)
        )

    def image_ids(self):
        images = {}
        for service in ("fetcher", "parser", "redis", "postgres", "simweb"):
            ids = self.compose("ps", "-q", service).splitlines()
            images[service] = sorted(
                set(self.docker("inspect", "--format", "{{.Image}}", *ids).splitlines())
            )
        return images

    def sample_resources(self, stop):
        query = """
            SELECT row_to_json(q) FROM (SELECT clock_timestamp() AS sampled_at, numbackends,
                xact_commit, xact_rollback, tup_returned, tup_fetched, tup_inserted,
                tup_updated, blks_read, blks_hit, pg_database_size(datname) AS database_bytes
                FROM pg_stat_database WHERE datname = current_database()) q
        """
        with (self.output / "resources.jsonl").open("x", encoding="utf-8", buffering=1) as log:
            while not stop.is_set():
                stamp = time.monotonic()
                containers = self.compose(
                    "ps", "-q", "fetcher", "parser", "postgres", "redis", "simweb"
                ).splitlines()
                stats = self.docker("stats", "--no-stream", "--format", "{{json .}}", *containers)
                info = dict(
                    line.split(":", 1)
                    for line in self.redis("INFO", "stats", "memory", "cpu").splitlines()
                    if ":" in line and not line.startswith("#")
                )
                sql = json.loads(
                    self.docker(
                        "exec",
                        self.pg_id,
                        "psql",
                        "-U",
                        "elasticcrawler",
                        "-d",
                        "elasticcrawler",
                        "-At",
                        "-c",
                        query,
                    )
                )
                log.write(
                    json.dumps(
                        {
                            "at_unix": time.time(),
                            "sample_seconds": time.monotonic() - stamp,
                            "host_available_bytes": psutil.virtual_memory().available,
                            "containers": [json.loads(row) for row in stats.splitlines()],
                            "redis": {
                                k: float(info[k])
                                for k in (
                                    "used_memory",
                                    "used_cpu_sys",
                                    "used_cpu_user",
                                    "total_commands_processed",
                                    "instantaneous_ops_per_sec",
                                )
                            },
                            "postgres": sql,
                        }
                    )
                    + "\n"
                )
                stop.wait(max(0, 5 - (time.monotonic() - stamp)))

    def execute(self, experiment, condition, nodes, *, ttl=None, study=None):
        output = self.output
        profile = Config.from_file(ROOT / self.profile)
        revision = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip()
        scratch = output / "storage"
        scratch.mkdir()
        # Compose's generated project-specific image labels would otherwise change the
        # image ID between repetitions. Tag both runtime targets by their build inputs.
        inputs = hashlib.sha256()
        paths = [ROOT / n for n in ("Dockerfile", ".dockerignore", "requirements-runtime.lock")]
        paths += sorted((ROOT / "src").rglob("*.py")) + sorted((ROOT / "src").rglob("*.lua"))
        paths += sorted((ROOT / "src").rglob("*.sql")) + sorted((ROOT / "configs").glob("*.toml"))
        paths += sorted(
            i for i in (ROOT / "src/elasticcrawler/observer/static").rglob("*") if i.is_file()
        )
        for path in paths:
            inputs.update(path.relative_to(ROOT).as_posix().encode() + b"\0" + path.read_bytes())
        tags = {
            target: f"elasticcrawler/p7-{target}:{inputs.hexdigest()[:20]}"
            for target in ("crawler", "simweb")
        }
        overlay = {
            "networks": {"default": {"ipam": {"config": [{"subnet": "10.235.72.0/24"}]}}},
            "services": {
                "parser": {"image": tags["crawler"]},
                "fetcher": {"image": tags["crawler"]},
                "simweb": {"image": tags["simweb"]},
                "controller": {
                    "image": tags["crawler"],
                    "volumes": [
                        {
                            "type": "bind",
                            "source": scratch.as_posix(),
                            "target": "/app/artifacts/runs",
                        }
                    ],
                },
            },
        }
        if study and hasattr(study, "services"):
            for service, options in study.services().items():
                overlay["services"].setdefault(service, {}).update(options)
        save(output / "compose.json", overlay)
        evidence = [
            "timings.json",
            "http.json",
            "images.json",
            "parameters.json",
            "samples.jsonl",
            "resources.jsonl",
            "storage/export/reconciliation.json",
            "storage/export/distributed-state.json",
            "storage/export/metrics.json",
        ]
        save(
            output / "parameters.json",
            dict(
                run_id=self.run_id,
                profile=self.profile,
                revision=revision,
                experiment=experiment,
                condition=condition,
                fetchers=nodes,
                parsers=nodes,
                seed=profile.seed,
                site_count=profile.sites,
                pages=profile.pages,
                concurrency=8,
                prefetch=8,
                per_host=2,
                per_host_rate=30,
                parser_workers=4,
                partitions=64,
                automatic_recovery=True,
                **(ttl or {}),
            ),
        )
        old = self.docker(
            "volume", "ls", "-q", "--filter", "label=com.docker.compose.project=" + self.project
        )
        if old or self.compose("ps", "--all", "-q"):
            raise RuntimeError("run-specific Compose resources already exist; use a fresh run ID")
        now = time.perf_counter
        timings = {}
        deployed = now()
        samplings = []
        errors = []
        stop = threading.Event()

        def resources():
            try:
                self.sample_resources(stop)
            except Exception as error:
                errors.append(str(error))

        monitor = None
        try:
            for target, tag in tags.items():
                if not self.docker("image", "ls", "-q", tag):
                    self.docker("build", "--target", target, "--tag", tag, ".")
            self.compose("up", "-d", "--no-build", "--wait", "simweb", "redis", "postgres")
            self.redis_id = self.compose("ps", "-q", "redis")
            self.pg_id = self.compose("ps", "-q", "postgres")
            self.compose(*self.controller, "migrate")
            self.compose(
                *self.controller,
                "run-create",
                "--profile",
                self.profile,
                "--revision",
                revision,
                "--partitions",
                "64",
                "--automatic-recovery",
                "--concurrency",
                "8",
                "--prefetch",
                "8",
                "--parser-workers",
                "4",
                "--per-host",
                "2",
                "--rate",
                "30",
                *(
                    arg
                    for key, val in (ttl or {}).items()
                    for arg in ("--" + key.replace("_", "-"), str(val))
                ),
            )
            timings["deployment_seconds"] = now() - deployed
            starting = now()
            self.compose(
                "up",
                "-d",
                "--no-deps",
                "--scale",
                f"fetcher={nodes}",
                "--scale",
                f"parser={nodes}",
                "fetcher",
                "parser",
            )
            while True:
                if time.monotonic() >= self.deadline:
                    raise TimeoutError(f"{self.run_id}: worker readiness deadline exceeded")
                before = self.probe()
                members = before["members"]
                if all(
                    sum(s.startswith(role + "-") for s in members) == nodes
                    for role in ("fetcher", "parser")
                ):
                    break
                time.sleep(0.25)
            if before["succeeded"] or before["generation"] or before["admitted"] != 1:
                raise RuntimeError("the run progressed before coordinator activation")
            save(output / "ready.json", before)
            timings["worker_ready_seconds"] = now() - starting
            save(output / "images.json", self.image_ids())
            if study:
                study.ready(self)
            monitor = threading.Thread(target=resources)
            monitor.start()
            coord = self.compose(
                "run",
                "-d",
                "--no-deps",
                "controller",
                "run-wait",
                "--output",
                "/app/artifacts/runs/export",
            )
            armed = False
            faults = []
            resizes = []
            with (output / "samples.jsonl").open("x", encoding="utf-8", buffering=1) as trace:
                while True:
                    if time.monotonic() >= self.deadline:
                        raise TimeoutError(
                            f"{self.run_id}: completion deadline exceeded; see samples.jsonl"
                        )
                    state = self.probe()
                    point = {k: v for k, v in state.items() if k not in ("hit", "held", "members")}
                    point["pages_backlog"] = (
                        point["pages_lag"] + point["pages_pel"]
                        if point["pages_lag"] is not None
                        else None
                    )
                    point["members"] = state["members"]
                    samplings.append(point)
                    trace.write(json.dumps(point) + "\n")
                    if state["status"] != "running":
                        break
                    if study:
                        study.tick(self, state)
                    if experiment == "E4" and condition in {"fetcher", "parser"} and not faults:
                        if not armed and state["succeeded"] >= profile.pages * 0.2:
                            stage = "fetch_received" if condition == "fetcher" else "received"
                            if self.redis("SET", self.prefix + ":fault:arm", stage, "NX") != "OK":
                                raise RuntimeError("unexpected active experiment gate")
                            armed = True
                        if state.get("hit"):
                            faults.append(fault(self, condition, state["hit"]))
                            save(output / "faults.json", faults)
                    if experiment == "E5R" and len(resizes) < 2:
                        growing = not resizes
                        if state["succeeded"] >= profile.pages * (0.2 if growing else 0.6):
                            change = resize(self, 4 if growing else 5, 5 if growing else 4, state)
                            if change:
                                resizes.append(change)
                                save(output / "resizes.json", resizes)
                    time.sleep(0.65)
            stop.set()
            monitor.join()
            if errors:
                raise RuntimeError(f"resource sampler failed: {errors}")
            coordinator_exit = self.docker("wait", coord)
            if study:
                save(output / "terminal-observation.json", dict(state=state, exit=coordinator_exit))
            if not study and (state["status"] != "completed" or coordinator_exit != "0"):
                raise RuntimeError(f"unsuccessful coordinator or run: {state['status']}")
            if any(
                state[k] != 0 for k in ("frontier_lag", "frontier_pel", "pages_lag", "pages_pel")
            ):
                raise ValueError("terminal consumer-group lag/PEL must be measurable and zero")
            # Preserve workers' final metric flush before querying SQL/Redis exports.
            ids = self.compose("ps", "--all", "-q", "fetcher", "parser").splitlines()
            killed = {e["container"] for e in faults}
            killed.update(getattr(study, "killed_ids", ()))
            codes = self.docker("wait", *ids).splitlines()
            if any(
                int(c) != (137 if any(full.startswith(i) for full in killed) else 0)
                for i, c in zip(ids, codes, strict=True)
            ):
                raise RuntimeError("unexpected worker exit status")
            if study and hasattr(study, "closed"):
                study.closed(self)
            started = now()
            self.compose(*self.controller, "export-run", "--output", "/app/artifacts/runs/export")
            timings["export_seconds"] = now() - started
            http = json.loads(
                self.compose(
                    "exec",
                    "-T",
                    "simweb",
                    "python",
                    "-c",
                    "from urllib.request import urlopen;print(urlopen('http://127.0.0.1/__observations').read().decode())",
                )
            )
            save(output / "http.json", http)
            export = scratch / "export"
            terminal = json.loads((export / "distributed-state.json").read_text("utf-8"))
            distributed = json.loads((export / "metrics.json").read_text("utf-8"))
            final = json.loads((export / "progress.jsonl").read_text("utf-8").splitlines()[-1])
            if study and (state["status"] != "completed" or coordinator_exit != "0"):
                truth = output / "truth.jsonl"
                export_truth(profile, truth)
                reconcile(export, truth)
                raise RuntimeError(
                    f"unsuccessful terminal state; see SQL export: {state['status']}"
                )
            start, end = window_ms(terminal["ownership"]["events"], final, nodes)
            timings.update(
                active_start_redis_ms=start,
                completed_observed_redis_ms=end,
                business_seconds=(end - start) / 1000,
                sql_elapsed_seconds=distributed["elapsed_seconds"],
            )
            save(output / "timings.json", timings)
            metrics = {}
            if experiment == "E4" and condition != "control":
                if len(faults) != 1:
                    raise ValueError("fault gate was never reached")
                recovered = recovery_report(
                    faults, terminal["recovery_events"], terminal["ownership"]["events"], samplings
                )[0]
                save(output / "recovery.json", recovered)
                for k in (
                    "recoveries",
                    "detection_ms",
                    "takeover_ms",
                    "first_claim_ms",
                    "first_recovery_ms",
                    "drain_ms",
                    "before_pages_s",
                    "during_pages_s",
                    "after_pages_s",
                ):
                    metrics[k] = recovered[k]
                evidence.extend(["faults.json", "recovery.json"])
            if experiment == "E5R":
                if len(resizes) != 2:
                    raise ValueError("both live resizes must occur")
                metrics.update(score_resizes(export, resizes, terminal))
                evidence.extend(["resizes.json", "handoffs.json"])
            started = now()
            truth = output / "truth.jsonl"
            export_truth(profile, truth)
            timings["truth_seconds"] = now() - started
            started = now()
            score = reconcile(export, truth)
            timings["reconciliation_seconds"] = now() - started
            terminal_zero = validate_terminal(score, terminal, http, self.run_id)
            if study:
                metrics.update(study.finish(self, terminal, samplings))
            if experiment in {"E1", "E3", "S3"}:
                for role in ("fetcher", "parser"):
                    counts = terminal["postgres"][role + "_tasks"]
                    if len(counts) != nodes or min(counts.values(), default=0) < 1:
                        raise ValueError(
                            f"each of {nodes} scheduled {role} replicas must commit work"
                        )
            if experiment == "E1" and (
                score["target_pages"] != 160000 or score["expected_edges"] != 3200474
            ):
                if self.profile == "configs/formal.toml":
                    raise ValueError("official corpus differs from the frozen E1 truth")
            save(output / "timings.json", timings)
            metrics.update({k: v for k, v in score.items() if type(v) in (float, int)})
            metrics.update({k: v for k, v in http.items() if type(v) in (float, int)})
            metrics.update(terminal_zero)
            metrics.update(summarize(output / "resources.jsonl", self.project))
            metrics["database_bytes"] = terminal["postgres"]["database_bytes"]
            parts = [v["admitted"] for v in terminal["redis"]["partitions"].values()]
            metrics["nonempty_partitions"] = sum(x > 0 for x in parts)
            metrics["partition_tasks_max"] = max(parts)
            metrics.update({k: v for k, v in timings.items() if not k.endswith("_ms")})
            metrics.update(
                pages_per_second=score["successful_pages"] / timings["business_seconds"],
                workers_fetching=len(terminal["postgres"]["fetcher_tasks"]),
                workers_parsing=len(terminal["postgres"]["parser_tasks"]),
                messages_replayed=distributed["worker_replays"],
                pages_backlog_peak=max(
                    p["pages_backlog"] for p in samplings if p["pages_backlog"] is not None
                ),
                unknown_lag_samples=sum(
                    p["frontier_lag"] is None or p["pages_lag"] is None for p in samplings
                ),
            )
            return {"metrics": metrics, "valid": True, "evidence": evidence, "run_id": self.run_id}
        finally:
            stop.set()
            if monitor:
                monitor.join(timeout=25)
            try:
                if study and hasattr(study, "close"):
                    study.close(self)
            finally:
                # Runtime is new per trial. Retain private volumes and SQL exports for audit.
                self.compose(
                    "--profile",
                    "distributed",
                    "down",
                    "--remove-orphans",
                    "--timeout",
                    "5",
                    timeout=160,
                )


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--experiment", choices=CONDITIONS, required=True)
    cli.add_argument("--condition", required=True)
    cli.add_argument("--run-id", required=True)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument(
        "--pilot-profile",
        choices=["configs/small.toml", "configs/medium.toml"],
        help="preliminary apparatus checks, never eligible as formal trials",
    )
    cli.add_argument("--timeout", type=int, default=5400)
    args = cli.parse_args()
    if args.condition not in CONDITIONS[args.experiment] or not re.fullmatch(
        "[a-z0-9][a-z0-9-]{0,56}", args.run_id
    ):
        cli.error("invalid experiment condition or run slug")
    output = args.output.resolve()
    output.relative_to(ROOT / "artifacts" / "p7")
    output.mkdir(parents=True, exist_ok=True)
    if (output / "parameters.json").exists():
        cli.error("existing attempt evidence; choose a fresh output")
    profile = args.pilot_profile or (
        "configs/formal.toml" if args.experiment == "E1" else "configs/p7-scale.toml"
    )
    trial = Trial(args.run_id, output, profile, args.timeout)
    result = trial.execute(
        args.experiment, args.condition, CONDITIONS[args.experiment][args.condition]
    )
    result["pilot"] = bool(args.pilot_profile)
    save(output / "metrics.json", result)


if __name__ == "__main__":
    main()
