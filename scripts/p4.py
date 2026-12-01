"""Inject real Worker faults into an isolated SimWeb Compose project and score its SQL export."""

import argparse
import json
import os
import random
import re
import subprocess
import time
import uuid
from pathlib import Path

import psutil
from p4_evidence import PROBE, recovery_report, save

from elasticcrawler.reconcile import reconcile
from elasticcrawler.simweb.audit import export_truth
from elasticcrawler.simweb.model import Config


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument(
        "--scenario",
        required=True,
        choices=(
            "fetcher-kill",
            "parser-kill",
            "fetcher-pause",
            "parser-pause",
            "outbox",
            "backpressure",
            "coordinator",
            "consecutive",
            "formal",
        ),
    )
    cli.add_argument("--profile", type=Path, default=Path("configs/medium.toml"))
    cli.add_argument("--run-id", default="p4-" + uuid.uuid4().hex)
    cli.add_argument("--project", default="elasticcrawler-p4-faults")
    cli.add_argument("--fetchers", type=int, default=4)
    cli.add_argument("--parsers", type=int, default=4)
    cli.add_argument("--seed", type=int, default=731)
    cli.add_argument("--after", type=int, default=0, help="minimum successful pages before arming")
    cli.add_argument("--target", help="explicit session ID, node ID or container hostname")
    cli.add_argument(
        "--observe-watermark",
        action="store_true",
        help="hold the real Parser pause for multiple scrapes after reaching high water",
    )
    cli.add_argument(
        "--gate-consecutive",
        action="store_true",
        help="synchronize both kills with actual unacknowledged deliveries",
    )
    cli.add_argument(
        "--stage",
        choices=("before_sql", "after_sql", "partial_admit", "after_mark"),
        default="after_sql",
    )
    cli.add_argument("--timeout", type=int, default=1800)
    cli.add_argument("--truth", type=Path, help="post-export oracle")
    args = cli.parse_args()
    os.chdir(Path(__file__).resolve().parents[1])
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", args.run_id) or not re.fullmatch(
        r"elasticcrawler-p4-[a-z0-9-]+", args.project
    ):
        cli.error("use a run slug and a dedicated elasticcrawler-p4-* Compose project")
    if min(args.fetchers, args.parsers) < 2 or args.after < 0 or args.timeout < 1:
        cli.error("at least two replicas of both roles and a positive timeout are required")
    if args.observe_watermark and args.scenario != "backpressure":
        cli.error("--observe-watermark requires the backpressure scenario")
    profile = args.profile.resolve().relative_to(Path("configs").resolve())
    profile = (Path("configs") / profile).as_posix()
    if args.scenario == "formal" and profile != "configs/formal.toml":
        cli.error("formal runs require the original configs/formal.toml")
    if args.target and args.scenario not in {
        "fetcher-kill",
        "parser-kill",
        "fetcher-pause",
        "parser-pause",
    }:
        cli.error("explicit targets are for a single Worker experiment")
    run = args.run_id
    env = {
        **os.environ,
        "COMPOSE_PROJECT_NAME": args.project,
        "EC_RUN_ID": run,
        "EC_OBSERVE_RUN": run,
        "SIMWEB_CONFIG": profile,
        "SIMWEB_PORT": os.environ.get("P4_SIMWEB_PORT", "0"),
    }

    deadline = time.monotonic() + args.timeout

    def docker(*parts):
        return subprocess.check_output(
            ["docker", *parts],
            env=env,
            text=True,
            encoding="utf-8",
            timeout=max(1, deadline - time.monotonic()),
        ).strip()

    def compose(*parts):
        return docker("compose", *parts)

    if compose("ps", "--quiet", "fetcher", "parser"):
        cli.error("selected project already has running workers")
    directory = Path("artifacts/runs") / run
    directory.mkdir(parents=True, exist_ok=False)
    evidence = Path("artifacts/p4") / run
    evidence.mkdir(parents=True, exist_ok=False)
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    if subprocess.check_output(
        [
            "git",
            "status",
            "--porcelain",
            "--",
            "src",
            "compose.yaml",
            "configs",
            "Dockerfile",
            "scripts/p4.py",
            "scripts/p4_evidence.py",
        ],
        text=True,
    ).strip():
        revision += "+working-tree"
    save(
        evidence / "config.json",
        {
            **vars(args),
            "profile": profile,
            "truth": str(args.truth),
            "revision": revision,
            "throughput_window_seconds": 5,
        },
    )
    compose("up", "--build", "-d", "--wait", "simweb", "redis", "postgres")
    compose("build", "controller")
    user = ["--user", f"{os.getuid()}:{os.getgid()}"] if os.name == "posix" else []
    onetime = ["run", "--rm", "--no-deps", "-T", *user, "controller"]
    compose(*onetime, "migrate")
    high, low = (64, 32) if args.scenario == "backpressure" else (256, 128)
    compose(
        *onetime,
        "run-create",
        "--automatic-recovery",
        "--profile",
        profile,
        "--revision",
        revision,
        "--concurrency",
        "8",
        "--prefetch",
        "8",
        "--high-water",
        str(high),
        "--low-water",
        str(low),
        *(["--member-ttl-ms", "30000"] if args.observe_watermark else []),
    )
    prefix = f"ec:{{{run}}}"

    def redis(*parts):
        return compose("exec", "-T", "redis", "redis-cli", "--raw", *parts)

    def probe(session=""):
        return json.loads(redis("EVAL", PROBE, "1", prefix, session))

    def events(key):
        return (
            json.loads(
                redis(
                    "EVAL",
                    "local out={}; for _,r in ipairs(redis.call('XRANGE',KEYS[1],'-','+')) do table.insert(out,cjson.decode(r[2][2])) end; return cjson.encode(out)",
                    "1",
                    prefix + ":" + key,
                )
            )
            or []
        )

    def coordinator(suffix):
        return compose(
            "run",
            "-d",
            "--no-deps",
            "--name",
            f"{args.project}-{run}-{suffix}",
            *user,
            "controller",
            "run-wait",
        ).splitlines()[-1]

    def container_info(cid, role):
        # Inspect locally; publish only identity and state fields.
        row = json.loads(docker("inspect", cid))[0]
        labels = row["Config"]["Labels"]
        if (
            labels["com.docker.compose.project"] != args.project
            or labels["com.docker.compose.service"] != role
            or f"EC_RUN_ID={run}" not in row["Config"]["Env"]
        ):
            raise ValueError("target container belongs to a different project, role or run")
        return {
            "id": row["Id"],
            "hostname": row["Config"]["Hostname"],
            "role": role,
            "status": row["State"]["Status"],
            "exit": row["State"]["ExitCode"],
            "restarts": row["RestartCount"],
            "paused": row["State"]["Paused"],
        }

    stages = {
        "fetcher-kill": "fetch_received",
        "fetcher-pause": "fetch_fetched",
        "parser-kill": "received",
        "parser-pause": "after_sql",
        "outbox": args.stage,
    }
    stage = stages.get(args.scenario) if not args.target else None
    if args.gate_consecutive:
        if args.scenario != "consecutive":
            cli.error("--gate-consecutive requires the consecutive scenario")
        stage = "fetch_received"
    armed = False

    def arm():
        if redis("SET", prefix + ":fault:arm", stage, "NX") != "OK":
            raise ValueError("a different experiment gate was already armed")

    if stage and not args.after:
        arm()
        armed = True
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
    containers = [
        container_info(cid, role)
        for role in ["fetcher", "parser"]
        for cid in docker(
            "ps",
            "--all",
            "--quiet",
            "--filter",
            "label=com.docker.compose.project=" + args.project,
            "--filter",
            "label=com.docker.compose.service=" + role,
            "--filter",
            "label=com.docker.compose.oneoff=False",
        ).splitlines()
    ]
    if len(containers) != args.fetchers + args.parsers:
        raise ValueError("missing or extra service replicas for fault trial")
    save(evidence / "initial-workers.json", containers)
    coord = coordinator("coordinator")

    def signal(cid, role, action):
        container_info(cid, role)
        docker(action, cid)

    rng = random.Random(args.seed)
    faults = []
    killed = set()
    paused = set()
    samples = []
    phase = 0
    resume_after = 0
    active_event = None
    last_sample = 0
    last_resources = 0
    trial_roles = (
        ["fetcher", "parser"]
        if args.scenario in {"formal", "consecutive"}
        else ["fetcher" if args.scenario.startswith("fetcher") else "parser"]
    )

    def event(kind, now, **row):
        item = dict(kind=kind, at_ms=now, **row)
        faults.append(item)
        save(evidence / "faults.json", faults)
        print(
            kind,
            now,
            {k: v for k, v in row.items() if k in {"role", "session", "stage"}},
            flush=True,
        )
        return item

    def outbox(task):
        if not re.fullmatch("[0-9a-f]{64}", task):
            raise ValueError("invalid task identity")
        # Stable task/run identifiers are validated at the two command boundaries above.
        sql = f"""
            SELECT json_build_object('records', count(*),
                'published', bool_or(o.published_at IS NOT NULL),
                'edges', COALESCE((SELECT json_agg(e.destination_url ORDER BY e.destination_url)
                    FROM ec.edges e JOIN ec.outbox src ON src.run_id=e.run_id
                      AND src.canonical_url=e.source_url
                    WHERE src.run_id='{run}' AND src.task_id='{task}'), '[]'::json))
            FROM ec.outbox o WHERE o.run_id='{run}' AND o.task_id='{task}'
        """
        row = json.loads(
            compose(
                "exec",
                "-T",
                "postgres",
                "psql",
                "-U",
                "elasticcrawler",
                "-d",
                "elasticcrawler",
                "-At",
                "-c",
                sql,
            )
        )
        links = row.pop("edges")
        row["committed_edges"] = len(links)
        row["already_admitted_edges"] = (
            sum(int(n) for n in redis("SMISMEMBER", prefix + ":admitted", *links).splitlines())
            if links
            else 0
        )
        return row

    try:
        while time.monotonic() < deadline:
            state = probe()
            at = state["at_ms"]
            state["pages_backlog"] = state["pages_lag"] + state["pages_pel"]
            if at - last_sample >= 450 or state["status"] != "running":
                pending_sql = compose(
                    "exec",
                    "-T",
                    "postgres",
                    "psql",
                    "-U",
                    "elasticcrawler",
                    "-d",
                    "elasticcrawler",
                    "-At",
                    "-c",
                    "SELECT count(*) FROM ec.outbox WHERE run_id='"
                    + run
                    + "' AND published_at IS NULL",
                )
                point = {k: v for k, v in state.items() if k not in {"held", "hit", "members"}}
                point.update(
                    outbox_unpublished=int(pending_sql),
                    active_fetchers=sum(x.startswith("fetcher-") for x in state["members"]),
                    active_parsers=sum(x.startswith("parser-") for x in state["members"]),
                )
                samples.append(point)
                with (evidence / "samples.jsonl").open("a", encoding="utf-8") as f:
                    f.write(json.dumps(point) + "\n")
                last_sample = at
            if at - last_resources >= 10000:
                cids = compose(
                    "ps", "--quiet", "simweb", "redis", "postgres", "fetcher", "parser"
                ).splitlines()
                resources = docker("stats", "--no-stream", "--format", "{{json .}}", *cids)
                with (evidence / "resources.jsonl").open("a", encoding="utf-8") as f:
                    f.write(
                        json.dumps(
                            dict(
                                at_ms=at,
                                host_available_bytes=psutil.virtual_memory().available,
                                containers=[json.loads(x) for x in resources.splitlines()],
                            )
                        )
                        + "\n"
                    )
                last_resources = at
            if state["status"] != "running":
                break
            if state["succeeded"] < args.after and not state.get("hit"):
                continue
            if stage and not armed:
                arm()
                armed = True
                continue
            if args.scenario == "coordinator":
                if phase == 0 and state["succeeded"] and state["outstanding"]:
                    signal(coord, "controller", "kill")
                    event(
                        "coordinator-kill",
                        at,
                        generation=state["generation"],
                        state=state,
                        container=coord,
                    )
                    coord = coordinator("replacement")
                    newer = probe()
                    assert (
                        newer["generation"] >= state["generation"]
                        and newer["admitted"] >= state["admitted"]
                    )
                    event(
                        "coordinator-restarted",
                        newer["at_ms"],
                        generation=newer["generation"],
                        container=coord,
                    )
                    phase = 1
            elif args.scenario == "backpressure":
                if (
                    phase == 0
                    and state["succeeded"]
                    and state["frontier_lag"] >= high * 2
                    and state["pages_backlog"] < low
                ):
                    for c in containers:
                        if c["role"] == "parser":
                            signal(c["id"], "parser", "pause")
                            paused.add(c["id"])
                    event("parsers-paused", at, state=state)
                    phase = 1
                elif phase == 1:
                    # Leave time for every live Fetcher to observe the high watermark.
                    if not resume_after and state["pages_backlog"] >= high:
                        resume_after = at + (9000 if args.observe_watermark else 700)
                    # Always restore healthy sessions before their membership TTL.
                    pause_limit = 18000 if args.observe_watermark else 4500
                    if (resume_after and at >= resume_after) or at - faults[0][
                        "at_ms"
                    ] >= pause_limit:
                        for cid in sorted(paused):
                            signal(cid, "parser", "unpause")
                        paused.clear()
                        event("parsers-resumed", at, state=state)
                        phase = 2
            elif active_event:
                history = events("recovery_events")
                held = {e["task_id"] for e in active_event["held"]}
                claimed = {
                    e.get("task_id")
                    for e in history
                    if e["kind"] == "claim" and e.get("from_session") == active_event["session"]
                }
                if held <= claimed:
                    if paused:
                        cid = active_event["container"]
                        redis("DEL", prefix + ":fault:hit")
                        signal(cid, active_event["role"], "unpause")
                        paused.remove(cid)
                        event("old-process-resumed", at, container=cid, role=active_event["role"])
                    active_event = None
                    if args.gate_consecutive and phase == 1:
                        stage = "received"
                        armed = False
            elif phase < len(trial_roles):
                role = trial_roles[phase]
                hit = state.get("hit")
                if stage and not hit:
                    continue
                candidates = [
                    (s, c)
                    for s in state["members"]
                    for c in containers
                    if c["role"] == role
                    and c["id"] not in killed
                    and s.startswith(role + "-" + c["hostname"] + "-")
                    and (not stage or s == hit["session"])
                    and (not args.target or args.target in {s, c["hostname"], state["members"][s]})
                ]
                rng.shuffle(candidates)
                for session, c in candidates:
                    cid = c["id"]
                    if not stage and not probe(session)["held"]:
                        continue
                    before = probe(session)
                    if not before["held"]:
                        continue
                    signal(cid, role, "pause")
                    paused.add(cid)
                    frozen = probe(session)
                    if not frozen["held"]:
                        signal(cid, role, "unpause")
                        paused.remove(cid)
                        continue
                    if (
                        hit
                        and stage
                        and hit["task_id"] not in {e["task_id"] for e in frozen["held"]}
                    ):
                        raise AssertionError("gated task absent from frozen PEL")
                    active_event = event(
                        "pause" if args.scenario.endswith("-pause") else "kill",
                        before["at_ms"],
                        role=role,
                        session=session,
                        container=cid,
                        held=frozen["held"],
                        freeze_confirmed_ms=frozen["at_ms"],
                        leases=frozen["leases"],
                        stage=stage,
                        gate=hit,
                        sql=outbox(hit["task_id"]) if hit and role == "parser" else None,
                    )
                    if not args.scenario.endswith("-pause"):
                        signal(cid, role, "kill")
                        killed.add(cid)
                        paused.remove(cid)
                        redis("DEL", prefix + ":fault:hit")
                    phase += 1
                    break
            time.sleep(0.12)
        else:
            raise TimeoutError(f"trial exceeded {args.timeout}s; inspect retained run {run}")
    finally:
        for cid in paused:
            c = next(c for c in containers if c["id"] == cid)
            signal(cid, c["role"], "unpause")
    if state["status"] != "completed" or phase != (
        2 if args.scenario == "backpressure" else len(trial_roles)
    ):
        raise AssertionError(f"trial ended before requested fault(s): {phase=} {state=}")
    if docker("wait", coord) != "0":
        raise RuntimeError("coordinator failed")
    for c in containers:
        code = int(docker("wait", c["id"]))
        if code != (137 if c["id"] in killed else 0):
            raise RuntimeError(f"{c['id']} exited {code}")
    save(evidence / "final-workers.json", [container_info(c["id"], c["role"]) for c in containers])
    compose(*onetime, "export-run")
    clocked = events("recovery_events")
    ownership = events("ownership_events")
    save(evidence / "recovery-events.json", clocked)
    save(evidence / "recovery.json", recovery_report(faults, clocked, ownership, samples))
    observed = json.loads(
        compose(
            "exec",
            "-T",
            "simweb",
            "python",
            "-c",
            "from urllib.request import urlopen; "
            "print(urlopen('http://127.0.0.1/__observations', timeout=5).read().decode())",
        )
    )
    save(evidence / "physical-http.json", observed)
    truth = args.truth
    if truth is None:
        truth = evidence / "truth.jsonl"
        export_truth(Config.from_file(profile), truth)
    report = reconcile(directory, truth)
    terminal = json.loads((directory / "distributed-state.json").read_text(encoding="utf-8"))
    bindings = {
        name: int(redis("HLEN", prefix + ":" + name))
        for name in (
            "delivery_epochs",
            "parser_deliveries",
            "recovered_frontier",
            "recovered_pages",
        )
    }
    assert report["ok"] and observed["run_id"] == run and not any(bindings.values())
    assert all(
        terminal["redis"][k] == 0
        for k in (
            "outstanding",
            "frontier_lag",
            "frontier_pending",
            "pages_lag",
            "pages_pending",
            "pages_backlog",
        )
    )
    assert terminal["postgres"]["outbox_pending"] == 0
    assert observed["unique_page_urls"] == report["target_pages"]
    if args.scenario == "outbox":
        captured = next(e["sql"] for e in faults if e.get("stage") == args.stage)
        assert captured["records"] == int(args.stage != "before_sql")
        if args.stage != "before_sql":
            assert captured["published"] == (args.stage == "after_mark")
        if args.stage == "partial_admit" and args.after == 0:
            assert 0 < captured["already_admitted_edges"] < captured["committed_edges"]
    if args.scenario == "backpressure":
        assert phase == 2
        # The sub-second signals below record the backlog seen at the actual
        # decision. Periodic experiment samples can miss a short crossing.
        assert any(w.get("backpressure_pauses", 0) > 0 for w in terminal["workers"].values())
        pause, resume = (e["at_ms"] for e in faults)
        assert any(
            e["kind"] == "backpressure_pause"
            and pause <= e["at_ms"] <= resume
            and e["backlog"] >= high
            for e in clocked
        )
        assert any(
            e["kind"] == "backpressure_resume" and e["at_ms"] >= resume and e["backlog"] <= low
            for e in clocked
        )
        assert samples[-1]["succeeded"] > faults[-1]["state"]["succeeded"]
    save(
        evidence / "result.json",
        dict(
            run_id=run,
            scenario=args.scenario,
            ok=True,
            bindings=bindings,
            sql_export=str(directory),
            reconciliation=report,
            physical_http=observed,
        ),
    )
    print(
        f"{args.scenario} passed: {report['successful_pages']} pages, {report['observed_edges']} edges"
    )


if __name__ == "__main__":
    main()
