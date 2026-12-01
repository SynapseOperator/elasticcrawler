"""Start the read-only observation stack, stop its services, or verify live queries."""

import argparse
import hashlib
import json
import os
import re
import secrets
import subprocess
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
SERVICES = ("observer", "prometheus", "grafana")


def compose(*args: str, env: dict, capture=False, input_text=None) -> str:
    result = subprocess.run(
        ["docker", "compose", "--profile", "observability", *args],
        env=env,
        cwd=ROOT,
        check=True,
        input=input_text,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        encoding="utf-8",
    )
    return (result.stdout or "").strip()


def addresses(env: dict) -> dict:
    ports = dict(observer="8080", prometheus="9090", grafana="3000")
    return {
        name: "http://" + compose("port", name, port, env=env, capture=True).splitlines()[0]
        for name, port in ports.items()
    }


def up(env: dict):
    # Keep per-installation credentials outside Git and out of command arguments.
    project = env.get("COMPOSE_PROJECT_NAME", "elasticcrawler")
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", project):
        raise ValueError("invalid Compose project name")
    run_id = env.get("EC_RUN_ID", "")
    if run_id and not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", run_id):
        raise ValueError("invalid monitored run ID")
    secret_path = ROOT / f".env.observer-{project}"
    if not secret_path.exists():
        with os.fdopen(
            os.open(secret_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w"
        ) as fd:
            fd.write(secrets.token_urlsafe(36) + "\n" + secrets.token_urlsafe(36) + "\n")
    reader, admin = secret_path.read_text().splitlines()
    env.update(EC_OBSERVER_PASSWORD=reader, EC_GRAFANA_PASSWORD=admin)
    env.setdefault("EC_GRAFANA_URL", "http://127.0.0.1:" + env.get("GRAFANA_PORT", "13000"))
    compose("up", "-d", "--no-recreate", "--wait", "redis", "postgres", env=env)
    psql = (
        "exec",
        "-T",
        "-e",
        "EC_OBSERVER_PASSWORD",
        "postgres",
        "psql",
        "-XqAt",
        "-v",
        "ON_ERROR_STOP=1",
        "-U",
        "elasticcrawler",
        "-d",
        "elasticcrawler",
    )
    if compose(*psql, "-c", "SELECT to_regclass('ec.runs')", env=env, capture=True) != "ec.runs":
        compose("run", "--build", "--rm", "-T", "--no-deps", "controller", "migrate", env=env)
    compose(
        *psql,
        env=env,
        input_text=r"""
\getenv reader_secret EC_OBSERVER_PASSWORD
BEGIN;
SELECT 'CREATE ROLE ec_observer LOGIN' WHERE NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname='ec_observer'
) \gexec
ALTER ROLE ec_observer WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD :'reader_secret';
ALTER ROLE ec_observer SET default_transaction_read_only=on;
GRANT USAGE ON SCHEMA ec TO ec_observer;
GRANT SELECT(run_id,status,started_at,finished_at,config,code_revision) ON ec.runs TO ec_observer;
GRANT SELECT(run_id,created_at,published_at) ON ec.outbox TO ec_observer;
GRANT SELECT(run_id,error) ON ec.failures TO ec_observer;
GRANT SELECT(run_id,parse_seconds,fetch_seconds) ON ec.pages TO ec_observer;
GRANT SELECT(run_id) ON ec.edges TO ec_observer;
COMMIT;
""",
    )
    # ACL SETUSER accepts a pre-hashed password as the final argument via stdin.
    prefix = f"ec:{{{run_id}}}:"
    commands = (
        "+ping",
        "+echo",
        "+hello",
        "+client|setinfo",
        "+time",
        "+info",
        "+hgetall",
        "+hget",
        "+hmget",
        "+hlen",
        "+smembers",
        "+scard",
        "+xlen",
        "+xinfo|groups",
        "+multi",
        "+exec",
        "+discard",
    )
    acl = compose(
        "exec",
        "-T",
        "redis",
        "redis-cli",
        "-x",
        "ACL",
        "SETUSER",
        "ec_observer",
        "reset",
        "on",
        "~" + prefix + "*",
        *commands,
        f"(+xrange ~{prefix}ownership_events ~{prefix}recovery_events)",
        env=env,
        capture=True,
        input_text="#" + hashlib.sha256(reader.encode()).hexdigest(),
    )
    if acl != "OK":
        raise RuntimeError("Redis refused the Observer ACL")
    compose(
        "up", "-d", "--build", "--no-deps", "--wait", "--wait-timeout", "120", *SERVICES, env=env
    )
    return addresses(env)


def get(url: str) -> dict:
    with urlopen(url, timeout=8) as response:
        return json.load(response)


def smoke(env: dict) -> dict:
    urls = addresses(env)
    run_id = env.get("EC_RUN_ID")
    if not run_id or not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", run_id):
        raise ValueError("smoke requires --run-id for the monitored run")
    prom, grafana = urls["prometheus"], urls["grafana"]
    deadline = time.monotonic() + 60
    selector = '{run_id="' + run_id + '"}'
    while True:
        targets = get(prom + "/api/v1/targets")["data"]["activeTargets"]
        query = urlencode({"query": "elasticcrawler_run_admitted_tasks_total" + selector})
        admitted = get(prom + "/api/v1/query?" + query)["data"]["result"]
        if admitted and any(
            t["labels"]["job"] == "elasticcrawler" and t["health"] == "up" for t in targets
        ):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError("no current authoritative admission sample at a healthy target")
        time.sleep(1)
    compose(
        "exec",
        "-T",
        "prometheus",
        "promtool",
        "check",
        "config",
        "/etc/prometheus/prometheus.yml",
        env=env,
    )
    compose(
        "exec",
        "-T",
        "prometheus",
        "promtool",
        "test",
        "rules",
        "/etc/prometheus/rules-test.yml",
        env=env,
    )
    # Validate every provisioned expression through Grafana's actual anonymous
    # datasource proxy. Some series (e.g. claim latency) require specific events.
    with urlopen(urls["observer"] + "/metrics", timeout=8) as response:
        exposition = response.read()
    subprocess.run(
        ["docker", "compose", "exec", "-T", "prometheus", "promtool", "check", "metrics"],
        cwd=ROOT,
        env=env,
        input=exposition,
        check=True,
    )
    dash_dir = ROOT / "deploy/observability/grafana/dashboards"
    panels = {}
    for filename in sorted(dash_dir.glob("*.json")):
        uid = json.loads(filename.read_text(encoding="utf-8"))["uid"]
        dashboard = get(f"{grafana}/api/dashboards/uid/{uid}")["dashboard"]
        panel_values = {}
        for panel in dashboard["panels"]:
            for target in panel.get("targets", []):
                expr = target["expr"].replace("$run", run_id)
                result = get(
                    f"{grafana}/api/datasources/proxy/uid/ec-prometheus/api/v1/query?"
                    + urlencode({"query": expr})
                )
                if result.get("status") != "success":
                    raise RuntimeError(f"Grafana query failed in {uid}/{panel['title']}")
                panel_values.setdefault(panel["title"], []).append(len(result["data"]["result"]))
        if not any(any(counts) for counts in panel_values.values()):
            raise RuntimeError(f"Grafana dashboard {uid} has no live samples")
        panels[uid] = panel_values
    queries = {}
    for name in (
        "run_admitted_tasks_total",
        "run_succeeded_tasks_total",
        "stream_lag",
        "stream_pending",
        "pages_delivery_work",
    ):
        result = get(
            prom + "/api/v1/query?" + urlencode({"query": "elasticcrawler_" + name + selector})
        )["data"]["result"]
        if not result:
            raise RuntimeError(f"missing authoritative sample: {name}")
        queries[name] = result
    return {
        "run_id": run_id,
        "targets": [
            {"job": x["labels"]["job"], "health": x["health"], "lastScrape": x["lastScrape"]}
            for x in targets
        ],
        "dashboards": panels,
        "queries": queries,
        "urls": urls,
    }


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("up", "down", "smoke"))
    cli.add_argument("--run-id")
    cli.add_argument("--output", type=Path)
    args = cli.parse_args()
    env = os.environ.copy()
    if args.run_id:
        env["EC_RUN_ID"] = args.run_id
    if args.action == "down":
        compose("stop", *SERVICES, env=env)
        return
    result = up(env) if args.action == "up" else smoke(env)
    report = json.dumps(result, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(report + "\n", encoding="utf-8")
    print(report)


if __name__ == "__main__":
    main()
