"""Pod process entry points. Redis and SQL retain the distributed run authority."""

import json
import os
import shutil
import signal
import subprocess
import sys
from pathlib import Path
from tempfile import mkdtemp
from threading import Event
from urllib.request import urlopen

from redis import Redis

from .distributed.storage import TERMINAL
from .distributed.streams import Streams


def worker(role: str, run_id: str) -> int:
    """Forward TERM to the normal P4 worker and remain idle after a terminal run."""
    stopping = Event()
    child = None

    def terminate(*_):
        stopping.set()
        if child is not None and child.poll() is None:
            child.terminate()

    signal.signal(signal.SIGTERM, terminate)
    with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as client:
        streams = Streams(client, run_id)
        state = streams.status()
        Path("/tmp/ec-started").touch()
        if state == "running" and not stopping.is_set():
            child = subprocess.Popen(
                [sys.executable, "-m", "elasticcrawler.distributed", role, "--run-id", run_id]
            )
            if stopping.is_set():
                terminate()
            code = child.wait()
            if stopping.is_set():
                return 0
            # The run may close between Pod startup and the worker's registration.
            state = streams.status()
            if state not in TERMINAL:
                return code or 1
        if state not in TERMINAL:
            return 1
    print(f"run={run_id} state={state} pod=idle", flush=True)
    Path("/tmp/ec-idle").touch()
    stopping.wait()
    return 0


def ready(role: str, run_id: str) -> bool:
    if Path("/tmp/ec-idle").exists():
        return True
    name = os.environ["EC_NODE_ID"]
    session_file = Path(os.environ["EC_SESSION_FILE"])
    if not session_file.exists():
        return False
    session = session_file.read_text()
    with Redis.from_url(os.environ["EC_REDIS_URL"], socket_timeout=1, protocol=2) as client:
        prefix = Streams(client, run_id).prefix
        if role == "parse-worker":
            row = client.hget(prefix + ":parser_sessions", session)
        else:
            row = client.hget(prefix + ":members", name)
        if not row:
            return False
        member = json.loads(row)
        sec, usec = client.time()
        return (
            member["session"] == session
            and member["status"] == "ACTIVE"
            and member["expires_ms"] > sec * 1000 + usec // 1000
        )


def export(run_id: str) -> int:
    from .distributed import __main__ as distributed
    from .reconcile import reconcile
    from .simweb.audit import export_truth
    from .simweb.model import Config

    root = Path("/results")
    final = root / run_id
    if final.exists():
        report = json.loads((final / "reconciliation.json").read_text())
        if report["run_id"] != run_id:
            raise ValueError("existing export belongs to a different run")
        return 0 if report["ok"] else 1
    # A retry after a killed Job always has a fresh staging directory. The
    # Observer sees a complete export only after the same-volume rename.
    directory = Path(mkdtemp(prefix=f".{run_id}-", dir=root))
    progress = root / ".progress" / run_id / "progress.jsonl"
    shutil.copyfile(progress, directory / "progress.jsonl")
    distributed.main(["export-run", "--run-id", run_id, "--output", str(directory)])
    # Use the observation listener to count physical requests independently of worker samples.
    with urlopen("http://simweb:9108/observations", timeout=10) as response:
        observations = json.load(response)
    if observations["run_id"] != run_id:
        raise ValueError("SimWeb observations belong to a different run")
    (directory / "observations.json").write_text(json.dumps(observations) + "\n")
    truth = directory / "truth.jsonl"
    export_truth(Config.from_file(Path(os.environ["EC_PROFILE"])), truth)
    report = reconcile(directory, truth)
    directory.rename(final)
    print(json.dumps(report), flush=True)
    return 0 if report["ok"] else 1


def main() -> int:
    role = sys.argv[1]
    run_id = os.environ["EC_RUN_ID"]
    if role == "export":
        return export(run_id)
    if role == "ready":
        return 0 if ready(sys.argv[2], run_id) else 1
    if role not in {"fetch-worker", "parse-worker"}:
        raise ValueError("expected a worker role")
    return worker(role, run_id)


if __name__ == "__main__":
    raise SystemExit(main())
