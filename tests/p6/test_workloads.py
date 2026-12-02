import hashlib
import json
import os
import signal
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
from redis import Redis

from elasticcrawler.distributed.streams import Streams
from scripts.p6_workloads import resources, secrets


def test_pods_use_immutable_run_configuration_and_separate_credentials():
    revision = "8be1d7f"
    objects = {
        (o["kind"], o["metadata"]["name"]): o
        for o in resources(
            "small", revision, "configs/small.toml", create_args=["--demo-parser-delay-ms", "75"]
        )
    }
    assert objects["ConfigMap", "ec-run"]["immutable"]
    assert objects["ConfigMap", "ec-run"]["data"]["EC_RUN_ID"] == "small"
    init = objects["Job", "initialize"]["spec"]["template"]["spec"]["containers"][0]
    assert init["image"] == f"elasticcrawler/crawler:{revision}"
    assert init["command"][-3:] == ["--partitions", "64", "--automatic-recovery"]
    assert init["command"][init["command"].index("--demo-parser-delay-ms") + 1] == "75"
    for role in ("parser", "fetcher"):
        pod = objects["Deployment", role]["spec"]["template"]["spec"]
        assert not pod["automountServiceAccountToken"]
        env = {e["name"]: e for e in pod["containers"][0]["env"]}
        assert env["EC_NODE_ID"]["valueFrom"]["fieldRef"]["fieldPath"] == "metadata.name"
        assert env["EC_POD_UID"]["valueFrom"]["fieldRef"]["fieldPath"] == "metadata.uid"
        assert env["PGPASSWORD"]["valueFrom"]["secretKeyRef"]["name"] == "ec-app"
        assert all(m["name"] != "results" for m in pod["containers"][0]["volumeMounts"])
    migrate = objects["Job", "migrate"]["spec"]["template"]["spec"]
    assert migrate["initContainers"][0]["command"][-1] == "migrate"
    assert migrate["containers"][0]["command"][0] == "psql"
    assert objects["Pod", "results"]["spec"]["containers"][0]["volumeMounts"][0]["readOnly"]
    for name in ("postgres", "redis"):
        assert objects["StatefulSet", name]["spec"]["volumeClaimTemplates"][0]["spec"]["resources"]


def test_acl_is_pod_restart_durable_and_keda_can_only_measure_its_own_group():
    docs = {s["metadata"]["name"]: s["stringData"] for s in secrets("test-a")}
    acl = docs["ec-redis-acl"]["users.acl"]
    assert len(set(d["password"] for n, d in docs.items() if "password" in d)) == 3
    scaler = next(line for line in acl.splitlines() if line.startswith("user ec_keda "))
    assert set(scaler.split()[4:]) == {
        "~ec:{test-a}:pages",
        "+ping",
        "+hello",
        "+client|setinfo",
        "+info",
        "+xpending",
        "+xinfo|groups",
    }
    for name in ("ec-keda", "ec-observer"):
        password = docs[name]["password"]
        assert hashlib.sha256(password.encode()).hexdigest() in acl and password not in acl
    with pytest.raises(ValueError):
        secrets("test-a:*")


def test_terminal_pod_never_registers_and_shuts_down_on_term():
    run_id = "p6-idle-" + uuid.uuid4().hex
    with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as redis:
        streams = Streams(redis, run_id)
        redis.hset(streams.meta, "status", "completed")
        env = {**os.environ, "EC_RUN_ID": run_id, "EC_NODE_ID": "late-pod"}
        process = subprocess.Popen(
            [sys.executable, "-m", "elasticcrawler.kube_runtime", "parse-worker"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        try:
            import select

            assert select.select([process.stdout], [], [], 12)[0], "terminal Pod did not idle"
            assert "state=completed pod=idle" in process.stdout.readline()
            assert redis.hlen(streams.prefix + ":parser_sessions") == 0
            process.send_signal(signal.SIGTERM)
            assert process.wait(timeout=5) == 0
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            redis.delete(streams.meta)
            Path("/tmp/ec-idle").unlink(missing_ok=True)
            Path("/tmp/ec-started").unlink(missing_ok=True)


def test_ready_checks_original_process_session_not_just_stable_node(monkeypatch, tmp_path):
    from elasticcrawler.kube_runtime import ready

    run_id = "p6-identity-" + uuid.uuid4().hex
    session = tmp_path / "session"
    session.write_text("second")
    monkeypatch.setenv("EC_NODE_ID", "same-pod")
    monkeypatch.setenv("EC_SESSION_FILE", str(session))
    with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as redis:
        key = f"ec:{{{run_id}}}:members"
        sec, _ = redis.time()
        member = dict(session="first", status="ACTIVE", expires_ms=(sec + 30) * 1000)
        try:
            redis.hset(key, "same-pod", json.dumps(member))
            assert not ready("fetch-worker", run_id)
            redis.hset(key, "same-pod", json.dumps({**member, "session": "second"}))
            assert ready("fetch-worker", run_id)
            redis.hset(
                key, "same-pod", json.dumps({**member, "session": "second", "expires_ms": 0})
            )
            assert not ready("fetch-worker", run_id)
        finally:
            redis.delete(key)
