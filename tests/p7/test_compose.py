"""Evidence gates used to select comparable, complete distributed trials."""

import json
import os
import sys
import tomllib
import uuid
from pathlib import Path

import pytest
from redis import Redis

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from p7_compose import SAMPLE, validate_terminal, window_ms
from p7_compose_events import resize
from p7_compose_resources import summarize
from p7_ttl import PROTOCOL, plan, tuning


def test_resize_reads_members_from_probe_and_leases_from_partitions():
    from types import SimpleNamespace

    desired = {str(p): f"node-{p % 4}" for p in range(64)}
    leases = {p: {"valid": True, "node": node} for p, node in desired.items()}
    membership = {f"fetcher-{node}-s": node for node in set(desired.values())}
    ids = ["a", "b", "c", "d"]

    def compose(*cmd):
        if cmd[-1] == "partitions":
            return json.dumps(
                {"desired": desired, "leases": leases, "generation": 1, "now_ms": 100}
            )
        if cmd[0] == "ps":
            return "\n".join(ids)
        assert "--no-recreate" in cmd and "fetcher=5" in cmd
        ids.append("e")
        return ""

    trial = SimpleNamespace(compose=compose, controller=["ctl"])
    assert resize(trial, 4, 5, {"members": {}}) is None
    result = resize(trial, 4, 5, {"members": membership})
    assert len(result["containers_before"]) == 4
    assert len(result["containers_after"]) == 5


def test_supplement_changes_only_registered_validity_periods():
    with PROTOCOL.open("rb") as stream:
        spec = tomllib.load(stream)
    order = list(plan(spec))
    assert order == list(plan(spec))
    assert sorted(order) == sorted((c, r) for c in ("short", "long") for r in (1, 2, 3))
    for c, factor in (("short", 0.6), ("long", 1.5)):
        changed = tuning(spec, c)
        baseline = tuning(spec, "default")
        for k in ("member_ttl_ms", "lease_ttl_ms"):
            assert changed[k] == factor * baseline[k]
        for k in ("heartbeat_ms", "renew_ms", "drain_ms"):
            assert changed[k] == baseline[k]
    with pytest.raises(ValueError):
        tuning({**spec, "short": {**spec["short"], "lease_ttl_ms": 3000}}, "short")


def test_redis_time_excludes_staging_and_requires_the_registered_fleet():
    events = [
        {"kind": "registered", "at_ms": 10},
        {"kind": "assignment", "nodes": [], "at_ms": 12},
        {"kind": "assignment", "nodes": ["a", "b"], "at_ms": 40},
        {"kind": "acquired", "at_ms": 46},
    ]
    last = {"status": "completed", "redis_time_ms": 650}
    assert window_ms(events, last, 2) == (40, 650)
    with pytest.raises(ValueError):
        window_ms(events, last, 4)
    with pytest.raises(ValueError):
        window_ms(events, {**last, "status": "running"}, 2)


def test_terminal_checks_use_raw_http_and_persistent_state():
    redis = dict.fromkeys(
        "frontier_lag frontier_pending pages_lag pages_pending pages_backlog outstanding frontier_bindings parser_bindings".split(),
        0,
    )
    state = {"redis": {**redis, "status": "completed"}, "postgres": {"outbox_pending": 0}}
    score = {"ok": True, "target_pages": 48, "run_id": "a"}
    http = {"run_id": "a", "unique_page_urls": 48}
    assert set(validate_terminal(score, state, http, "a").values()) == {0}
    with pytest.raises(ValueError):
        validate_terminal(score, state, {**http, "run_id": "b"}, "a")
    state["redis"]["parser_bindings"] = 1
    with pytest.raises(ValueError):
        validate_terminal(score, state, http, "a")


def test_sampled_resources_aggregate_workers_before_summarizing(tmp_path):
    units = [
        {"Name": f"demo-parser-{i}", "CPUPerc": f"{i * 30}%", "MemUsage": f"{i}MiB / 1GiB"}
        for i in (1, 2)
    ]
    p = tmp_path / "resources.jsonl"
    rows = [
        {
            "at_unix": t,
            "containers": units,
            "redis": {"total_commands_processed": t * 100},
            "postgres": {"xact_commit": t * 2, "xact_rollback": 1},
        }
        for t in (1, 6)
    ]
    p.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
    summary = summarize(p, "demo")
    assert summary["parser_cpu_cores_sample_mean"] == pytest.approx(0.9)
    assert summary["parser_memory_bytes_sample_peak"] == 3 * 1024**2
    assert summary["sql_transactions_per_second"] == 2
    assert summary["redis_commands_per_second"] == 100
    p.write_text(json.dumps(rows[0]), encoding="utf-8")
    assert summarize(p, "demo")["sql_transactions_per_second"] is None


def test_unknown_lag_remains_missing_until_redis_reports_a_count():
    base = "ec:{p7-probe-" + uuid.uuid4().hex + "}"
    key = base + ":pages"
    with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as client:
        try:
            client.hset(base + ":meta", mapping={"status": "running", "depth": 0})
            client.xadd(key, {"value": 1}, id="1-0")
            client.xadd(key, {"value": 2}, id="2-0")
            client.xgroup_create(key, "parsers", "1-1")
            assert json.loads(client.eval(SAMPLE, 1, base))["pages_lag"] is None
            client.xgroup_setid(key, "parsers", "0-0", entries_read=0)
            assert json.loads(client.eval(SAMPLE, 1, base))["pages_lag"] == 2
            client.xreadgroup("parsers", "worker", {key: ">"}, count=2)
            pending = json.loads(client.eval(SAMPLE, 1, base))
            assert (pending["pages_lag"], pending["pages_pel"]) == (0, 2)
        finally:
            client.delete(base + ":meta", key)
