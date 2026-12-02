import json

import pytest
from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.parser import text_string_to_metric_families

from elasticcrawler.kube_metrics import ReplicaSamples, replica_values
from scripts.p6_monitoring import HPA, autoscaling, monitoring


def test_keda_selects_only_the_initialized_parser_group():
    auth, scaled = autoscaling("two", 5, 24, 12)
    spec = scaled["spec"]
    assert spec["scaleTargetRef"] == {"name": "parser"}
    assert (spec["minReplicaCount"], spec["maxReplicaCount"]) == (1, 5)
    assert [x["key"] for x in auth["spec"]["secretTargetRef"]] == ["username", "password"]
    assert {x["name"] for x in auth["spec"]["secretTargetRef"]} == {"ec-keda"}
    lag, pending, guard = spec["triggers"]
    assert lag["metadata"]["lagCount"] == "24"
    assert pending["metadata"]["pendingEntriesCount"] == "12"
    for trigger in (lag, pending):
        assert trigger["metricType"] == "AverageValue"
        assert trigger["authenticationRef"]["name"] == auth["metadata"]["name"]
        assert trigger["metadata"]["address"] == "redis.ec-p6-two.svc:6379"
        assert trigger["metadata"]["stream"] == "ec:{two}:pages"
        assert trigger["metadata"]["consumerGroup"] == "parsers"
        assert "streamLength" not in trigger["metadata"]
    assert guard["metadata"]["ignoreNullValues"] == "false"
    assert 'run_id="two"' in guard["metadata"]["query"]
    assert "source_last_success_timestamp_seconds" in guard["metadata"]["query"]
    with pytest.raises(ValueError):
        autoscaling("two", 4, 1, 0)


def test_missing_scaler_data_has_no_replica_observation():
    samples = ReplicaSamples("three")
    samples.samples = {
        "deployment": replica_values("deployment", {"spec": {"replicas": 2}, "status": {}}),
        "hpa": None,
    }
    registry = CollectorRegistry()
    registry.register(samples)
    text = generate_latest(registry).decode()
    values = [s for f in text_string_to_metric_families(text) for s in f.samples]
    assert {s.labels["source"]: s.value for s in values if "source" in s.labels} == {
        "deployment_desired": 2
    }
    assert {s.labels["resource"]: s.value for s in values if "resource" in s.labels} == {
        "deployment": 1,
        "hpa": 0,
    }
    assert replica_values(
        "deployment", {"spec": {"replicas": 2}, "status": {"replicas": 1, "observedGeneration": 1}}
    ) == {"deployment_desired": 2, "deployment_actual": 1, "deployment_ready": 0}
    assert replica_values("hpa", {"status": {"currentReplicas": 1, "desiredReplicas": 4}}) == {
        "hpa_current": 1,
        "hpa_desired": 4,
    }


def test_namespace_monitoring_uses_scoped_identity_and_real_dashboard_inputs():
    manifests = {(r["kind"], r["metadata"]["name"]): r for r in monitoring("three", "test:c0ffee")}
    rule = manifests[("Role", "replica-observer")]["rules"]
    assert [(r["verbs"], r["resourceNames"]) for r in rule] == [
        (["get"], ["parser"]),
        (["get"], [HPA]),
    ]
    for name in ("grafana", "prometheus", "observer"):
        pod = manifests[("Deployment", name)]["spec"]["template"]["spec"]
        assert pod["automountServiceAccountToken"] is False
    pod = manifests[("Deployment", "observer")]["spec"]["template"]["spec"]
    assert pod["containers"][0]["securityContext"]["readOnlyRootFilesystem"]
    assert pod["volumes"][0]["persistentVolumeClaim"]["readOnly"]
    env = {e["name"]: e for e in pod["containers"][0]["env"]}
    for key in ("PGPASSWORD", "EC_REDIS_PASSWORD"):
        assert env[key]["valueFrom"]["secretKeyRef"] == {"name": "ec-observer", "key": "password"}
    assert env["PGUSER"]["value"] == "ec_observer"
    cm = manifests[("ConfigMap", "ec-dashboards")]["data"]
    assert {json.loads(value)["uid"] for value in cm.values()} == {
        "ec-overview",
        "ec-queues",
        "ec-partitions",
        "ec-recovery",
        "ec-resources",
        "ec-autoscaling",
    }
    expressions = [
        target["expr"]
        for p in json.loads(cm["autoscaling.json"])["panels"]
        for target in p["targets"]
    ]
    assert all('run_id="$run"' in expr for expr in expressions)
    assert any("kube_parser_replicas" in expr for expr in expressions)
    assert any("worker_members" in expr for expr in expressions)
    assert any("pages_delivery_work" in expr for expr in expressions)
