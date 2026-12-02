"""Render run-scoped Kubernetes workloads. Callers supply the verified namespace."""

import hashlib
import json
import re
from pathlib import Path
from secrets import token_urlsafe

ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT / "deploy/kubernetes/workloads"
PROFILE = "/etc/elasticcrawler/profile/profile.toml"
PART_OF = {"app.kubernetes.io/part-of": "elasticcrawler"}


def secrets(run_id: str) -> list[dict]:
    """Generate a fresh namespace's credentials together; never replace existing Secrets."""
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", run_id):
        raise ValueError("invalid run identifier for the Redis ACL")
    prefix = f"ec:{{{run_id}}}:"
    database, app, reader, scaler, grafana = (token_urlsafe(36) for _ in range(5))
    hashes = [hashlib.sha256(key.encode()).hexdigest() for key in (app, reader, scaler)]
    acl = (
        f"user default on #{hashes[0]} ~* &* +@all\n"
        f"user ec_observer on #{hashes[1]} ~{prefix}* +ping +echo +hello +client|setinfo "
        "+time +info +hgetall +hget +hmget +hlen +smembers +scard +xlen +xinfo|groups "
        f"+multi +exec +discard (+xrange ~{prefix}ownership_events ~{prefix}recovery_events)\n"
        f"user ec_keda on #{hashes[2]} ~{prefix}pages +ping +hello +client|setinfo "
        "+info +xpending +xinfo|groups\n"
    )
    entries = {
        "ec-app": {
            "EC_REDIS_URL": f"redis://default:{app}@redis:6379/0",
            "redis-password": app,
            "postgres-password": database,
        },
        "ec-redis-acl": {"users.acl": acl},
        "ec-observer": {"password": reader},
        "ec-keda": {"username": "ec_keda", "password": scaler},
        "ec-grafana": {"password": grafana},
    }
    return [
        {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": name, "labels": PART_OF},
            "immutable": True,
            "stringData": data,
        }
        for name, data in entries.items()
    ]


def resources(
    run_id: str, revision: str, profile: Path | str, *, fetchers=2, parsers=2, create_args=()
) -> list[dict]:
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", run_id):
        raise ValueError("invalid run identifier")
    if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}", revision):
        raise ValueError("invalid image tag")
    if min(fetchers, parsers) < 1:
        raise ValueError("workers must have positive initial replica counts")
    profile_text = (ROOT / profile).read_text(encoding="utf-8")
    crawler = f"elasticcrawler/crawler:{revision}"
    simweb = f"elasticcrawler/simweb:{revision}"
    items = [json.loads((BASE / f"{name}.json").read_text()) for name in ("redis", "postgres")]
    pg_image = items[1]["spec"]["template"]["spec"]["containers"][0]["image"]
    items.extend(json.loads((BASE / "network.json").read_text())["items"])

    def cm(name, data):
        return dict(
            apiVersion="v1",
            kind="ConfigMap",
            metadata={"name": name, "labels": PART_OF},
            immutable=True,
            data=data,
        )

    items.extend(
        [
            cm("ec-run", {"EC_RUN_ID": run_id, "EC_PROFILE": PROFILE}),
            cm("ec-profile", {"profile.toml": profile_text}),
            cm(
                "ec-grants",
                {"grants.sql": (ROOT / "deploy/observability/observer-grants.sql").read_text()},
            ),
        ]
    )

    def secret_env(var, group, key):
        return {"name": var, "valueFrom": {"secretKeyRef": {"name": group, "key": key}}}

    app_env = [
        {"name": "PGDATABASE", "value": "elasticcrawler"},
        {"name": "PGHOST", "value": "postgres"},
        {"name": "PGUSER", "value": "elasticcrawler"},
        secret_env("PGPASSWORD", "ec-app", "postgres-password"),
        secret_env("EC_REDIS_URL", "ec-app", "EC_REDIS_URL"),
    ]
    sources = {
        "results": ({"persistentVolumeClaim": {"claimName": "results"}}, "/results"),
        "profile": ({"configMap": {"name": "ec-profile"}}, "/etc/elasticcrawler/profile"),
        "grants": ({"configMap": {"name": "ec-grants"}}, "/etc/elasticcrawler/grants"),
    }

    def workload(kind, name, image, command, *, env=(), mounts=(), replicas=1, memory="384Mi"):
        labels = {**PART_OF, "app.kubernetes.io/name": name}
        container = {
            "name": name,
            "image": image,
            "imagePullPolicy": "IfNotPresent",
            "command": command,
            "envFrom": [{"configMapRef": {"name": "ec-run"}}],
            "env": list(env),
            "securityContext": {
                "allowPrivilegeEscalation": False,
                "capabilities": {"drop": ["ALL"]},
                "runAsNonRoot": True,
                "runAsUser": 10001,
            },
            "resources": {
                "requests": {"cpu": "50m", "memory": "48Mi"},
                "limits": {"memory": memory},
            },
            "volumeMounts": [
                {
                    "name": v,
                    "mountPath": sources[v][1],
                    "readOnly": v != "results" or name == "results",
                }
                for v in mounts
            ],
        }
        pod = {
            "automountServiceAccountToken": False,
            "securityContext": {"fsGroup": 10001, "seccompProfile": {"type": "RuntimeDefault"}},
            "terminationGracePeriodSeconds": 40,
            "volumes": [{"name": v, **sources[v][0]} for v in mounts],
            "containers": [container],
        }
        template = {"metadata": {"labels": labels}, "spec": pod}
        api = {"Deployment": "apps/v1", "Pod": "v1", "Job": "batch/v1"}[kind]
        if kind == "Job":
            pod["restartPolicy"] = "Never"
            spec = {"template": template, "backoffLimit": 2}
        elif kind == "Deployment":
            spec = {"template": template, "selector": {"matchLabels": labels}, "replicas": replicas}
        else:
            spec = pod
        items.append(
            {
                "apiVersion": api,
                "kind": kind,
                "metadata": {"name": name, "labels": labels},
                "spec": spec,
            }
        )
        return pod, container

    distributed = ["python", "-m", "elasticcrawler.distributed"]
    runtime = ["python", "-m", "elasticcrawler.kube_runtime"]
    pod, grants = workload(
        "Job",
        "migrate",
        pg_image,
        ["psql", "-Xq", "-v", "ON_ERROR_STOP=1", "-f", "/etc/elasticcrawler/grants/grants.sql"],
        env=[*app_env[:-1], secret_env("EC_OBSERVER_PASSWORD", "ec-observer", "password")],
        mounts=["grants"],
    )
    pod["initContainers"] = [
        {
            "name": "schema",
            "image": crawler,
            "command": [*distributed, "migrate"],
            "env": app_env[:-1],
            "securityContext": grants["securityContext"],
            "resources": grants["resources"],
        }
    ]
    workload(
        "Job",
        "initialize",
        crawler,
        [
            *distributed,
            "run-create",
            *create_args,
            "--run-id",
            run_id,
            "--profile",
            PROFILE,
            "--revision",
            revision,
            "--partitions",
            "64",
            "--automatic-recovery",
        ],
        env=app_env,
        mounts=["profile"],
    )
    _, site = workload(
        "Deployment",
        "simweb",
        simweb,
        [
            "python",
            "-m",
            "elasticcrawler.simweb",
            "serve",
            "--config",
            PROFILE,
            "--port",
            "8080",
            "--bind",
            "0.0.0.0",
        ],
        env=[
            {"name": "EC_OBSERVE_RUN", "value": run_id},
            {"name": "EC_OBSERVATION_PORT", "value": "9108"},
        ],
        mounts=["profile"],
    )
    site["readinessProbe"] = {"httpGet": {"path": "/healthz", "port": 8080}, "periodSeconds": 3}
    for name, role, replicas in (
        ("fetcher", "fetch-worker", fetchers),
        ("parser", "parse-worker", parsers),
    ):
        _, container = workload(
            "Deployment",
            name,
            crawler,
            [*runtime, role],
            replicas=replicas,
            env=[
                *app_env,
                {"name": "EC_SESSION_FILE", "value": "/tmp/ec-session"},
                *[
                    {"name": var, "valueFrom": {"fieldRef": {"fieldPath": field}}}
                    for var, field in (
                        ("EC_NODE_ID", "metadata.name"),
                        ("EC_POD_UID", "metadata.uid"),
                        ("EC_NAMESPACE", "metadata.namespace"),
                        ("EC_KUBE_NODE", "spec.nodeName"),
                    )
                ],
            ],
        )
        container["readinessProbe"] = {
            "exec": {"command": [*runtime, "ready", role]},
            "periodSeconds": 8,
            "timeoutSeconds": 3,
        }
        container["startupProbe"] = {
            "exec": {"command": ["test", "-f", "/tmp/ec-started"]},
            "periodSeconds": 3,
            "failureThreshold": 40,
        }
    workload(
        "Job",
        "coordinator",
        crawler,
        [*distributed, "coordinator", "--output", f"/results/.progress/{run_id}"],
        env=app_env,
        mounts=["results"],
    )
    workload(
        "Job",
        "export",
        crawler,
        [*runtime, "export"],
        env=app_env,
        mounts=["results", "profile"],
        memory="4Gi",
    )
    workload("Pod", "results", crawler, ["sleep", "infinity"], mounts=["results"], memory="64Mi")
    return items
