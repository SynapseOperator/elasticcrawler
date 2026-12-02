"""Render the namespaced P5 monitoring stack and native KEDA Redis Streams triggers."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
P5 = ROOT / "deploy/observability"
P6 = ROOT / "deploy/kubernetes/monitoring"
PROM = "prom/prometheus:v3.16.0@sha256:e04987641b57704f408e31f6373ba4138ecf27cb4a165d24aabb6c38fddd0f06"
GRAFANA = (
    "grafana/grafana:13.3.2@sha256:81556409ba48b2b922e0adb69a2511337d8ba7578f11962eefa6149a2d815101"
)
HPA = "keda-hpa-elasticcrawler-parser"


def autoscaling(run_id: str, max_replicas: int = 6, lag_target: int = 32, pending_target: int = 32):
    if min(max_replicas, lag_target, pending_target) < 1:
        raise ValueError("replica bounds and scaler targets must be positive")
    auth = "pages-reader"
    return [
        {
            "apiVersion": "keda.sh/v1alpha1",
            "kind": "TriggerAuthentication",
            "metadata": {"name": auth},
            "spec": {
                "secretTargetRef": [
                    {"parameter": key, "name": "ec-keda", "key": key}
                    for key in ("username", "password")
                ]
            },
        },
        {
            "apiVersion": "keda.sh/v1alpha1",
            "kind": "ScaledObject",
            "metadata": {"name": "elasticcrawler-parser"},
            "spec": {
                "scaleTargetRef": {"name": "parser"},
                "pollingInterval": 5,
                "minReplicaCount": 1,
                "maxReplicaCount": max_replicas,
                "advanced": {
                    "horizontalPodAutoscalerConfig": {
                        "behavior": {
                            "scaleUp": {"stabilizationWindowSeconds": 0},
                            "scaleDown": {
                                "stabilizationWindowSeconds": 30,
                                "policies": [{"type": "Pods", "value": 1, "periodSeconds": 15}],
                            },
                        },
                    },
                },
                "triggers": [
                    {
                        "type": "redis-streams",
                        "name": name,
                        "metricType": "AverageValue",
                        "authenticationRef": {"name": auth},
                        "metadata": {
                            "address": f"redis.ec-p6-{run_id}.svc:6379",
                            "stream": f"ec:{{{run_id}}}:pages",
                            "consumerGroup": "parsers",
                            parameter: str(target),
                        },
                    }
                    for name, parameter, target in (
                        ("pages-lag", "lagCount", lag_target),
                        ("pages-pending", "pendingEntriesCount", pending_target),
                    )
                ]
                + [
                    {
                        "type": "prometheus",
                        "name": "lag-freshness",
                        "metricType": "AverageValue",
                        "metadata": {
                            "serverAddress": f"http://prometheus.ec-p6-{run_id}.svc:9090",
                            "threshold": "1",
                            "ignoreNullValues": "false",
                            "timeout": "2s",
                            # KEDA 2.21.0 reports an indeterminate Redis lag as zero.
                            # Return zero only for a known lag from a recently sampled Redis.
                            # An empty vector becomes a scaler error and inhibits a scale-down.
                            "query": (
                                f'0 * (elasticcrawler_stream_lag{{run_id="{run_id}",stage="pages"}} >= 0) '
                                'and on(job,instance) (elasticcrawler_source_up{source="redis"} == 1) '
                                "and on(job,instance) ((time() - "
                                'elasticcrawler_source_last_success_timestamp_seconds{source="redis"}) < 12)'
                            ),
                        },
                    }
                ],
            },
        },
    ]


def component(
    name,
    image,
    port,
    path,
    *,
    command=None,
    args=None,
    env=(),
    volumes=(),
    mounts=(),
    user,
    memory,
    account=None,
):
    labels = {"app": name}
    probe = {"httpGet": {"path": path, "port": port}, "periodSeconds": 5, "timeoutSeconds": 3}
    container = {
        "name": name,
        "image": image,
        "imagePullPolicy": "IfNotPresent",
        "ports": [{"name": "http", "containerPort": port}],
        "readinessProbe": probe,
        "startupProbe": {**probe, "failureThreshold": 36},
        "securityContext": {
            "runAsNonRoot": True,
            "runAsUser": user,
            "allowPrivilegeEscalation": False,
            "capabilities": {"drop": ["ALL"]},
        },
        "resources": {"requests": {"cpu": "25m", "memory": "48Mi"}, "limits": {"memory": memory}},
        "env": list(env),
        "volumeMounts": list(mounts),
    }
    if command:
        container["command"] = command
    if args:
        container["args"] = args
    if name in {"observer", "replica-observer"}:
        container["securityContext"]["readOnlyRootFilesystem"] = True
    pod = {
        "automountServiceAccountToken": bool(account),
        "securityContext": {"fsGroup": user, "seccompProfile": {"type": "RuntimeDefault"}},
        "containers": [container],
        "volumes": list(volumes),
    }
    if account:
        pod["serviceAccountName"] = account
    return [
        {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": name},
            "spec": {
                "replicas": 1,
                "selector": {"matchLabels": labels},
                "strategy": {"type": "Recreate"},
                "template": {"metadata": {"labels": labels}, "spec": pod},
            },
        },
        {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": name},
            "spec": {
                "selector": labels,
                "ports": [{"name": "http", "port": port, "targetPort": port}],
            },
        },
    ]


def monitoring(run_id: str, image: str):
    prom_cfg = P5 / "prometheus"
    grafana_cfg = P5 / "grafana"
    config = {
        "ec-prometheus": {
            "prometheus.yml": (prom_cfg / "prometheus.yml").read_text("utf-8").rstrip()
            + "\n"
            + (P6 / "scrape-job.yml").read_text("utf-8"),
            "alerts.yml": (prom_cfg / "alerts.yml").read_text("utf-8").rstrip()
            + "\n"
            + (P6 / "alerts-group.yml").read_text("utf-8"),
        },
        "ec-datasources": {
            "prometheus.yml": (grafana_cfg / "provisioning/datasources/prometheus.yml").read_text(
                "utf-8"
            ),
        },
        "ec-providers": {
            "elasticcrawler.yml": (
                grafana_cfg / "provisioning/dashboards/elasticcrawler.yml"
            ).read_text("utf-8"),
        },
        "ec-dashboards": {
            path.name: path.read_text("utf-8")
            for path in [
                *sorted((grafana_cfg / "dashboards").glob("*.json")),
                P6 / "autoscaling.json",
            ]
        },
    }
    resources = [
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name}, "data": data}
        for name, data in config.items()
    ]
    for name, capacity in (("prometheus-data", "2Gi"), ("grafana-data", "512Mi")):
        resources.append(
            {
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": {"name": name},
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "resources": {"requests": {"storage": capacity}},
                },
            }
        )
    account = "replica-observer"
    resources.extend(
        [
            {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": account}},
            {
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "Role",
                "metadata": {"name": account},
                "rules": [
                    {
                        "apiGroups": ["apps"],
                        "resources": ["deployments"],
                        "resourceNames": ["parser"],
                        "verbs": ["get"],
                    },
                    {
                        "apiGroups": ["autoscaling"],
                        "resources": ["horizontalpodautoscalers"],
                        "resourceNames": [HPA],
                        "verbs": ["get"],
                    },
                ],
            },
            {
                "apiVersion": "rbac.authorization.k8s.io/v1",
                "kind": "RoleBinding",
                "metadata": {"name": account},
                "roleRef": {
                    "apiGroup": "rbac.authorization.k8s.io",
                    "kind": "Role",
                    "name": account,
                },
                "subjects": [{"kind": "ServiceAccount", "name": account}],
            },
        ]
    )
    observer_password = {"secretKeyRef": {"name": "ec-observer", "key": "password"}}
    run_env = {"name": "EC_RUN_ID", "value": run_id}
    resources += component(
        "observer",
        image,
        8080,
        "/healthz",
        user=10001,
        memory="256Mi",
        command=["python", "-m", "elasticcrawler.observer"],
        env=[
            run_env,
            {"name": "PGPASSWORD", "valueFrom": observer_password},
            {"name": "EC_REDIS_PASSWORD", "valueFrom": observer_password},
            *(
                {"name": k, "value": v}
                for k, v in {
                    "EC_REDIS_URL": "redis://ec_observer@redis:6379/0",
                    "PGHOST": "postgres",
                    "PGDATABASE": "elasticcrawler",
                    "PGUSER": "ec_observer",
                    "EC_SIMWEB_OBSERVATIONS_URL": "http://simweb:9108/observations",
                    "EC_RUNS_DIR": "/app/artifacts/runs",
                    "EC_GRAFANA_URL": "http://127.0.0.1:23000",
                }.items()
            ),
        ],
        volumes=[
            {"name": "results", "persistentVolumeClaim": {"claimName": "results", "readOnly": True}}
        ],
        mounts=[{"name": "results", "mountPath": "/app/artifacts/runs", "readOnly": True}],
    )
    resources += component(
        account,
        image,
        9110,
        "/metrics",
        user=10001,
        memory="96Mi",
        account=account,
        command=["python", "-m", "elasticcrawler.kube_metrics"],
        env=[run_env],
    )
    resources += component(
        "prometheus",
        PROM,
        9090,
        "/-/ready",
        user=65534,
        memory="512Mi",
        args=["--config.file=/etc/prometheus/prometheus.yml", "--storage.tsdb.path=/prometheus"],
        volumes=[
            {"name": "config", "configMap": {"name": "ec-prometheus"}},
            {"name": "data", "persistentVolumeClaim": {"claimName": "prometheus-data"}},
        ],
        mounts=[
            {"name": "config", "mountPath": "/etc/prometheus", "readOnly": True},
            {"name": "data", "mountPath": "/prometheus"},
        ],
    )
    paths = {
        "ec-datasources": "/etc/grafana/provisioning/datasources",
        "ec-providers": "/etc/grafana/provisioning/dashboards",
        "ec-dashboards": "/etc/elasticcrawler/dashboards",
    }
    grafana_env = {
        "GF_AUTH_ANONYMOUS_ENABLED": "true",
        "GF_AUTH_ANONYMOUS_ORG_ROLE": "Viewer",
        "GF_AUTH_DISABLE_LOGIN_FORM": "true",
        "GF_AUTH_BASIC_ENABLED": "false",
        "GF_USERS_ALLOW_SIGN_UP": "false",
        "GF_ANALYTICS_REPORTING_ENABLED": "false",
        "GF_ANALYTICS_CHECK_FOR_UPDATES": "false",
        "GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES": "false",
        "GF_PLUGINS_PREINSTALL_DISABLED": "true",
        "GF_DASHBOARDS_MIN_REFRESH_INTERVAL": "3s",
        "GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH": "/etc/elasticcrawler/dashboards/overview.json",
    }
    resources += component(
        "grafana",
        GRAFANA,
        3000,
        "/api/health",
        user=472,
        memory="512Mi",
        env=[{"name": k, "value": v} for k, v in grafana_env.items()]
        + [
            {
                "name": "GF_SECURITY_ADMIN_PASSWORD",
                "valueFrom": {"secretKeyRef": {"name": "ec-grafana", "key": "password"}},
            }
        ],
        volumes=[{"name": name, "configMap": {"name": name}} for name in paths]
        + [{"name": "data", "persistentVolumeClaim": {"claimName": "grafana-data"}}],
        mounts=[{"name": name, "mountPath": path, "readOnly": True} for name, path in paths.items()]
        + [{"name": "data", "mountPath": "/var/lib/grafana"}],
    )
    return resources
