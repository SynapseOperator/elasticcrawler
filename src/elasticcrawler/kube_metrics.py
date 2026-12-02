"""Expose the Parser Deployment and HPA replica observations from this namespace."""

import asyncio
import os
import ssl
from pathlib import Path

import aiohttp
from aiohttp import web
from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.core import GaugeMetricFamily

ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")


def replica_values(source: str, resource: dict) -> dict[str, int]:
    status = resource.get("status", {})
    if source == "deployment":
        values = {"deployment_desired": resource["spec"]["replicas"]}
        # These optional DeploymentStatus counts omit zero. Wait for a controller observation.
        if status.get("observedGeneration"):
            values.update(
                deployment_actual=status.get("replicas", 0),
                deployment_ready=status.get("readyReplicas", 0),
            )
        return values
    return {
        key: status[field]
        for key, field in (("hpa_desired", "desiredReplicas"), ("hpa_current", "currentReplicas"))
        if field in status
    }


class ReplicaSamples:
    def __init__(self, run_id: str):
        self.run_id = run_id
        self.samples = {}

    def collect(self):
        replicas = GaugeMetricFamily(
            "elasticcrawler_kube_parser_replicas",
            "Replicas reported by the Parser Deployment or its HPA.",
            labels=["run_id", "source"],
        )
        available = GaugeMetricFamily(
            "elasticcrawler_kube_resource_available",
            "Whether the last namespaced API read supplied the named resource.",
            labels=["run_id", "resource"],
        )
        for source, values in self.samples.items():
            available.add_metric([self.run_id, source], int(values is not None))
            for key, number in (values or {}).items():
                replicas.add_metric([self.run_id, key], number)
        yield replicas
        yield available


async def application():
    run_id = os.environ["EC_RUN_ID"]
    namespace = (ACCOUNT / "namespace").read_text().strip()
    paths = {
        "deployment": f"apps/v1/namespaces/{namespace}/deployments/parser",
        "hpa": (
            f"autoscaling/v2/namespaces/{namespace}/horizontalpodautoscalers/"
            "keda-hpa-elasticcrawler-parser"
        ),
    }
    app = web.Application()
    session_key = web.AppKey("client", aiohttp.ClientSession)
    tls = ssl.create_default_context(cafile=str(ACCOUNT / "ca.crt"))

    async def connection(app):
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=1.5)) as session:
            app[session_key] = session
            yield

    async def metrics(request):
        # Read the current projected token after any kubelet rotation. Two GETs per scrape.
        headers = {"Authorization": "Bearer " + (ACCOUNT / "token").read_text().strip()}

        async def read(source, path):
            url = "https://kubernetes.default.svc/apis/" + path
            try:
                async with request.app[session_key].get(url, ssl=tls, headers=headers) as response:
                    if response.status == 200:
                        return source, replica_values(source, await response.json())
            except (aiohttp.ClientError, TimeoutError):
                pass
            return source, None

        samples = ReplicaSamples(run_id)
        samples.samples = dict(await asyncio.gather(*(read(k, v) for k, v in paths.items())))
        registry = CollectorRegistry()
        registry.register(samples)
        return web.Response(
            body=generate_latest(registry), headers={"Content-Type": "text/plain; version=0.0.4"}
        )

    app.cleanup_ctx.append(connection)
    app.router.add_get("/metrics", metrics)
    return app


if __name__ == "__main__":
    web.run_app(application(), port=9110, access_log=None)
