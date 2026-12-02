"""Target validation precedes all experiment network or process mutations."""

import json
from types import SimpleNamespace

import pytest

from scripts.p71_fault_network import service


@pytest.mark.parametrize("foreign", ["compose project", "run", "host network", "shared network"])
def test_network_apparatus_refuses_foreign_or_shared_namespaces(foreign):
    run = "s71-redis-partition-scope"
    project = "elasticcrawler-p7-" + run
    networks = {project + "_default": {"IPAddress": "10.235.72.10"}}
    labels = {"com.docker.compose.project": project, "com.docker.compose.service": "fetcher"}
    config = {"Labels": labels, "Env": ["EC_RUN_ID=" + run]}
    host = {"NetworkMode": project + "_default", "RestartPolicy": {"Name": "no"}}
    if foreign == "compose project":
        labels["com.docker.compose.project"] = "unrelated"
    elif foreign == "run":
        config["Env"] = ["EC_RUN_ID=another-run"]
    elif foreign == "host network":
        host["NetworkMode"] = "host"
    else:
        networks["another-service"] = {"IPAddress": "10.10.10.2"}
    row = dict(
        Config=config,
        HostConfig=host,
        NetworkSettings={"Networks": networks},
        State={"Running": True},
    )

    def inspect(*command):
        assert command == ("inspect", "fixture")
        return json.dumps([row])

    with pytest.raises(ValueError):
        service(SimpleNamespace(project=project, run_id=run, docker=inspect), "fetcher", "fixture")
