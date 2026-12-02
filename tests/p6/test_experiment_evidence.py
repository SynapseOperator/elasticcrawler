"""The evidence reader must keep missing signals distinct and prove new capacity did work."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from p6_experiments import Cluster, kube_sample, scale_summary  # noqa: E402


def test_target_refuses_other_namespaces_before_contact():
    with pytest.raises(ValueError, match="dedicated"):
        Cluster("formal", "keda", "kind-elasticcrawler-p6", Path("unused"))
    with pytest.raises(ValueError, match="dedicated"):
        Cluster("formal", "ec-p6-formal", "production", Path("unused"))


def test_no_hpa_has_unknown_recommendation_and_separate_ready():
    item = {
        "kind": "Deployment",
        "metadata": {"name": "parser"},
        "spec": {"replicas": 4},
        "status": {"replicas": 3, "readyReplicas": 1},
    }
    observed = kube_sample([item])
    assert observed["hpa_desired"] is None and observed["hpa_minimum"] is None
    assert observed["deployments"]["parser"] == {"desired": 4, "actual": 3, "ready": 1}


def test_capacity_requires_work_and_observed_scale_not_configured_windows():
    def point(at, count, workers, lag, pending, first=False):
        pods = {n: {"role": "parser", "ready": True, "deleting": None} for n in workers}
        return dict(
            at_ms=at,
            members={"parser-" + n: n for n in workers},
            workers={n: dict(role="parser", node=n, completed=x) for n, x in workers.items()},
            pods=pods,
            deployments={"parser": dict(desired=count, actual=count, ready=count)},
            lag=lag,
            pel=pending,
            delivery_work=None if lag is None else lag + pending,
            backlog=lag,
            hpa_targets={"s0-lag": 5, "s1-pending": 5},
            hpa_minimum=1,
            hpa_maximum=4,
            hpa_desired=count,
            external={
                "s0-lag": {"value": None if first else lag},
                "s1-pending": {"value": pending},
            },
        )

    points = [
        point(1000, 1, {"a": 1}, None, 1, first=True),
        point(3000, 1, {"a": 2}, 19, 1),
        point(5000, 3, {"a": 2, "b": 0, "c": 0}, 10, 4),
        point(7000, 3, {"a": 3, "b": 2, "c": 1}, 0, 0),
        point(11000, 1, {"b": 4}, 0, 0),
    ]
    summary = scale_summary(points)
    assert summary["decision_seconds"] == 2
    assert summary["desired_replica_seconds"] == 22
    assert summary["peak_lag"] == 19 and summary["peak_pel"] == 4
    assert summary["added_processing_nodes"] == ["b", "c"]
    assert summary["capacity_seconds"] == 2
    assert summary["first_empty_seconds"] == 4
    assert summary["milestones_ms"]["hpa_recommends_minimum"] == 11000
