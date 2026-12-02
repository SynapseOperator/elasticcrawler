import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import p7


def test_supplementary_fault_runner_is_part_of_the_same_workload_fence(tmp_path, monkeypatch):
    monkeypatch.setattr(p7, "OUT", tmp_path)
    folder = tmp_path / "supplement/e4-ttl/short/r1/in-flight"
    folder.mkdir(parents=True)
    record = {"run_id": "in-flight", "experiment_id": "E4TTL", "status": "failed"}
    p7.save(folder / "trial.json", record)
    queries = []

    def active(*args):
        queries.append(args)
        return "dc38a"

    monkeypatch.setattr(p7, "capture", active)
    with pytest.raises(RuntimeError, match="still owns active workloads"):
        p7.reconcile_interrupted()
    assert queries[0][-1] == "label=com.docker.compose.project=elasticcrawler-p7-in-flight"


def test_orphaned_scheduler_preserves_live_runner_and_adopts_finished_result(tmp_path, monkeypatch):
    monkeypatch.setattr(p7, "OUT", tmp_path)
    folder = tmp_path / "E2B/parse-small-sync-1/r1/orphan"
    folder.mkdir(parents=True)
    row = dict(
        run_id="orphan",
        experiment_id="E2B",
        condition_id="parse-small-sync-1",
        replicate=1,
        status="running",
    )
    p7.save(folder / "trial.json", row)
    live = SimpleNamespace(
        info={
            "pid": 45,
            "create_time": 2,
            "cmdline": ["python", "scripts/p7_e2.py", "--output", str(folder)],
        }
    )
    monkeypatch.setattr(p7.psutil, "process_iter", lambda fields: [live])
    with pytest.raises(RuntimeError, match="live runner"):
        p7.reconcile_interrupted()
    assert p7.read(folder / "trial.json") == row
    monkeypatch.setattr(p7.psutil, "process_iter", lambda fields: [])
    p7.save(folder / "raw.json", {"seconds": 4})
    p7.save(
        folder / "metrics.json",
        dict(run_id="orphan", valid=True, evidence=["raw.json"], metrics={"seconds": 4}),
    )
    p7.reconcile_interrupted()
    restored = p7.read(folder / "trial.json")
    assert restored["status"] == "valid" and restored["end_utc"] and restored["recovered_metadata"]


def test_interrupted_compose_waits_for_namespaced_workload(tmp_path, monkeypatch):
    monkeypatch.setattr(p7, "OUT", tmp_path)
    folder = tmp_path / "E1/formal/r1/stale"
    folder.mkdir(parents=True)
    p7.save(folder / "trial.json", dict(status="running", run_id="stale", experiment_id="E1"))
    monkeypatch.setattr(p7.psutil, "process_iter", lambda fields: [])
    queries = []

    def capture(*cmd):
        queries.append(cmd)
        return "a-container" if len(queries) == 1 else ""

    monkeypatch.setattr(p7, "capture", capture)
    with pytest.raises(RuntimeError, match="active workloads"):
        p7.reconcile_interrupted()
    p7.reconcile_interrupted()
    assert p7.read(folder / "trial.json")["status"] == "interrupted"
    assert all(q[-1] == "label=com.docker.compose.project=elasticcrawler-p7-stale" for q in queries)


def test_filtered_status_counts_only_selected_replicate(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(p7, "OUT", tmp_path)
    for rep in (1, 2):
        folder = tmp_path / f"E5/4-5-ring-128/r{rep}/trial-{rep}"
        folder.mkdir(parents=True)
        p7.save(
            folder / "trial.json",
            dict(experiment_id="E5", condition_id="4-5-ring-128", replicate=rep, status="valid"),
        )
    monkeypatch.setattr(
        sys,
        "argv",
        ["p7", "status", "--experiment", "E5", "--condition", "4-5-ring-128", "--rep", "1"],
    )
    p7.main()
    assert capsys.readouterr().out.split()[:5] == ["E5", "1", "planned", "1", "valid"]


def test_retry_keeps_failed_kubernetes_evidence_and_requires_quiet_namespace(tmp_path, monkeypatch):
    monkeypatch.setattr(p7, "OUT", tmp_path)
    folder = tmp_path / "E6/fixed-1/r1/orphan"
    folder.mkdir(parents=True)
    record = dict(status="failed", run_id="orphan", experiment_id="E6", reason="export failed")
    p7.save(folder / "trial.json", record)
    queries = []

    def capture(*args):
        queries.append(args)
        return "pod/parser-ready" if len(queries) == 1 else ""

    monkeypatch.setattr(p7, "capture", capture)
    with pytest.raises(RuntimeError, match="still owns active workloads"):
        p7.reconcile_interrupted()
    p7.reconcile_interrupted()
    assert p7.read(folder / "trial.json") == record
    assert all(
        "ec-p6-orphan" in q and "get" in q and "app.kubernetes.io/name!=results" in q
        for q in queries
    )
