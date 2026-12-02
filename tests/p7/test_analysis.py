import csv
import json
from pathlib import Path

import pytest

from scripts.p7_analysis import (
    aggregate,
    describe,
    load_trials,
    units,
    verify_figure_data,
    verify_metrics,
    write_tables,
)


def test_sample_sd_scaling_and_matched_resource_windows():
    assert describe([1, 2, 3])["sd"] == 1
    assert describe([1])["sd"] is None
    assert describe([])["mean"] is None
    records = [
        {
            "experiment_id": "E3",
            "condition_id": "n1",
            "status": "valid",
            "replicate": rep,
            "values": {"pages_per_second": v},
        }
        for rep, v in enumerate([2, 4, 6], 1)
    ] + [
        {
            "experiment_id": "E3",
            "condition_id": "n2",
            "status": "valid",
            "replicate": 1,
            "values": {"pages_per_second": 6},
        },
        {
            "experiment_id": "E6",
            "condition_id": "fixed-4",
            "status": "valid",
            "replicate": 1,
            "values": {"desired_business_seconds": 80, "desired_observation_seconds": 440},
        },
        {
            "experiment_id": "E6",
            "condition_id": "elastic",
            "status": "valid",
            "replicate": 1,
            "values": {"desired_business_seconds": 60, "desired_observation_seconds": 220},
        },
    ]
    matrix = {
        "replicates": 3,
        "E3": {"profile": "local", "conditions": ["n1", "n2"]},
        "E6": {"profile": "local", "conditions": ["fixed-4", "elastic"]},
    }
    results, counts = aggregate(records, matrix)
    assert records[3]["values"]["scaling_speedup"] == 1.5
    assert records[3]["values"]["parallel_efficiency"] == 0.75
    assert records[-1]["values"]["desired_business_savings_fraction"] == 0.25
    assert records[-1]["values"]["desired_observation_savings_fraction"] == 0.5
    assert counts[1]["missing"] == [2, 3]
    assert (
        next(r for r in results if r["condition_id"] == "n1" and r["metric"] == "pages_per_second")[
            "sd"
        ]
        == 2
    )
    assert units("redis_cpu_cores_sample_mean") == "CPU cores"
    assert units("postgres_memory_bytes_sample_peak") == "B"
    assert units("parser_working_set_bytes_sample_mean") == "B"
    assert units("wrong_body_bytes") == "count"
    assert units("max_fetcher_page_fraction") == units("fetcher_pages_cv") == "ratio"
    assert units("close_ms") == "Unix ms"


def test_sql_fetcher_work_imbalance_uses_all_scored_pages(tmp_path):
    score = {"ok": True, "successful_pages": 8, "target_pages": 8, "coverage": 1}
    (tmp_path / "reconciliation.json").write_text(json.dumps(score))
    sql = tmp_path / "distributed-state.json"
    sql.write_text(json.dumps({"postgres": {"fetcher_tasks": {"a": 2, "b": 6}}}))
    report = {
        "valid": True,
        "evidence": ["reconciliation.json", sql.name],
        "metrics": {
            "business_seconds": 2,
            "pages_per_second": 4,
            "successful_pages": 8,
            "workers_fetching": 2,
            "workers_parsing": 2,
        },
    }
    result = verify_metrics(tmp_path, "E3", "n2", report)
    assert (result["max_fetcher_page_fraction"], result["fetcher_pages_cv"]) == (0.75, 0.5)
    sql.write_text(json.dumps({"postgres": {"fetcher_tasks": {"a": 2, "b": 4}}}))
    with pytest.raises(ValueError, match="SQL Fetcher page totals"):
        verify_metrics(tmp_path, "E3", "n2", report)


def test_broken_identity_and_input_checks_preserve_failed_attempts(tmp_path):
    matrix = {
        "protocol": 1,
        "replicates": 3,
        "application_revision": "demo",
        "E2A": {"conditions": ["io-async-10"], "profile": "fixture"},
    }

    def attempt(name, status):
        folder = tmp_path / "E2A/io-async-10/r1" / name
        folder.mkdir(parents=True)
        meta = {
            "experiment_id": "E2A",
            "condition_id": "io-async-10",
            "replicate": 1,
            "run_id": name,
            "profile": "fixture",
            "status": status,
            "application_revision": "demo",
            "image_ref": None,
            "start_utc": "2026-01-01T00:00:00+00:00",
            "end_utc": "2026-01-01T00:01:00+00:00",
            "code_revision": "abc",
        }
        (folder / "trial.json").write_text(json.dumps(meta))
        if status == "valid":
            metrics = {
                "requests": 1,
                "successes": 1,
                "failures": 0,
                "seconds": 1,
                "throughput_per_second": 1,
                "client_peak_rss_bytes": 1024,
                "p50_seconds": 1,
                "p95_seconds": 1,
                "p99_seconds": 1,
            }
            (folder / "metrics.json").write_text(
                json.dumps(
                    dict(
                        valid=True, metrics=metrics, evidence=["raw.json"], corpus_sha256="fixture"
                    )
                )
            )
            (folder / "raw.json").write_text(
                json.dumps(
                    dict(
                        metrics=metrics,
                        content_verified=True,
                        requests=[{"error": None, "seconds": 1}],
                    )
                )
            )
        return folder

    attempt("bad", "failed")
    valid = attempt("success", "valid")
    records = load_trials(tmp_path, matrix)
    assert len(records) == 2
    counts = write_tables(tmp_path, tmp_path / "summary", records, matrix)
    assert (counts[0]["valid"], counts[0]["failed"], counts[0]["missing"]) == (1, 1, [2, 3])
    with (tmp_path / "summary/trials.csv").open() as source:
        assert len(list(csv.DictReader(source))) == 2
    second = attempt("again", "valid")
    with pytest.raises(ValueError, match="duplicate valid replicate"):
        load_trials(tmp_path, matrix)
    meta = json.loads((second / "trial.json").read_text())
    meta["status"] = "failed"
    (second / "trial.json").write_text(json.dumps(meta))
    raw = json.loads((valid / "raw.json").read_text())
    raw["requests"] = []
    (valid / "raw.json").write_text(json.dumps(raw))
    with pytest.raises(ValueError, match="HTTP outcomes"):
        load_trials(tmp_path, matrix)


def test_scalar_figure_coordinates_recompute_units_and_preserve_missingness(tmp_path: Path):
    records = [{"run_id": "one", "replicate": 1, "status": "valid", "values": {"mem_bytes": 2**20}}]
    file = tmp_path / "coordinates.csv"
    header = "run_id,replicate,figure,metric,x,y,transform\n"
    file.write_text(header + f"one,1,test,mem_bytes,0,1,{1 / 2**20}\n")
    assert verify_figure_data(records, file) == 1
    file.write_text(header + f"one,1,test,mem_bytes,0,2,{1 / 2**20}\n")
    with pytest.raises(ValueError, match="figure and trial disagree"):
        verify_figure_data(records, file)
