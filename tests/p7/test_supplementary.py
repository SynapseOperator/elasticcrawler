import sys
import tomllib
from collections import Counter
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import p71_analysis
from p7 import save
from p7_supplementary import SPEC, schedule, verified_study
from p71_analysis import summarize


def test_supplementary_design_is_blocked_and_keeps_distinct_kill_trials():
    spec = tomllib.loads((SPEC / "matrix.toml").read_text("utf-8"))
    design = list(schedule(spec))
    assert len(set(design)) == len(design) == 39
    assert Counter(group for group, _, _ in design) == {
        "S3": 12,
        "S4Pause": 3,
        "S4Kill": 12,
        "Net": 9,
        "Partition": 3,
    }
    for group, config in ((g, spec[g]) for g in {cell[0] for cell in design}):
        for rep in range(1, config["repetitions"] + 1):
            assert {c for g, c, r in design if g == group and r == rep} == set(config["conditions"])


def test_supplementary_statistics_use_trials_and_expose_unsuccessful_attempts():
    rows = [
        {"study": "S", "condition": "c", "status": status, "replicate": i, "elapsed_ms": value}
        for i, (status, value) in enumerate(
            [("valid", 2), ("failed", 100), ("valid", 4), ("valid", None)]
        )
    ]
    (summary,) = summarize(rows)
    assert (summary["n"], summary["valid"], summary["attempts"]) == (2, 3, 4)
    assert summary["mean"] == 3 and summary["sample_sd"] == pytest.approx(2**0.5)


def test_resume_requires_treatment_specific_evidence_and_matching_identity(tmp_path):
    record = {"run_id": "s71-example", "study": "Net"}
    save(
        tmp_path / "metrics.json",
        dict(
            valid=True,
            run_id=record["run_id"],
            metrics={"target_pages": 2400},
            evidence=["score.json"],
        ),
    )
    save(tmp_path / "score.json", {"ok": True})
    assert not verified_study(tmp_path, record)
    save(tmp_path / "network.json", {"direction": "SimWeb eth0 egress"})
    assert verified_study(tmp_path, record)
    assert not verified_study(tmp_path, {**record, "run_id": "s71-another"})


def test_public_statistics_detect_discrepant_measurements_and_duplicate_trials(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(p71_analysis, "PUBLIC", tmp_path)
    monkeypatch.setattr(p71_analysis, "schedule", lambda spec: [("Net", "net-delay", 1)])
    row = dict(
        study="Net",
        condition="net-delay",
        replicate=1,
        run_id="trial",
        status="valid",
        protocol_fingerprint=p71_analysis.fingerprint("Net"),
        pages_per_second=42.5,
    )
    destination = tmp_path / "trials.csv"
    p71_analysis.write_csv(destination, [row])
    p71_analysis.write_csv(tmp_path / "summary.csv", summarize([row]))
    p71_analysis.check_public()
    p71_analysis.write_csv(destination, [{**row, "pages_per_second": 40.1}])
    with pytest.raises(ValueError, match="summary.csv"):
        p71_analysis.check_public()
    p71_analysis.write_csv(destination, [row, row])
    with pytest.raises(ValueError, match="duplicate"):
        p71_analysis.check_public()
