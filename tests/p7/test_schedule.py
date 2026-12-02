import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import p7
from p7_kube import integrate


def test_frozen_schedule_has_distinct_replicates_and_blocked_order():
    spec = p7.matrix()
    rows = list(p7.schedule(spec, p7.EXPERIMENTS))
    assert len(rows) == len(set(rows)) == 192
    assert rows == list(p7.schedule(spec, p7.EXPERIMENTS))
    io = list(p7.schedule(spec, ["E2A"]))
    assert [r[2] for r in io] == [1] * 8 + [2] * 8 + [3] * 8
    assert set(r[1] for r in io[:8]) == set(spec["E2A"]["conditions"])
    assert list(p7.schedule(spec, ["E2A"], "io-thread-10", 3)) == [("E2A", "io-thread-10", 3)]


def test_resume_checks_persisted_evidence_before_skipping(tmp_path, monkeypatch):
    monkeypatch.setattr(p7, "OUT", tmp_path)
    d = tmp_path / "E1/formal/r1/prior"
    d.mkdir(parents=True)
    import hashlib

    p7.save(
        d / "trial.json",
        dict(status="valid", matrix_sha256=hashlib.sha256(p7.MATRIX.read_bytes()).hexdigest()),
    )
    p7.save(d / "metrics.json", dict(valid=True, metrics={"coverage": 1}, evidence=["score.json"]))
    with pytest.raises(ValueError, match="changed"):
        p7.execute(p7.matrix(), "E1", "formal", 1)
    (d / "score.json").write_text(json.dumps({"coverage": 1}), encoding="utf8")
    assert p7.execute(p7.matrix(), "E1", "formal", 1) == "existing"


def test_replica_integral_clips_both_boundaries_and_rejects_missing_window():
    samples = [{"at_ms": t, "n": n} for t, n in ((0, 1), (1000, 4), (5000, 2), (9000, 1))]
    assert integrate(samples, 500, 6000, lambda r: r["n"]) == 18.5
    with pytest.raises(ValueError, match="span"):
        integrate(samples, 0, 9500, lambda r: r["n"])
