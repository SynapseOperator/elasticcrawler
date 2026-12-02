import sys
import tomllib
from collections import Counter
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from p7_supplementary import SPEC, schedule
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
