"""Exercise the public checkout entry point without starting workloads."""

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def cli(*args):
    return subprocess.run(
        [sys.executable, "-m", "experiments", *args], cwd=ROOT, capture_output=True, text=True
    )


def test_plan_retains_two_frozen_populations_and_replicate_order():
    result = cli("plan")
    assert result.returncode == 0, result.stderr
    cells = [line.split() for line in result.stdout.splitlines()]
    assert len(cells) == 192 + 39
    assert len({tuple(cell) for cell in cells}) == len(cells)
    selected = cli("plan", "--experiment", "database", "--rep", "2")
    assert selected.stdout.splitlines() == [
        " ".join(cell) for cell in cells if cell[0] == "S3" and cell[2] == "2"
    ]


def test_run_requires_study_and_propagates_legacy_selection_failure():
    assert cli("run").returncode == 2
    for study in ("scaling", "network"):
        result = cli("run", "--experiment", study, "--condition", "absent")
        assert result.returncode == 2
        assert "no matching matrix" in result.stderr


def test_checkout_verifies_both_published_reductions_without_services():
    result = cli("verify")
    assert result.returncode == 0, result.stderr
    assert "39 cells, 40 attempts" in result.stdout
