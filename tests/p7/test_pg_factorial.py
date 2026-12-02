import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from p71_pg_report import CONDITIONS, effects


def test_paired_factorial_keeps_block_baselines_and_interaction_separate():
    rows = [
        dict(
            condition=c,
            replicate=i,
            pages_per_second=100 * i + diff,
            business_seconds=200 * i - diff,
        )
        for i in (1, 2, 3)
        for c, diff in zip(CONDITIONS, (0, 4, 8, 16), strict=True)
    ]
    contrasts = effects(rows[::-1])
    assert len(contrasts) == 42
    for r in contrasts:
        expected = {
            "off_at_single": 4,
            "off_at_batch": 8,
            "batch_at_on": 8,
            "batch_at_off": 12,
            "commit_main": 6,
            "batch_main": 10,
            "interaction": 4,
        }
        assert r["value"] == expected[r["contrast"]] * (
            1 if r["metric"] == "pages_per_second" else -1
        )
    with pytest.raises(ValueError, match="complete paired"):
        effects(rows[:-1] + [rows[0]])
