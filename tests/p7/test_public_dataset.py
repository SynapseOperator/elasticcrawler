import csv
import io
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from p7_publish import compact_trials, read_trials, redraw, stats_tables  # noqa: E402


def test_public_csv_roundtrip_keeps_missing_values_and_unsuccessful_attempts(tmp_path):
    matrix = {"replicates": 2, "E5R": {"conditions": ["resize"], "profile": "configs/test.toml"}}
    common = dict(
        experiment_id="E5R", condition_id="resize", status="valid", parameters=["private-argument"]
    )
    rows = [
        {
            **common,
            "replicate": 1,
            "run_id": "private-attempt",
            "status": "failed",
            "error": "private-log",
            "start_utc": "01:00",
            "values": {},
        },
        {
            **common,
            "replicate": 1,
            "run_id": "private-one",
            "start_utc": "02:00",
            "values": {"growth_moved_partitions": 0, "growth_settlement_ms": None},
        },
        {
            **common,
            "replicate": 2,
            "run_id": "private-two",
            "start_utc": "03:00",
            "values": {"growth_moved_partitions": 4},
        },
    ]
    content, aliases = compact_trials(rows)
    assert "private" not in content
    assert aliases["private-one"] == "E5R-resize-r1-a2"
    (tmp_path / "trials.csv").write_text(content)
    restored = read_trials(tmp_path)
    assert restored[1]["values"] == rows[1]["values"]
    assert "growth_settlement_ms" not in restored[2]["values"]
    tables = stats_tables(restored, matrix)
    counts = next(csv.DictReader(io.StringIO(tables["conditions.csv"])))
    assert (counts["failed"], counts["valid"], float(counts["success_fraction"])) == (
        "1",
        "2",
        2 / 3,
    )
    metrics = {r["metric"]: r for r in csv.DictReader(io.StringIO(tables["summary.csv"]))}
    assert float(metrics["growth_moved_partitions"]["sd"]) == pytest.approx(8**0.5)
    assert metrics["growth_settlement_ms"]["missing_values"] == "2"
    (tmp_path / "summary.csv").write_text(tables["summary.csv"].replace("2.828427", "99.99"))
    with pytest.raises(ValueError, match="summary.csv differs"):
        redraw(tmp_path, tmp_path / "check", matrix)
