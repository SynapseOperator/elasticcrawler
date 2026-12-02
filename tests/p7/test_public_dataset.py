import csv
import io
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from p7_public_tables import (  # noqa: E402
    CAPACITY,
    OUTCOMES,
    check_supplements,
    pack_supplements,
    read_table,
    table,
    ttl_summary,
)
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


def test_ttl_export_uses_shared_trial_alias_and_suppresses_private_failure_text(tmp_path):
    local = tmp_path / "supplement"
    public = tmp_path / "public"
    local.mkdir()
    public.mkdir()
    base = dict(
        condition="default",
        replicate=1,
        run_id="private-primary",
        status="valid",
        reason="",
        member_ttl_ms=10000,
        lease_ttl_ms=15000,
        **dict.fromkeys(OUTCOMES, 10),
    )
    retry = dict(
        base,
        condition="short",
        run_id="private-retry",
        status="failed",
        reason="sensitive local path",
        **dict.fromkeys(OUTCOMES),
    )
    records = [base, retry]
    (local / "e4-ttl-trials.csv").write_text(table(records, records[0]))
    agg = ttl_summary(records)
    (local / "e4-ttl-summary.csv").write_text(table(agg, agg[0]))
    assert pack_supplements(tmp_path, public, {"private-primary": "E4-fetcher-r1-a1"}) == (True, 0)
    csv = public / "e4-ttl-trials.csv"
    assert all(term not in csv.read_text() for term in ("private", "sensitive", "reason"))
    assert [r["run_id"] for r in read_table(csv)] == ["E4-fetcher-r1-a1", "E4TTL-short-r1-a1"]
    check_supplements(public, tmp_path)
    assert (tmp_path / "e4-ttl-summary.csv").read_bytes() == (
        public / "e4-ttl-summary.csv"
    ).read_bytes()
    damaged = read_table(csv)
    damaged[0]["recoveries"] = "12"
    csv.write_text(table(damaged, damaged[0]))
    with pytest.raises(ValueError, match="TTL summary differs"):
        check_supplements(public, tmp_path)


def test_no_delay_rebuilds_both_capacity_windows_from_relative_samples(tmp_path):
    stream = [
        dict(run_id="E6-natural-o1", at_ms=t, desired=d, pods=p, sessions=s)
        for t, d, p, s in ((-100, 1, 1, 1), (500, 2, 1, 1), (1000, 2, 2, 1), (2000, 1, 1, 1))
    ]
    row = dict(
        run_id="E6-natural-o1", parser_delay_ms=0, business_seconds=1, full_observation_seconds=2
    )
    for unit, totals in zip(CAPACITY, ((1.5, 3.5), (1, 3), (1, 2)), strict=True):
        row[unit + "_business_seconds"], row[unit + "_observation_seconds"] = totals
    data = tmp_path / "e6-natural.csv"
    data.write_text(table([row], row))
    (tmp_path / "e6-natural-timeline.csv").write_text(table(stream, stream[0]))
    check_supplements(tmp_path, tmp_path)
    assert len(read_table(tmp_path / "e6-natural-capacity-check.csv")) == 6
    row["pod_observation_seconds"] = 2
    data.write_text(table([row], row))
    with pytest.raises(ValueError, match="pod_observation_seconds"):
        check_supplements(tmp_path, tmp_path)
