import hashlib
import json
import os
import runpy
import subprocess
import sys
from pathlib import Path

import pytest

from elasticcrawler.simweb.audit import export_truth, verify_truth
from elasticcrawler.simweb.model import Config, Graph


@pytest.fixture
def config() -> Config:
    return Config(seed=73, sites=2, pages=12, min_links=2, max_links=3, internal_ratio=0.75)


def test_verify_persisted_edges(config, tmp_path, monkeypatch):
    truth = tmp_path / "truth.jsonl"
    export_truth(config, truth)

    # A successful verification must not regenerate the expected links as its oracle.
    def fail_if_called(*args):
        pytest.fail("verifier invoked the graph edge generator")

    monkeypatch.setattr(Graph, "links", fail_if_called)
    report = verify_truth(config, truth)
    assert report["pages"] == report["reachable_pages"] == report["unique_urls"] == 12
    assert report["sites"] == 2
    assert report["invalid_links"] == 0
    assert 0 < report["cross_site_edges"] < report["edges"]
    assert sum(report["outdegree_histogram"].values()) == 12


@pytest.mark.parametrize(
    ("damage", "error"),
    [
        ("foreign_edge", "invalid link"),
        ("missing_page", "incomplete target"),
        ("repeat_page", "repeated"),
        ("disconnected", "reachable"),
    ],
)
def test_verify_rejects_bad_graphs(config, tmp_path, damage, error):
    truth = tmp_path / "truth.jsonl"
    export_truth(config, truth)
    rows = [json.loads(line) for line in truth.read_text(encoding="utf-8").splitlines()]
    if damage == "foreign_edge":
        rows[1]["links"][0] = "http://site-999.sim/p/0"
    elif damage == "missing_page":
        rows.pop()
    elif damage == "repeat_page":
        rows[2] = rows[1]
    else:
        # All degrees and destinations remain valid inside two disconnected components.
        for i, row in enumerate(rows[1:]):
            base = i - i % 6
            row["links"] = [rows[1 + base + (i + step) % 6]["url"] for step in (1, 2)]
    truth.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    with pytest.raises(ValueError, match=error):
        verify_truth(config, truth)


def test_failed_export_preserves_prior_file(config, tmp_path, monkeypatch):
    truth = tmp_path / "truth.jsonl"
    truth.write_bytes(b"earlier completed export\n")

    def interrupted(*args):
        raise RuntimeError("interrupted render")

    monkeypatch.setattr(Graph, "render", interrupted)
    with pytest.raises(RuntimeError, match="interrupted"):
        export_truth(config, truth)
    assert truth.read_bytes() == b"earlier completed export\n"
    assert list(tmp_path.iterdir()) == [truth]


def test_truth_across_python_hash_seeds(tmp_path):
    digests = []
    for hash_seed in ("123", "456"):
        output = tmp_path / f"{hash_seed}.jsonl"
        subprocess.run(
            [
                sys.executable,
                "-m",
                "elasticcrawler.simweb",
                "truth",
                "--config",
                "configs/small.toml",
                "--output",
                str(output),
            ],
            env={**os.environ, "PYTHONHASHSEED": hash_seed},
            check=True,
        )
        digests.append(hashlib.sha256(output.read_bytes()).digest())
    assert digests[0] == digests[1]


def test_reconcile_http_on_every_site(tmp_path):
    config_path = Path("configs/small.toml")
    config = Config.from_file(config_path)
    subprocess.run(
        [
            sys.executable,
            "scripts/validate_formal.py",
            "--config",
            str(config_path),
            "--output-dir",
            str(tmp_path),
        ],
        check=True,
    )
    report = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    assert report["truth_sha256"] == report["repeat_sha256"]
    assert report["http_samples_matched"] == config.sites
    assert report["graph"]["reachable_pages"] == config.pages


def test_failed_rerun_archives_previous_success(tmp_path, monkeypatch):
    report = tmp_path / "report.json"
    prior = b'{"http_samples_matched": 4}\n'
    report.write_bytes(prior)
    script = "scripts/validate_formal.py"
    monkeypatch.setattr(
        sys, "argv", [script, "--config", "configs/small.toml", "--output-dir", str(tmp_path)]
    )

    def offline(*args):
        raise OSError("HTTP endpoint unavailable")

    monkeypatch.setattr("elasticcrawler.simweb.server.create_server", offline)
    with pytest.raises(OSError, match="HTTP endpoint unavailable"):
        runpy.run_path(script, run_name="__main__")
    assert (tmp_path / "truth.jsonl").is_file()
    assert not report.exists()
    assert (tmp_path / "previous-report.json").read_bytes() == prior
