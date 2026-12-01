import json

import pytest

from elasticcrawler.reconcile import reconcile


def write_rows(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


@pytest.mark.parametrize(
    "damage,field",
    [
        ("none", "ok"),
        ("http_error", "invalid_page_records"),
        ("parse_error", "invalid_page_records"),
        ("missing_page", "missing_pages"),
        ("extra_page", "extra_pages"),
        ("duplicate", "duplicate_successes"),
        ("bytes", "wrong_body_bytes"),
        ("sha", "wrong_sha256"),
        ("missing_edge", "missing_edges"),
        ("extra_edge", "extra_edges"),
        ("failed", "unsuccessful_tasks"),
        ("duplicate_edge", "duplicate_edge_records"),
        ("unfinished", "status"),
    ],
)
def test_independent_disk_comparison(tmp_path, damage, field):
    a, b = "http://site-001.sim/A", "http://site-001.sim/b"
    truth = tmp_path / "oracle.jsonl"
    expected = [
        {"url": a, "body_bytes": 11, "body_sha256": "a" * 64, "links": [b]},
        {"url": b, "body_bytes": 20, "body_sha256": "b" * 64, "links": [a]},
    ]
    write_rows(truth, [{"type": "manifest", "schema_version": 1, "pages": 2}, *expected])
    pages = [
        {
            "canonical_url": p["url"],
            "parse_status": "ok",
            "status": 200,
            "body_bytes": p["body_bytes"],
            "body_sha256": p["body_sha256"],
        }
        for p in expected
    ]
    edges = [{"source_url": a, "destination_url": b}, {"source_url": b, "destination_url": a}]
    failures = []
    status = "completed"
    match damage:
        case "http_error":
            pages[0]["status"] = 404
        case "parse_error":
            pages[0]["parse_status"] = "error"
        case "missing_page":
            pages.pop()
        case "extra_page":
            pages.append(dict(pages[0], canonical_url=a + "A"))
        case "duplicate":
            pages.append(pages[0])
        case "bytes":
            pages[0]["body_bytes"] += 3
        case "sha":
            pages[1]["body_sha256"] = "c" * 64
        case "missing_edge":
            edges.pop()
        case "extra_edge":
            edges.append({"source_url": a, "destination_url": a})
        case "duplicate_edge":
            edges.append(edges[0])
        case "failed":
            failures.append({"canonical_url": b})
        case "unfinished":
            status = "cancelled"
    write_rows(tmp_path / "pages.jsonl", pages)
    write_rows(tmp_path / "edges.jsonl", edges)
    write_rows(tmp_path / "failures.jsonl", failures)
    write_rows(tmp_path / "run.json", [{"run_id": "trial", "status": status}])
    scored = reconcile(tmp_path, truth)
    assert scored["ok"] == (damage == "none")
    assert scored[field] == ("cancelled" if damage == "unfinished" else 1)
    assert scored == json.loads((tmp_path / "reconciliation.json").read_text(encoding="utf-8"))
    if damage == "missing_page":
        assert scored["coverage"] == scored["size_match_rate"] == scored["sha256_match_rate"] == 0.5
    if damage == "missing_edge":
        assert scored["edge_recall"] == 0.5
    if damage == "extra_edge":
        assert scored["edge_precision"] == 2 / 3
