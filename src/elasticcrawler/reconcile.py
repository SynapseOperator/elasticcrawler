"""Score persisted HTTP observations using only JSONL files from disk."""

import json
from collections import Counter
from pathlib import Path


def reconcile(run: Path, truth: Path) -> dict:
    with truth.open(encoding="utf-8") as stream:
        manifest = json.loads(next(stream))
        if manifest.get("type") != "manifest" or manifest.get("schema_version") != 1:
            raise ValueError("expected a SimWeb v1 truth manifest")
        expected = {}
        target_edges = set()
        for line in stream:
            row = json.loads(line)
            url = row["url"]
            expected[url] = row["body_bytes"], row["body_sha256"]
            target_edges.update((url, dst) for dst in row["links"])
        if len(expected) != manifest["pages"] or not expected:
            raise ValueError("incomplete truth corpus")

    counts = Counter()
    invalid_pages = []
    wrong_size, wrong_hash = set(), set()
    with (run / "pages.jsonl").open(encoding="utf-8") as stream:
        for line in stream:
            page = json.loads(line)
            url = page["canonical_url"]
            if page["parse_status"] != "ok" or not 200 <= page["status"] < 300:
                invalid_pages.append(url)
                continue
            counts[url] += 1
            if url in expected:
                size, digest = expected[url]
                if size != page["body_bytes"]:
                    wrong_size.add(url)
                if digest != page["body_sha256"]:
                    wrong_hash.add(url)
    observed_edges = set()
    edge_rows = 0
    with (run / "edges.jsonl").open(encoding="utf-8") as stream:
        for line in stream:
            edge = json.loads(line)
            observed_edges.add((edge["source_url"], edge["destination_url"]))
            edge_rows += 1
    with (run / "failures.jsonl").open(encoding="utf-8") as stream:
        failures = [json.loads(line)["canonical_url"] for line in stream]
    metadata = json.loads((run / "run.json").read_text(encoding="utf-8"))
    missing = expected.keys() - counts.keys()
    extra = counts.keys() - expected.keys()
    missed_edges, extra_edges = target_edges - observed_edges, observed_edges - target_edges
    duplicates = counts.total() - len(counts)
    duplicate_edges = edge_rows - len(observed_edges)
    common = len(expected) - len(missing)
    correct_edges = len(target_edges) - len(missed_edges)
    report = {
        "ok": metadata["status"] == "completed"
        and not any(
            (
                missing,
                extra,
                wrong_size,
                wrong_hash,
                missed_edges,
                extra_edges,
                duplicates,
                duplicate_edges,
                failures,
                invalid_pages,
            )
        ),
        "run_id": metadata["run_id"],
        "status": metadata["status"],
        "target_pages": len(expected),
        "successful_pages": len(counts),
        "coverage": common / len(expected),
        "missing_pages": len(missing),
        "extra_pages": len(extra),
        "duplicate_successes": duplicates,
        "wrong_body_bytes": len(wrong_size),
        "wrong_sha256": len(wrong_hash),
        "size_match_rate": (common - len(wrong_size)) / len(expected),
        "sha256_match_rate": (common - len(wrong_hash)) / len(expected),
        "expected_edges": len(target_edges),
        "observed_edges": len(observed_edges),
        "missing_edges": len(missed_edges),
        "extra_edges": len(extra_edges),
        "duplicate_edge_records": duplicate_edges,
        "edge_precision": correct_edges / len(observed_edges)
        if observed_edges
        else float(not target_edges),
        "edge_recall": correct_edges / len(target_edges) if target_edges else 1.0,
        "invalid_page_records": len(invalid_pages),
        "unsuccessful_tasks": len(set(failures + invalid_pages)),
        "differences": {
            "missing_pages": sorted(missing),
            "extra_pages": sorted(extra),
            "duplicate_pages": sorted(u for u, n in counts.items() if n > 1),
            "wrong_body_bytes": sorted(wrong_size),
            "wrong_sha256": sorted(wrong_hash),
            "missing_edges": [list(e) for e in sorted(missed_edges)],
            "extra_edges": [list(e) for e in sorted(extra_edges)],
            "unsuccessful_tasks": sorted(set(failures + invalid_pages)),
            "invalid_page_records": invalid_pages,
        },
    }
    (run / "reconciliation.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report
