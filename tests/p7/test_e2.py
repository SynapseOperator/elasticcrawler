import json

import pytest

from scripts.p7_e2 import (
    io_order,
    measure_io,
    measure_parser,
    parse_load,
    prepare,
    read_corpus,
    validate_reply,
)


def test_fixed_http_workload_matches_both_real_clients_and_server_samples(tmp_path):
    corpus = tmp_path / "sample.jsonl"
    prepare(corpus, count=4)
    pages = read_corpus(corpus)
    assert io_order(4) == io_order(4)
    for mode in ("async", "thread"):
        report = measure_io(mode, 4, pages)
        rows = report["requests"]
        assert [r["index"] for r in rows] == io_order(4)
        assert {r["error"] for r in rows} == {None}
        assert report["metrics"]["requests"] == report["metrics"]["successes"] == 16
        assert 1 < report["metrics"]["peak_http"] <= 4
        assert report["metrics"]["server_peak_rss_bytes"] > 0
        assert report["metrics"]["p99_seconds"] >= report["metrics"]["p50_seconds"]
    with pytest.raises(ValueError, match="differs"):
        validate_reply(0, b"changed", None, 0.1, [(7, b"wrong")])
    with pytest.raises(FileExistsError):
        prepare(corpus, count=1)
    entry = json.loads(corpus.read_text().splitlines()[0])
    entry["url"] = "http://example.org/p/0"
    corpus.write_text(json.dumps(entry))
    with pytest.raises(ValueError, match="outside SimWeb"):
        read_corpus(corpus)


def test_large_parser_benchmark_compares_full_results_and_two_windows(tmp_path):
    corpus = tmp_path / "parser.jsonl"
    prepare(corpus, count=2)
    pages = read_corpus(corpus)
    assert [p.body.count(b"<a ") for p in parse_load(pages, "large")] == [
        p.body.count(b"<a ") * 16 for p in pages
    ]
    for mode in ("sync", "thread", "process"):
        report = measure_parser(mode, 1, pages, "large")
        assert report["signature_verified"] and report["config"]["documents"] == 4
        for name in ("cold", "steady"):
            assert report["metrics"][name + "_documents_per_second"] > 0
            assert report["windows"][name]["worker_ids"]
            assert report["windows"][name]["resource_samples"]
