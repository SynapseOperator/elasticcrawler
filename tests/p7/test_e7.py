"""Redis-backed experiments measure both false membership and downstream coverage."""

import asyncio
import gzip
import json
import os
import sys
import threading
import uuid
from pathlib import Path

import pytest
from redis import Redis

from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import create_server

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import p7_e7 as e7  # noqa: E402


def test_disjoint_micro_inputs_and_capabilities():
    key = "ec:p7:test:" + uuid.uuid4().hex
    with Redis.from_url(os.getenv("EC_REDIS_URL", "redis://redis:6379/0"), protocol=2) as db:
        capability = e7.capabilities(db, key)
        assert capability["exists"] == capability["add"] == 1
        assert "full" in capability["nonscaling_capacity_error"].lower()
        assert capability["allocated_bytes"] > 0
        positive = set(e7.url_sample(101, "p", 1000))
        assert len(positive) == 1000
        assert positive.isdisjoint(e7.url_sample(101, "n", 1000))
        assert positive.isdisjoint(e7.url_sample(202, "p", 1000))
        exact = e7.micro(db, key + ":exact", "exact", 1, 1500, 10000)
        bloom = e7.micro(db, key + ":bloom", "p01", 1, 1500, 10000)
        assert exact["false_negative_queries"] == bloom["false_negative_queries"] == 0
        assert exact["false_positive_queries"] == 0 < bloom["false_positive_queries"]
        assert bloom["measured_fpr"] == bloom["false_positive_queries"] / 10000
        assert bloom["bloom_reported_items"] == bloom["accepted_adds"] <= 1500
        assert (
            bloom["bloom_allocated_bytes"] <= bloom["key_memory_bytes"] < exact["key_memory_bytes"]
        )
        with pytest.raises(ValueError, match="nonempty"):
            e7.micro(db, key + ":exact", "exact", 1, 1500, 10000)


@pytest.mark.parametrize("mode", ["exact", "stress"])
def test_http_admission_and_direct_vs_downstream_loss(mode, monkeypatch, tmp_path):
    # With one ring edge per page, one false refusal cuts off the entire tail.
    cfg = Config(seed=31, sites=4, pages=240, min_links=1, max_links=1, internal_ratio=0.8)
    monkeypatch.setitem(e7.RATES, "stress", 0.3)
    run_id = "test-" + uuid.uuid4().hex
    monkeypatch.setenv("EC_OBSERVE_RUN", run_id)
    with (
        Redis.from_url(os.getenv("EC_REDIS_URL", "redis://redis:6379/0"), protocol=2) as db,
        create_server(cfg, ("127.0.0.1", 0)) as site,
    ):
        thread = threading.Thread(target=site.serve_forever, daemon=True)
        thread.start()
        try:
            metrics = asyncio.run(
                e7.discover(db, run_id, mode, cfg, run_id, site.server_port, tmp_path)
            )
        finally:
            site.shutdown()
            thread.join(5)
        assert site.observations()["page_requests"] == metrics["accepted_urls"]
        assert site.observations()["duplicate_page_requests"] == 0
    score = e7.score_crawl(tmp_path, cfg)
    with gzip.open(tmp_path / "candidate-decisions.jsonl.gz", "rt", encoding="utf-8") as records:
        decisions = [json.loads(line) for line in records]
    assert sum(r["accepted"] for r in decisions) == score["successful_pages"]
    assert score["valid_observed_subgraph"]
    if mode == "exact":
        assert score["exact_graph_match"] and score["coverage"] == 1
    else:
        assert not score["exact_graph_match"]
        assert metrics["direct_false_positive_urls"] == 1
        assert score["indirect_missing_urls"] > 0
        assert score["missing_pages"] == 1 + score["indirect_missing_urls"]
        assert decisions[-1]["first_discovery"] and not decisions[-1]["accepted"]
