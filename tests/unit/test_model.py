from collections import deque
from dataclasses import replace
from pathlib import Path

import pytest

from elasticcrawler.simweb.model import Config, Graph

ROOT = Path(__file__).resolve().parents[2]
SMALL = Config.from_file(ROOT / "configs/small.toml")


@pytest.mark.parametrize(
    ("sites", "pages", "low", "high", "ratio"),
    [(1, 2, 1, 1, 0), (8, 8, 3, 7, 1), (4, 27, 3, 14, 0), (6, 41, 1, 10, 1), (4, 48, 3, 8, 0.8)],
)
def test_graph_size_edges_and_reachability(sites, pages, low, high, ratio):
    graph = Graph(Config(3, sites, pages, low, high, ratio))
    assert len({graph.host(i) for i in range(pages)}) == sites
    assert len({graph.url(i) for i in range(pages)}) == pages
    queue = deque([0])
    visited = {0}
    while queue:
        source = queue.popleft()
        targets = graph.links(source)
        assert low <= len(targets) <= high
        assert len(set(targets)) == len(targets)
        assert source not in targets
        for target in targets:
            assert 0 <= target < pages
            if target not in visited:
                queue.append(target)
                visited.add(target)
    assert len(visited) == pages


def test_seeded_pages_independent_of_request_order():
    first = Graph(SMALL)
    same = Graph(replace(SMALL))
    altered = Graph(replace(SMALL, seed=SMALL.seed + 1))
    snapshot = [(first.links(i), first.render(i)) for i in range(SMALL.pages)]
    for i in reversed(range(SMALL.pages)):
        assert snapshot[i] == (same.links(i), same.render(i))
    assert altered.render(0) != snapshot[0][1]
    assert any(altered.links(i) != links for i, (links, _) in enumerate(snapshot))


def test_ratio_tracks_target_and_preserves_backbone():
    graph = Graph(Config(42, 4, 100, 10, 10, 0.8))
    for source in range(graph.config.pages):
        targets = graph.links(source)
        assert sum(graph.host(source) == graph.host(t) for t in targets) == 8


@pytest.mark.parametrize(
    "change",
    [
        {"sites": 0},
        {"sites": 49},
        {"pages": 0},
        {"min_links": 0},
        {"min_links": 9},
        {"max_links": 48},
        {"seed": -1},
        {"seed": True},
        {"pages": "48"},
        {"internal_ratio": 1.01},
        {"internal_ratio": -0.1},
        {"internal_ratio": True},
        {"internal_ratio": float("nan")},
        {"delay_ms": -1},
        {"faults": 1},
        {"timeout_ms": 0},
    ],
)
def test_reject_invalid_config(change):
    with pytest.raises(ValueError):
        replace(SMALL, **change)


def test_reject_misspelled_toml_field(tmp_path):
    path = tmp_path / "typo.toml"
    path.write_text("sitess = 4\n", encoding="utf-8")
    with pytest.raises(ValueError, match="sitess"):
        Config.from_file(path)


def test_formal_profile_representative_pages():
    formal = Config.from_file(ROOT / "configs/formal.toml")
    assert (formal.sites, formal.pages, formal.min_links, formal.max_links) == (200, 160000, 10, 30)
    graph = Graph(formal)
    assert graph.url(0) == "http://site-001.sim/p/0"
    assert graph.url(formal.pages - 1) == "http://site-200.sim/p/159999"
    assert 800 in graph.links(799)
    assert 0 in graph.links(159999)
