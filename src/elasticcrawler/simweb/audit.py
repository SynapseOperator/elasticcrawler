"""Stream a reproducible truth file, then verify its serialized edges independently."""

import argparse
import hashlib
import json
import os
from array import array
from collections import Counter, deque
from dataclasses import asdict
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit

from .model import Config, Graph


def _manifest(config: Config, seed_url: str) -> dict:
    return {
        "type": "manifest",
        "schema_version": 1,
        "config": asdict(config),
        "seed_url": seed_url,
        "sites": config.sites,
        "pages": config.pages,
        "body_measure": "raw HTTP response body bytes before content encoding",
    }


def export_truth(config: Config, output: Path) -> None:
    """Publish only a complete JSONL file; relative hrefs are resolved in the edge list."""
    graph = Graph(config)
    urls = [graph.url(i) for i in range(config.pages)]
    output.parent.mkdir(parents=True, exist_ok=True)
    tmp = NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="\n", dir=output.parent, delete=False
    )
    pending = Path(tmp.name)
    try:
        with tmp:
            tmp.write(json.dumps(_manifest(config, urls[0]), separators=(",", ":")) + "\n")
            for page_id, url in enumerate(urls):
                edges = graph.links(page_id)
                body = graph.render(page_id, edges)
                row = {
                    "url": url,
                    "body_bytes": len(body),
                    "body_sha256": hashlib.sha256(body).hexdigest(),
                    "links": [urls[i] for i in edges],
                }
                tmp.write(json.dumps(row, separators=(",", ":")) + "\n")
        os.replace(pending, output)
    finally:
        pending.unlink(missing_ok=True)


def verify_truth(config: Config, source: Path) -> dict:
    """Traverse only edges read from disk. No page rendering or edge generator is used."""
    graph = Graph(config)
    ids = {graph.url(i): i for i in range(config.pages)}
    if len(ids) != config.pages:
        raise ValueError("duplicate canonical URLs in the target universe")
    seed_url = graph.url(0)
    sites: set[str] = set()
    degrees: Counter[int] = Counter()
    internal = 0
    # Compressed sparse rows: two flat buffers instead of millions of Python objects.
    offsets = array("Q", [0])
    targets = array("I")
    with source.open(encoding="utf-8") as stream:
        if json.loads(stream.readline()) != _manifest(config, seed_url):
            raise ValueError("truth manifest does not match the supplied configuration")
        for page_id, line in enumerate(stream):
            row = json.loads(line)
            url = row["url"]
            if ids.get(url) != page_id:
                raise ValueError(f"unexpected, repeated or out-of-order page at row {page_id + 2}")
            host = urlsplit(url).netloc
            sites.add(host)
            links = row["links"]
            if (
                not isinstance(links, list)
                or not config.min_links <= len(links) <= config.max_links
            ):
                raise ValueError(f"invalid outdegree at {url}")
            if len(set(links)) != len(links):
                raise ValueError(f"duplicate edge at {url}")
            if type(row["body_bytes"]) is not int or row["body_bytes"] <= 0:
                raise ValueError(f"invalid body length at {url}")
            digest = row["body_sha256"]
            if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
                raise ValueError(f"invalid body digest at {url}")
            for link in links:
                target = ids.get(link)
                if target is None:
                    raise ValueError(f"invalid link from {url} to {link}")
                targets.append(target)
            prefix = f"http://{host}/"
            internal += sum(link.startswith(prefix) for link in links)
            offsets.append(len(targets))
            degrees[len(links)] += 1
    if len(offsets) != config.pages + 1 or len(sites) != config.sites:
        raise ValueError(
            f"incomplete target universe: {len(offsets) - 1} pages, {len(sites)} sites"
        )

    visited = bytearray(config.pages)
    seed_id = ids[seed_url]
    visited[seed_id] = 1
    queue = deque([seed_id])
    while queue:
        page_id = queue.popleft()
        for index in range(offsets[page_id], offsets[page_id + 1]):
            target = targets[index]
            if not visited[target]:
                visited[target] = 1
                queue.append(target)
    reached = visited.count(1)
    if reached != config.pages:
        raise ValueError(f"only {reached}/{config.pages} pages reachable from {seed_url}")
    return {
        "seed_url": seed_url,
        "sites": len(sites),
        "pages": len(offsets) - 1,
        "unique_urls": len(ids),
        "reachable_pages": reached,
        "invalid_links": 0,
        "edges": len(targets),
        "internal_edges": internal,
        "cross_site_edges": len(targets) - internal,
        "outdegree_histogram": dict(sorted(degrees.items())),
        "adjacency_bytes": len(targets) * targets.itemsize + len(offsets) * offsets.itemsize,
    }


def _truth_command(args: argparse.Namespace) -> None:
    export_truth(Config.from_file(args.config), args.output)
    print(f"Wrote {args.output}")


def _verify_command(args: argparse.Namespace) -> None:
    print(json.dumps(verify_truth(Config.from_file(args.config), args.input), indent=2))


def register_commands(subparsers: argparse._SubParsersAction) -> None:
    truth = subparsers.add_parser("truth", help="export canonical page and edge truth as JSONL")
    truth.add_argument("--config", type=Path, default=Path("configs/formal.toml"))
    truth.add_argument("--output", required=True, type=Path)
    truth.set_defaults(func=_truth_command)
    verify = subparsers.add_parser("verify", help="validate a truth file and traverse its edges")
    verify.add_argument("--config", type=Path, default=Path("configs/formal.toml"))
    verify.add_argument("--input", required=True, type=Path)
    verify.set_defaults(func=_verify_command)
