"""Compare parser modes on the same batch of HTML collected once from local SimWeb."""

import argparse
import json
import multiprocessing
import time
from collections import deque
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from http.client import HTTPConnection
from pathlib import Path
from urllib.parse import urlsplit

import psutil

from .parser import ParsedPage, ParseInput, parse_page
from .urls import in_scope


def collect(port: int, sites: int, limit: int) -> tuple[list[ParseInput], list[str]]:
    allowed = {f"site-{n:03}.sim" for n in range(1, sites + 1)}
    pending = deque(["http://site-001.sim/p/0"])
    seen = set(pending)
    documents = []
    protocols = set()
    while pending and len(documents) < limit:
        url = pending.popleft()
        target = urlsplit(url)
        conn = HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            resource = target.path + ("?" + target.query if "?" in url else "")
            conn.request("GET", resource, headers={"Host": target.netloc})
            response = conn.getresponse()
            if response.status != 200:
                raise ValueError(f"sample returned HTTP {response.status} at {url}")
            protocols.add(f"HTTP/{response.version // 10}.{response.version % 10}")
            page = ParseInput(
                url, url, response.status, response.getheader("Content-Type", ""), response.read()
            )
        finally:
            conn.close()
        documents.append(page)
        for link in parse_page(page).links:
            if in_scope(link, allowed) and link not in seen:
                seen.add(link)
                pending.append(link)
    return documents, sorted(protocols)


def signature(page: ParsedPage) -> tuple:
    return (
        page.requested_url,
        page.effective_url,
        page.body_bytes,
        page.body_sha256,
        page.raw_hrefs,
        page.links,
        page.invalid_links,
        page.parse_status,
        page.error,
    )


def compare(pages: list[ParseInput], repeats: int, workers: int) -> list[dict]:
    batch = pages * repeats
    reports = []
    reference = []
    for mode in ("sync", "thread", "process"):
        start = time.perf_counter()
        if mode == "sync":
            parsed = list(map(parse_page, batch))
        elif mode == "thread":
            with ThreadPoolExecutor(max_workers=workers) as executor:
                parsed = list(executor.map(parse_page, batch))
        else:
            with ProcessPoolExecutor(
                max_workers=workers, mp_context=multiprocessing.get_context("spawn")
            ) as executor:
                parsed = list(executor.map(parse_page, batch))
        elapsed = time.perf_counter() - start
        records = [signature(p) for p in parsed]
        if any(p.parse_status != "ok" for p in parsed):
            raise ValueError(f"parse failure in {mode} benchmark")
        if mode == "sync":
            reference = records
        elif records != reference:
            raise ValueError(f"{mode} output differs from synchronous reference")
        # Half-open intervals measured inside the parser on the shared monotonic clock.
        events = [(p.started_ns, 1) for p in parsed] + [(p.finished_ns, -1) for p in parsed]
        active = peak = 0
        for _, change in sorted(events):
            active += change
            peak = max(peak, active)
        reports.append(
            {
                "mode": mode,
                "documents": len(batch),
                "seconds": elapsed,
                "documents_per_second": len(batch) / elapsed,
                "worker_ids": sorted({f"{p.worker_pid}/{p.worker_tid}" for p in parsed}),
                "peak_overlapping_parse_calls": peak,
                "sum_parse_thread_cpu_seconds": sum(p.cpu_seconds for p in parsed),
                "parent_rss_after_bytes": psutil.Process().memory_info().rss,
                "matches_sync": True,
            }
        )
    return reports


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True, help="loopback SimWeb port")
    parser.add_argument("--sites", type=int, default=4)
    parser.add_argument("--sample-size", type=int, default=48)
    parser.add_argument("--repeats", type=int, default=16)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--output", type=Path, default=Path("artifacts/p1/bench.json"))
    args = parser.parse_args()
    if min(args.sites, args.sample_size, args.repeats, args.workers) < 1:
        parser.error("sites, sample size, repeats and workers must be positive")
    pages, protocols = collect(args.port, args.sites, args.sample_size)
    report = {
        "unique_input_pages": len(pages),
        "input_entity_bytes": sum(len(page.body) for page in pages),
        "http_protocols": protocols,
        "workers": args.workers,
        "repeats": args.repeats,
        "timing": "Includes pool startup, submission, result transfer and shutdown. HTTP collection and comparison are outside the timed interval.",
        "resources": "Parent-only RSS snapshot after each mode. Worker thread CPU covers parse calls and has coarse resolution on Windows.",
        "modes": compare(pages, args.repeats, args.workers),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(report, indent=2)
    args.output.write_text(text + "\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
