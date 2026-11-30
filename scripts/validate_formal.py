"""Reproduce a SimWeb truth export twice and reconcile one HTTP page from each site."""

import argparse
import hashlib
import json
import random
import sys
import time
from dataclasses import asdict
from html.parser import HTMLParser
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.parse import urljoin, urlsplit

from elasticcrawler.simweb.audit import export_truth, verify_truth
from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import create_server


class Anchors(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "a":
            href = dict(attrs).get("href")
            if href is not None:
                self.hrefs.append(href)


def sample_http(config: Config, truth: Path) -> list[dict]:
    # Seeded reservoir sampling makes every page within its own site equally likely.
    rng = random.Random(config.seed)
    seen: dict[str, int] = {}
    samples: dict[str, dict] = {}
    with truth.open(encoding="utf-8") as stream:
        next(stream)
        for line in stream:
            row = json.loads(line)
            host = urlsplit(row["url"]).netloc
            seen[host] = seen.get(host, 0) + 1
            if rng.randrange(seen[host]) == 0:
                samples[host] = row
    if len(samples) != config.sites:
        raise ValueError(f"expected {config.sites} sample sites, found {len(samples)}")
    results = []
    with create_server(config, ("127.0.0.1", 0)) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            for host, row in samples.items():
                url = row["url"]
                connection = HTTPConnection("127.0.0.1", server.server_port, timeout=30)
                try:
                    connection.request("GET", urlsplit(url).path, headers={"Host": host})
                    response = connection.getresponse()
                    body = response.read()
                    content_type = response.getheader("Content-Type", "").split(";")[0]
                    if response.status != 200 or content_type != "text/html":
                        raise ValueError(
                            f"unexpected HTTP {response.status} / {content_type} at {url}"
                        )
                finally:
                    connection.close()
                digest = hashlib.sha256(body).hexdigest()
                if len(body) != row["body_bytes"] or digest != row["body_sha256"]:
                    raise ValueError(f"HTTP response body differs from truth at {url}")
                anchors = Anchors()
                anchors.feed(body.decode("utf-8"))
                anchors.close()
                if [urljoin(url, href) for href in anchors.hrefs] != row["links"]:
                    raise ValueError(f"HTTP anchors differ from truth at {url}")
                results.append({"url": url, "body_bytes": len(body), "sha256": digest})
        finally:
            server.shutdown()
            worker.join()
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path("configs/formal.toml"))
    parser.add_argument("--output-dir", type=Path, default=Path("artifacts/formal"))
    args = parser.parse_args()
    config = Config.from_file(args.config)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    truth = args.output_dir / "truth.jsonl"
    report_path = args.output_dir / "report.json"
    # A failed rerun must never pair the previous success with newly exported truth.
    if report_path.exists():
        report_path.replace(args.output_dir / "previous-report.json")
    start = time.perf_counter()
    export_truth(config, truth)
    first_seconds = time.perf_counter() - start
    print(f"First export finished in {first_seconds:.3f} s", file=sys.stderr, flush=True)
    with truth.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    with TemporaryDirectory(dir=args.output_dir) as temp:
        repeat = Path(temp) / "truth.jsonl"
        start = time.perf_counter()
        export_truth(config, repeat)
        repeat_seconds = time.perf_counter() - start
        with repeat.open("rb") as stream:
            repeat_digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if digest != repeat_digest:
        raise ValueError("the two independent truth exports have different SHA-256 digests")
    print(f"Repeat export matched in {repeat_seconds:.3f} s", file=sys.stderr, flush=True)
    start = time.perf_counter()
    verified = verify_truth(config, truth)
    verify_seconds = time.perf_counter() - start
    samples = sample_http(config, truth)
    report = {
        "config": asdict(config),
        "truth_sha256": digest,
        "repeat_sha256": repeat_digest,
        "truth_file_bytes": truth.stat().st_size,
        "first_export_seconds": round(first_seconds, 3),
        "repeat_export_seconds": round(repeat_seconds, 3),
        "verify_seconds": round(verify_seconds, 3),
        "graph": verified,
        "http_samples_matched": len(samples),
        "http_samples": samples,
    }
    report_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in report.items() if k != "http_samples"}, indent=2))
    print(f"Full evidence: {report_path}")


if __name__ == "__main__":
    main()
