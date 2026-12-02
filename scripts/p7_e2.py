"""Controlled P7 HTTP and parser benchmarks against a private loopback SimWeb process."""

import argparse
import asyncio
import base64
import hashlib
import json
import math
import multiprocessing
import random
import statistics
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from dataclasses import replace
from http.client import HTTPConnection, HTTPException
from pathlib import Path
from urllib.parse import urlsplit

import psutil
from protego import Protego

from elasticcrawler.bench import collect, signature
from elasticcrawler.fetch import AGENT, Fetcher, FetchOptions
from elasticcrawler.parser import ParseInput, parse_page
from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import create_server
from elasticcrawler.urls import in_scope, normalize_url

PROFILE = Path(__file__).resolve().parents[1] / "configs/medium.toml"
SPAWN = multiprocessing.get_context("spawn")
ORDER_SEED = 73421
DELAY_MS = 25


def _serve(config, ready):
    with create_server(config, ("127.0.0.1", 0)) as server:
        server.observed_run = "local-e2-measurement"
        ready.send(server.server_port)
        ready.close()
        server.serve_forever()


@contextmanager
def simweb(config):
    receive, send = SPAWN.Pipe(duplex=False)
    child = SPAWN.Process(target=_serve, args=(config, send))
    child.start()
    send.close()
    try:
        if not receive.poll(30):
            raise RuntimeError("loopback SimWeb did not start")
        yield receive.recv(), child.pid
    finally:
        receive.close()
        child.terminate()
        child.join(10)
        child.close()


def prepare(path: Path, count: int = 512) -> None:
    config = Config.from_file(PROFILE)
    with simweb(config) as (port, _):
        pages, protocols = collect(port, config.sites, count)
    if protocols != ["HTTP/1.0"] or len(pages) != count:
        raise ValueError(f"unexpected corpus size or protocols: {len(pages)}, {protocols}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as out:
        for page in pages:
            row = dict(
                url=page.requested_url,
                content_type=page.content_type,
                sha256=hashlib.sha256(page.body).hexdigest(),
                body_b64=base64.b64encode(page.body).decode(),
            )
            out.write(json.dumps(row, separators=(",", ":")) + "\n")


def read_corpus(path: Path) -> list[ParseInput]:
    pages = []
    allowed = {f"site-{n:03}.sim" for n in range(1, Config.from_file(PROFILE).sites + 1)}
    for line in path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        url = normalize_url(row["url"])
        parts = urlsplit(url)
        if (
            parts.scheme != "http"
            or parts.port
            or not in_scope(url, allowed)
            or not parts.path.startswith("/p/")
        ):
            raise ValueError("corpus is outside SimWeb page scope")
        body = base64.b64decode(row["body_b64"], validate=True)
        if hashlib.sha256(body).hexdigest() != row["sha256"]:
            raise ValueError("corrupt HTTP corpus")
        pages.append(ParseInput(url, url, 200, row["content_type"], body))
    if not pages or len(pages) != len({p.requested_url for p in pages}):
        raise ValueError("empty corpus or duplicate source URL")
    return pages


class Resources:
    """Bounded process-tree sampling; positive-only cumulative CPU deltas survive child exit."""

    def __init__(self, server_pid=None):
        self.root = psutil.Process()
        self.server = psutil.Process(server_pid) if server_pid else None
        self.previous = {}
        self.cpu = Counter()
        self.samples = []
        self.stop = threading.Event()

    def sample(self, initial=False):
        sample = {"seconds": time.perf_counter() - self.start}
        children = self.root.children(recursive=True)
        groups = {"client": [self.root, *(p for p in children if p != self.server)]}
        if self.server:
            groups["server"] = [self.server]
        for role, processes in groups.items():
            rss = threads = 0
            for proc in processes:
                try:
                    with proc.oneshot():
                        usage = proc.cpu_times()
                        current = usage.user + usage.system
                        rss += proc.memory_info().rss
                        threads += proc.num_threads()
                except psutil.NoSuchProcess:
                    continue
                self.cpu[role] += max(
                    0, current - self.previous.get(proc.pid, current if initial else 0)
                )
                self.previous[proc.pid] = current
            sample[role + "_rss_bytes"] = rss
            sample[role + "_threads"] = threads
            sample[role + "_cpu_seconds"] = self.cpu[role]
        self.samples.append(sample)

    def __enter__(self):
        self.start = time.perf_counter()
        self.sample(initial=True)

        def observe():
            while not self.stop.wait(0.05):
                self.sample()

        self.thread = threading.Thread(target=observe, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()
        self.sample()

    def summary(self):
        return {
            role + "_" + suffix: max(row[key] for row in self.samples)
            for role in self.cpu
            for suffix, key in [
                ("peak_rss_bytes", role + "_rss_bytes"),
                ("peak_threads", role + "_threads"),
                ("cpu_seconds", role + "_cpu_seconds"),
            ]
        }


def io_order(count):
    indexes = list(range(count)) * 4
    random.Random(ORDER_SEED).shuffle(indexes)
    return indexes


class ThreadFetcher:
    """Blocking, loopback-pinned HTTP baseline for the fixed, redirect-free benchmark corpus."""

    def __init__(self, options):
        self.o = options
        self.slots = {h: threading.Semaphore(options.per_host) for h in options.allowed_hosts}
        self.pacing = {h: threading.Lock() for h in self.slots}
        self.next = dict.fromkeys(self.slots, 0.0)
        self.rules = {}
        self.lock = threading.Lock()
        self.active = self.peak = 0

    def warm(self):
        for host in sorted(self.slots):
            with closing(
                HTTPConnection("127.0.0.1", self.o.endpoint_port, timeout=self.o.timeout)
            ) as conn:
                conn.request("GET", "/robots.txt", headers={"Host": host, "User-Agent": AGENT})
                response = conn.getresponse()
                if response.status != 200:
                    raise ValueError(f"robots returned {response.status}")
                self.rules[host] = Protego.parse(response.read().decode("utf-8-sig"))

    def get(self, url):
        url = normalize_url(url)
        target = urlsplit(url)
        host = target.hostname
        if not in_scope(url, self.slots) or target.scheme != "http" or target.port:
            return b"", "out_of_scope"
        if not self.rules[host].can_fetch(url, AGENT):
            return b"", "robots_denied"
        with (
            self.slots[host],
            closing(
                HTTPConnection("127.0.0.1", self.o.endpoint_port, timeout=self.o.timeout)
            ) as conn,
        ):
            active = False
            try:
                conn.connect()
                with self.pacing[host]:
                    wait = self.next[host] - time.perf_counter()
                    if wait > 0:
                        time.sleep(wait)
                    self.next[host] = time.perf_counter() + 1 / self.o.rate
                with self.lock:
                    self.active += 1
                    self.peak = max(self.peak, self.active)
                    active = True
                deadline = time.perf_counter() + self.o.timeout
                wire_socket = conn.sock
                conn.request(
                    "GET",
                    target.path + ("?" + target.query if target.query else ""),
                    headers={"Host": host, "User-Agent": AGENT, "Accept-Encoding": "identity"},
                )
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    return b"", "timeout"
                wire_socket.settimeout(remaining)
                response = conn.getresponse()
                if response.status != 200:
                    return b"", f"http_{response.status // 100}xx"
                if response.headers.get_content_type() != "text/html":
                    return b"", "non_html"
                if response.length is not None and response.length > self.o.max_bytes:
                    return b"", "too_large"
                body = bytearray()
                while not response.isclosed():
                    remaining = deadline - time.perf_counter()
                    if remaining <= 0:
                        return b"", "timeout"
                    wire_socket.settimeout(remaining)
                    chunk = response.read1(min(65536, self.o.max_bytes + 1 - len(body)))
                    body.extend(chunk)
                    if len(body) > self.o.max_bytes:
                        return b"", "too_large"
                    if not chunk:
                        break
                if time.perf_counter() > deadline:
                    return b"", "timeout"
                return bytes(body), None
            except TimeoutError:
                return b"", "timeout"
            except (OSError, HTTPException):
                return b"", "connection_error"
            finally:
                if active:
                    with self.lock:
                        self.active -= 1


def validate_reply(index, body, error, elapsed, refs):
    if error is None and (len(body), hashlib.sha256(body).digest()) != refs[index]:
        raise ValueError(f"HTTP entity differs from collected reference at corpus index {index}")
    return {"index": index, "seconds": elapsed, "error": error}


async def asyncio_requests(options, pages, indexes, refs, server_pid):
    async with Fetcher(options) as client:
        hosts = sorted(options.allowed_hosts)
        for host in hosts:
            if await client._robots_error("http://" + host + "/p/0", False, None):
                raise ValueError("failed robots warm-up")
        client.metrics["peak_http"] = 0
        queue = iter(enumerate(indexes))
        output = [None] * len(indexes)

        async def worker():
            for position, index in queue:
                started = time.perf_counter()
                response = await client.fetch(pages[index].requested_url)
                output[position] = validate_reply(
                    index, response.body, response.error, time.perf_counter() - started, refs
                )

        with Resources(server_pid) as resources:
            start = time.perf_counter()
            await asyncio.gather(*(worker() for _ in range(options.concurrency)))
            elapsed = time.perf_counter() - start
        return output, elapsed, client.metrics["peak_http"], resources


def thread_requests(options, pages, indexes, refs, server_pid):
    client = ThreadFetcher(options)
    client.warm()

    def worker(index):
        started = time.perf_counter()
        body, error = client.get(pages[index].requested_url)
        return validate_reply(index, body, error, time.perf_counter() - started, refs)

    with Resources(server_pid) as resources:
        start = time.perf_counter()
        with ThreadPoolExecutor(options.concurrency) as executor:
            output = list(executor.map(worker, indexes))
        elapsed = time.perf_counter() - start
    return output, elapsed, client.peak, resources


def measure_io(mode, concurrency, pages):
    config = replace(Config.from_file(PROFILE), delay_ms=DELAY_MS)
    refs = [(len(p.body), hashlib.sha256(p.body).digest()) for p in pages]
    indexes = io_order(len(pages))
    with simweb(config) as (port, pid):
        options = FetchOptions(
            frozenset(urlsplit(p.requested_url).hostname for p in pages),
            "127.0.0.1",
            port,
            concurrency=concurrency,
            per_host=min(concurrency, 64),
            rate=1000,
            timeout=3,
            retries=0,
            max_bytes=2_097_152,
            max_redirects=0,
        )
        if mode == "async":
            rows, elapsed, peak, resources = asyncio.run(
                asyncio_requests(options, pages, indexes, refs, pid)
            )
        else:
            rows, elapsed, peak, resources = thread_requests(options, pages, indexes, refs, pid)
        with closing(HTTPConnection("127.0.0.1", port, timeout=10)) as connection:
            connection.request("GET", "/__observations")
            response = connection.getresponse()
            if response.status != 200:
                raise RuntimeError("SimWeb request counters unavailable")
            received = json.loads(response.read())
    success = sorted(row["seconds"] for row in rows if row["error"] is None)
    errors = Counter(row["error"] for row in rows if row["error"] is not None)
    metrics = dict(
        seconds=elapsed,
        requests=len(rows),
        successes=len(success),
        failures=sum(errors.values()),
        timeouts=errors["timeout"],
        success_fraction=len(success) / len(rows),
        throughput_per_second=len(success) / elapsed,
        peak_http=peak,
        server_page_requests=received["page_requests"],
        warm_robots_requests=received["robots_requests"],
        **resources.summary(),
    )
    if success:
        metrics["mean_seconds"] = statistics.mean(success)
        for q in (50, 95, 99):
            metrics[f"p{q}_seconds"] = success[math.ceil(len(success) * q / 100) - 1]
    return {
        "metrics": metrics,
        "errors": errors,
        "simweb_observations": received,
        "requests": rows,
        "resource_samples": resources.samples,
        "content_verified": True,
        "config": {
            "delay_ms": DELAY_MS,
            "per_host": options.per_host,
            "rate": options.rate,
            "concurrency": concurrency,
            "timeout": options.timeout,
            "retries": 0,
            "max_bytes": options.max_bytes,
            "shuffle_seed": ORDER_SEED,
        },
    }


def parse_load(pages, load):
    batch = []
    for page in pages[:128]:
        if load == "large":
            before, sep, rest = page.body.partition(b"<ul>")
            anchors, close, after = rest.partition(b"</ul>")
            if not sep or not close:
                raise ValueError("expected a list of anchors in the recorded SimWeb HTML")
            page = replace(page, body=before + sep + anchors * 16 + close + after)
        batch.append(page)
    return batch


def parser_window(mode, workers, batch, warm):
    with ExitStack() as stack:
        if not warm:
            resources = stack.enter_context(Resources())
            start = time.perf_counter()
        if mode == "thread":
            executor = stack.enter_context(ThreadPoolExecutor(workers))
        elif mode == "process":
            executor = stack.enter_context(ProcessPoolExecutor(workers, mp_context=SPAWN))
        else:
            executor = None
        run = executor.map if executor else map
        if warm:
            # Warm every pool on the same full batch before measuring the steady-state pass.
            list(run(parse_page, batch))
            resources = stack.enter_context(Resources())
            start = time.perf_counter()
        parsed = list(run(parse_page, batch))
        batch_done = time.perf_counter()
        if not warm and executor:
            executor.shutdown(wait=True)
        included_shutdown = time.perf_counter()
    return parsed, (batch_done if warm else included_shutdown) - start, resources


def measure_parser(mode, workers, pages, load):
    unique = parse_load(pages, load)
    reference = [signature(parse_page(p)) for p in unique]
    if any(r[-2] != "ok" for r in reference):
        raise ValueError("reference parser failure")
    batch = unique * 2
    result = {
        "metrics": {},
        "windows": {},
        "signature_verified": True,
        "config": {
            "mode": mode,
            "workers": workers,
            "load": load,
            "documents": len(batch),
            "bytes": sum(len(p.body) for p in batch),
        },
    }
    for name, warm in (("cold", False), ("steady", True)):
        parsed, elapsed, resources = parser_window(mode, workers, batch, warm)
        if [signature(p) for p in parsed] != reference * 2:
            raise ValueError("parser results differ from the complete synchronous reference")
        worker_ids = sorted({f"{p.worker_pid}/{p.worker_tid}" for p in parsed})
        result["windows"][name] = {"resource_samples": resources.samples, "worker_ids": worker_ids}
        result["metrics"].update(
            {
                f"{name}_seconds": elapsed,
                f"{name}_documents_per_second": len(parsed) / elapsed,
                f"{name}_parse_cpu_seconds": sum(p.cpu_seconds for p in parsed),
                **{f"{name}_{k}": v for k, v in resources.summary().items()},
            }
        )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="command", required=True)
    setup = subs.add_parser("prepare", help="collect an immutable body corpus using seed discovery")
    setup.add_argument("--corpus", type=Path, required=True)
    one = subs.add_parser("one", help="execute one fresh trial")
    one.add_argument("--corpus", type=Path, required=True)
    one.add_argument("--output", type=Path, required=True)
    one.add_argument("--condition", required=True)
    args = parser.parse_args()
    if args.command == "prepare":
        prepare(args.corpus)
        return
    args.output.mkdir(parents=True, exist_ok=True)
    if any((args.output / f).exists() for f in ("metrics.json", "raw.json")):
        parser.error("trial already has E2 evidence")
    pages = read_corpus(args.corpus)
    if len(pages) != 512:
        parser.error("formal corpus must have 512 unique captured pages")
    parts = args.condition.split("-")
    if (
        len(parts) == 3
        and parts[0] == "io"
        and parts[1] in ("thread", "async")
        and int(parts[2]) in (10, 50, 200, 500)
    ):
        report = measure_io(parts[1], int(parts[2]), pages)
    elif (
        len(parts) == 4
        and parts[0] == "parse"
        and parts[1] in ("small", "large")
        and parts[2] in ("sync", "thread", "process")
        and int(parts[3]) in ((1,) if parts[2] == "sync" else (1, 2, 4, 8))
    ):
        report = measure_parser(parts[2], int(parts[3]), pages, parts[1])
    else:
        parser.error("unknown E2 condition")
    with (args.output / "raw.json").open("x", encoding="utf-8") as out:
        json.dump(report, out, separators=(",", ":"), allow_nan=False)
    summary = dict(
        metrics=report["metrics"],
        valid=True,
        evidence=["raw.json"],
        condition_id=args.condition,
        corpus_sha256=hashlib.sha256(args.corpus.read_bytes()).hexdigest(),
        python=sys.version,
    )
    with (args.output / "metrics.json").open("x", encoding="utf-8") as out:
        json.dump(summary, out, indent=2, allow_nan=False)
    print(json.dumps(report["metrics"], sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
