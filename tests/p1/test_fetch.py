import asyncio
import json
from collections import Counter, defaultdict
from contextlib import asynccontextmanager
from dataclasses import replace
from time import perf_counter

import pytest
from aiohttp import web

from elasticcrawler.fetch import Fetcher, FetchOptions

HOSTS = frozenset({"site-001.sim", "site-002.sim", "site-003.sim"})
SEED = "http://site-001.sim"


@asynccontextmanager
async def site(handler, **options):
    app = web.Application()
    app.router.add_get("/{path:.*}", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    # runner.addresses is public and contains the ephemeral OS-assigned port.
    await web.TCPSite(runner, "127.0.0.1", 0).start()
    config = FetchOptions(
        HOSTS, "127.0.0.1", runner.addresses[0][1], rate=10000, backoff=0.001, **options
    )
    try:
        yield config
    finally:
        await runner.cleanup()


def test_status_retry_and_body_classification():
    calls = Counter()

    async def handler(request):
        path = request.path
        calls[path] += 1
        if path == "/robots.txt":
            return web.Response(text="User-agent: *\nAllow: /")
        if path == "/timeout":
            await asyncio.sleep(0.15)
        if path == "/non-html":
            return web.Response(text="text")
        if path == "/chunked":
            result = web.StreamResponse(headers={"Content-Type": "text/html"})
            await result.prepare(request)
            await result.write(b"a" * 15)
            await result.write(b"b" * 15)
            return result
        if path == "/large":
            return web.Response(body=b"x" * 30, content_type="text/html")
        if path in ("/missing", "/busy", "/throttled"):
            return web.Response(status={"/missing": 404, "/busy": 503, "/throttled": 429}[path])
        if path == "/transient" and calls[path] == 1:
            return web.Response(status=503)
        return web.Response(text="hello", content_type="text/html")

    async def run():
        async with site(handler, timeout=0.07, retries=1, max_bytes=25) as opts:
            async with Fetcher(opts) as f:
                cases = [
                    ("/ok", None, 1),
                    ("/transient", None, 2),
                    ("/missing", "http_4xx", 1),
                    ("/busy", "http_5xx", 2),
                    ("/timeout", "timeout", 2),
                    ("/throttled", "http_429", 2),
                    ("/non-html", "non_html", 1),
                    ("/chunked", "too_large", 1),
                    ("/large", "too_large", 1),
                ]
                for path, error, attempts in cases:
                    result = await f.fetch(SEED + path)
                    assert (result.error, result.attempts) == (error, attempts)
                    assert calls[path] == attempts
                    assert result.fetch_seconds > 0
                    if error is None:
                        assert result.status == 200 and result.body == b"hello"
                    else:
                        assert not result.body
                assert f.metrics["http_requests"] == sum(calls.values())
                assert f.metrics["robots_requests"] == 1
                assert f.metrics["retries"] == f.metrics["retry_requests"] == 4
                assert f.metrics["successful_html_responses"] == 2
                assert f.metrics["duplicate_fetches"] == 0
            assert f.session.closed
        # Use the port just closed by our fixture to test a real connection refusal.
        async with Fetcher(replace(opts, timeout=5, retries=0)) as offline:
            result = await offline.fetch(SEED + "/ok")
            assert result.error == "connection_error" and result.attempts == 1
            assert offline.metrics["request_attempts"] == 1
            assert offline.metrics["http_requests"] == 0

    asyncio.run(run())


def test_redirect_hops_robots_cache_and_scope():
    calls = Counter()

    async def handler(request):
        host, path = request.host, request.path
        calls[host, path] += 1
        if path == "/robots.txt":
            return web.Response(
                text="User-agent: *\nDisallow: /private/\nAllow: /private/public\nDisallow: /fault/"
            )
        targets = {
            "/jump": "//site-002.sim/end",
            "/cycle": "/cycle",
            "/chain": "/jump",
            "/escape": "http://unapproved.sim/out",
            "/blocked": "//site-003.sim/private/one",
        }
        if path in targets:
            return web.Response(status=302, headers={"Location": targets[path]})
        return web.Response(text=request.raw_path, content_type="text/html")

    async def run():
        async with site(handler, max_redirects=1) as opts:
            async with Fetcher(opts) as f:
                result = await f.fetch(SEED + "/jump")
                assert (result.requested_url, result.effective_url, result.body) == (
                    SEED + "/jump",
                    "http://site-002.sim/end",
                    b"/end",
                )
                cases = {
                    "/cycle": "redirect_loop",
                    "/escape": "out_of_scope",
                    "/blocked": "robots_denied",
                    "/chain": "redirect_limit",
                    "/fault/error": "robots_denied",
                }
                for path, error in cases.items():
                    assert (await f.fetch(SEED + path)).error == error
                assert (await f.fetch(SEED + "/private/public")).error is None
                assert (await f.fetch(SEED + ":81/")).error == "out_of_scope"
                assert (await f.fetch(SEED + "/a%2Fb?x=%2F&x=b")).body == b"/a%2Fb?x=%2F&x=b"
                assert (await f.fetch(SEED + "/q?")).body == b"/q?"
                assert (await f.fetch(SEED + "/q?k=?")).body == b"/q?k=?"
                assert (await f.fetch("http://site-002.sim/end")).error is None
                assert f.metrics["duplicate_html_responses"] == 1
                assert f.metrics["duplicate_fetches"] == 0
                for host in HOSTS:
                    assert calls[host, "/robots.txt"] == 1
                assert not any(host not in HOSTS for host, path in calls)
                assert calls["site-003.sim", "/private/one"] == 0
                assert calls["site-002.sim", "/end"] == 2
                assert f.metrics["redirect_requests"] == 2
            async with Fetcher(replace(opts, fault_mode=True)) as fault:
                assert (await fault.fetch(SEED + "/fault/error")).error is None
                assert (await fault.fetch(SEED + "/private/no")).error == "robots_denied"

    asyncio.run(run())


@pytest.mark.parametrize(
    ("status", "error"), [(404, None), (403, "robots_denied"), (503, "http_5xx")]
)
def test_missing_denied_or_unavailable_robots(status, error):
    calls = Counter()

    async def handler(request):
        calls[request.path] += 1
        if request.path == "/robots.txt":
            return web.Response(status=status)
        return web.Response(text="ok", content_type="text/html")

    async def run():
        async with site(handler, retries=1) as opts, Fetcher(opts) as f:
            assert (await f.fetch(SEED + "/ok")).error == error
            assert calls["/robots.txt"] == (2 if status == 503 else 1)
            assert calls["/ok"] == (1 if error is None else 0)

    asyncio.run(run())


def test_actual_concurrency_and_host_pacing():
    active = Counter()
    measurements = {"global_peak": 0, "per_host_peak": {}}
    arrivals = defaultdict(list)

    async def handler(request):
        host = request.host
        arrivals[host].append(perf_counter())
        active[host] += 1
        measurements["global_peak"] = max(measurements["global_peak"], sum(active.values()))
        peaks = measurements["per_host_peak"]
        peaks[host] = max(peaks.get(host, 0), active[host])
        try:
            if request.path == "/robots.txt":
                return web.Response(text="User-agent: *\nAllow: /")
            await asyncio.sleep(0.16)
            return web.Response(text="ok", content_type="text/html")
        finally:
            active[host] -= 1

    async def run():
        async with site(handler, concurrency=3, per_host=2) as opts:
            async with Fetcher(replace(opts, rate=12)) as f:
                urls = [f"http://{host}/p/{i}" for i in range(5) for host in sorted(HOSTS)[:2]]
                results = await asyncio.gather(*(f.fetch(url) for url in urls))
                assert all(r.status == 200 and r.body == b"ok" for r in results)
                assert measurements["global_peak"] == f.metrics["peak_http"] == 3
                assert max(measurements["per_host_peak"].values()) == 2
                assert max(f.metrics["peak_http_per_host"].values()) == 2
                assert f.metrics["http_requests"] == 12
                assert f.metrics["robots_requests"] == 2
                # Measure at the HTTP server; allow scheduling jitter around 83 ms starts.
                gaps = {
                    host: min(b - a for a, b in zip(times, times[1:]))
                    for host, times in arrivals.items()
                }
                assert min(gaps.values()) >= 0.060
                measurements.update(
                    minimum_arrival_gap_seconds=gaps,
                    configured_host_rps=12,
                    delay_seconds=0.16,
                    client_metrics=f.metrics,
                )
                print("CONCURRENCY_EVIDENCE " + json.dumps(measurements))

    asyncio.run(run())


def test_robots_redirect_is_scoped():
    async def handler(request):
        assert request.host == "site-001.sim"
        assert request.path == "/robots.txt"
        return web.Response(status=302, headers={"Location": "//not-in-scope.sim/robots.txt"})

    async def run():
        async with site(handler) as opts, Fetcher(opts) as f:
            assert (await f.fetch(SEED + "/ok")).error == "out_of_scope"
            assert f.metrics["http_requests"] == f.metrics["robots_requests"] == 1

    asyncio.run(run())


def test_reject_unpinned_address_or_numeric_virtual_host():
    with pytest.raises(ValueError, match="private"):
        FetchOptions(HOSTS, "8.8.8.8")
    with pytest.raises(ValueError, match="DNS names"):
        FetchOptions(frozenset({"127.0.0.1"}), "127.0.0.1")


@pytest.mark.parametrize("budget", [0, 1])
def test_wire_disconnect_only_replays_within_task_budget(budget):
    calls = Counter()

    async def handler(request):
        calls[request.path] += 1
        if request.path == "/robots.txt":
            return web.Response(text="User-agent: *\nAllow: /")
        if calls[request.path] == 1:
            request.transport.close()
        return web.Response(text="ok", content_type="text/html")

    async def run():
        async with site(handler, retries=budget) as opts, Fetcher(opts) as f:
            result = await f.fetch(SEED + "/drop")
            assert result.error == (None if budget else "connection_error")
            assert result.attempts == calls["/drop"] == 1 + budget
            assert f.metrics["retry_requests"] == f.metrics["retries"] == budget
            assert f.metrics["duplicate_fetches"] == 0

    asyncio.run(run())
