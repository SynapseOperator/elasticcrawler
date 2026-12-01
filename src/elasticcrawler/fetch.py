"""Bounded HTTP access to one explicitly selected SimWeb endpoint."""

import asyncio
import math
import socket
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from ipaddress import ip_address, ip_network
from time import perf_counter
from typing import Self
from urllib.parse import urlsplit

import aiohttp
from aiohttp.abc import AbstractResolver
from protego import Protego
from yarl import URL

from .urls import in_scope, normalize_host, normalize_url

AGENT = "ElasticCrawler"
REDIRECTS = {301, 302, 303, 307, 308}
TEMPORARY = {"timeout", "connection_error", "http_5xx", "http_429"}
PRIVATE_NETWORKS = tuple(
    map(ip_network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7"))
)


@dataclass(frozen=True)
class FetchOptions:
    allowed_hosts: frozenset[str]
    endpoint_ip: str
    endpoint_port: int = 80
    concurrency: int = 16
    per_host: int = 4
    rate: float = 50
    timeout: float = 5
    retries: int = 2
    backoff: float = 0.05
    max_bytes: int = 2_097_152
    max_redirects: int = 5
    fault_mode: bool = False
    max_url_length: int = 4096
    same_host_redirects_only: bool = False
    observe_requests: bool = False

    def __post_init__(self) -> None:
        address = ip_address(self.endpoint_ip)
        if not (address.is_loopback or any(address in net for net in PRIVATE_NETWORKS)):
            raise ValueError("SimWeb requires a loopback or private endpoint IP")
        hosts = frozenset(normalize_host(host) for host in self.allowed_hosts)
        # Numeric URL hosts can bypass aiohttp's custom DNS resolver.
        if not hosts or any(":" in h or all(c in "0123456789." for c in h) for h in hosts):
            raise ValueError("allowlisted virtual hosts must be DNS names")
        object.__setattr__(self, "allowed_hosts", hosts)
        if not (1 <= self.endpoint_port <= 65535 and self.concurrency > 0 and self.per_host > 0):
            raise ValueError("invalid endpoint port or concurrency")
        if not all(math.isfinite(n) and n > 0 for n in (self.rate, self.timeout)):
            raise ValueError("rate and timeout must be positive and finite")
        if (
            self.max_bytes < 1
            or self.max_url_length < 1
            or min(self.retries, self.max_redirects) < 0
        ):
            raise ValueError("invalid body, URL, retry or redirect limit")
        if not math.isfinite(self.backoff) or self.backoff < 0:
            raise ValueError("backoff must be nonnegative and finite")


class _SimWebResolver(AbstractResolver):
    """Keep the logical HTTP authority and TLS hostname, pin all sockets to SimWeb."""

    def __init__(self, options: FetchOptions):
        self.options = options

    async def resolve(self, host, port=0, family=socket.AF_INET):
        if host not in self.options.allowed_hosts:
            raise OSError("host outside SimWeb scope")
        addr = self.options.endpoint_ip
        return [
            dict(
                hostname=host,
                host=addr,
                port=self.options.endpoint_port,
                family=socket.AF_INET6 if ":" in addr else socket.AF_INET,
                proto=socket.IPPROTO_TCP,
                flags=socket.AI_NUMERICHOST,
            )
        ]

    async def close(self) -> None:
        pass


@dataclass
class FetchResult:
    requested_url: str
    effective_url: str
    status: int | None = None
    content_type: str = ""
    body: bytes = b""
    attempts: int = 0
    fetch_seconds: float = 0
    error: str | None = None


@dataclass
class _Reply:
    url: str
    status: int | None = None
    content_type: str = ""
    body: bytes = b""
    location: str | None = None
    error: str | None = None


class Fetcher:
    def __init__(
        self, options: FetchOptions, page_get_observer: Callable[[str], None] | None = None
    ):
        self.options = options
        self.page_get_observer = page_get_observer
        self._global = asyncio.Semaphore(options.concurrency)
        self._slots = {h: asyncio.Semaphore(options.per_host) for h in options.allowed_hosts}
        self._start = {h: asyncio.Lock() for h in options.allowed_hosts}
        self._next_start = dict.fromkeys(options.allowed_hosts, 0.0)
        self._rules: dict[str, Protego] = {}
        self._rules_locks: dict[str, asyncio.Lock] = {}
        self._seen_page_gets: set[str] = set()
        self._html_responses: set[str] = set()
        self._active = 0
        self._active_hosts: Counter[str] = Counter()
        self.metrics = dict(
            http_requests=0,
            robots_requests=0,
            page_requests=0,
            redirect_requests=0,
            retry_requests=0,
            retries=0,
            failed_requests=0,
            duplicate_fetches=0,
            duplicate_html_responses=0,
            successful_html_responses=0,
            request_attempts=0,
            peak_http=0,
            peak_http_per_host={},
            http_seconds=0.0,
            response_statuses={},
        )
        self.session: aiohttp.ClientSession

    async def __aenter__(self) -> Self:
        connector = aiohttp.TCPConnector(
            resolver=_SimWebResolver(self.options),
            limit=self.options.concurrency,
            limit_per_host=self.options.per_host,
        )
        trace = aiohttp.TraceConfig()
        trace.on_request_headers_sent.append(self._headers_sent)
        self.session = aiohttp.ClientSession(
            connector=connector,
            trace_configs=[trace],
            cookie_jar=aiohttp.DummyCookieJar(),
            timeout=aiohttp.ClientTimeout(connect=self.options.timeout, ceil_threshold=math.inf),
            headers={"User-Agent": AGENT, "Accept-Encoding": "identity"},
            auto_decompress=False,
        )
        # aiohttp 3.14 automatically replays disconnected GETs outside the configured
        # retry budget. Its own TestClient uses this switch; a wire test covers it.
        self.session._retry_connection = False
        return self

    async def __aexit__(self, *exc) -> None:
        await self.session.close()

    async def _headers_sent(self, session, context, params) -> None:
        ctx = context.trace_request_ctx
        kind, retry, url, host = ctx["kind"], ctx["retry"], ctx["url"], ctx["host"]
        # Pace at the wire boundary, after DNS/connection setup. Network setup can
        # otherwise bunch arrivals even with correctly spaced coroutine launches.
        async with self._start[host]:
            while (remaining := self._next_start[host] - perf_counter()) > 0:
                await asyncio.sleep(remaining)
            if ctx["authorize"] is not None:
                ctx["authorize"]()
            sent = perf_counter()
            self._next_start[host] = sent + 1 / self.options.rate
        if ctx["sent_at"] is None:
            ctx["sent_at"] = sent
            ctx["deadline"].reschedule(asyncio.get_running_loop().time() + self.options.timeout)
            self._active += 1
            self._active_hosts[host] += 1
            self.metrics["peak_http"] = max(self.metrics["peak_http"], self._active)
            peaks = self.metrics["peak_http_per_host"]
            peaks[host] = max(peaks.get(host, 0), self._active_hosts[host])
        self.metrics["http_requests"] += 1
        self.metrics[kind + "_requests"] += 1
        if retry:
            self.metrics["retry_requests"] += 1
        if kind == "page":
            self.metrics["duplicate_fetches"] += not retry and url in self._seen_page_gets
            self._seen_page_gets.add(url)
            if not retry and self.page_get_observer is not None:
                self.page_get_observer(url)

    async def _request(
        self, url: str, kind: str, retry: bool, authorize: Callable[[], None] | None
    ) -> _Reply:
        host = urlsplit(url).hostname
        m = self.metrics
        reply = _Reply(url)
        target = URL(url, encoded=True)
        if url.endswith("?") and not target.raw_query_string:
            # yarl normally omits an empty query delimiter from raw_path_qs.
            target = URL.build(
                scheme=target.scheme,
                authority=target.raw_authority,
                path=target.raw_path + "?",
                encoded=True,
            )
        async with self._slots[host], self._global:
            deadline = asyncio.timeout(None)
            ctx = dict(
                kind=kind,
                retry=retry,
                url=url,
                host=host,
                sent_at=None,
                deadline=deadline,
                authorize=authorize,
            )
            if authorize is not None:
                authorize()
            m["request_attempts"] += 1
            try:
                async with (
                    deadline,
                    self.session.get(
                        target,
                        allow_redirects=False,
                        trace_request_ctx=ctx,
                        headers={"X-SimWeb-Kind": kind, "X-SimWeb-Retry": str(int(retry))}
                        if self.options.observe_requests
                        else None,
                    ) as r,
                ):
                    reply.status = r.status
                    reply.content_type = r.headers.get("Content-Type", "")
                    statuses = m["response_statuses"]
                    statuses[str(r.status)] = statuses.get(str(r.status), 0) + 1
                    if r.status in REDIRECTS:
                        reply.location = r.headers.get("Location")
                        if not reply.location:
                            reply.error = "invalid_redirect"
                    elif r.status // 100 != 2:
                        reply.error = "http_429" if r.status == 429 else f"http_{r.status // 100}xx"
                    elif kind != "robots" and r.content_type not in {
                        "text/html",
                        "application/xhtml+xml",
                    }:
                        reply.error = "non_html"
                    elif r.headers.get("Content-Encoding", "identity").lower() != "identity":
                        reply.error = "unsupported_encoding"
                    elif r.content_length is not None and r.content_length > self.options.max_bytes:
                        reply.error = "too_large"
                    else:
                        buf = bytearray()
                        async for chunk in r.content.iter_chunked(
                            min(self.options.max_bytes + 1, 65536)
                        ):
                            if len(buf) + len(chunk) > self.options.max_bytes:
                                reply.error = "too_large"
                                break
                            buf.extend(chunk)
                        if not reply.error:
                            reply.body = bytes(buf)
                            if kind != "robots":
                                m["successful_html_responses"] += 1
                                m["duplicate_html_responses"] += url in self._html_responses
                                self._html_responses.add(url)
            except TimeoutError:
                reply.error = "timeout"
            except aiohttp.ClientError:
                reply.error = "connection_error"
            finally:
                if ctx["sent_at"] is not None:
                    m["http_seconds"] += perf_counter() - ctx["sent_at"]
                    self._active -= 1
                    self._active_hosts[host] -= 1
        m["failed_requests"] += reply.error is not None
        return reply

    async def _robots_error(
        self, url: str, retry: bool, authorize: Callable[[], None] | None
    ) -> str | None:
        parts = urlsplit(url)
        if self.options.fault_mode and parts.path.startswith("/fault/"):
            return None
        origin = parts.scheme + "://" + parts.netloc
        if origin not in self._rules:
            lock = self._rules_locks.setdefault(origin, asyncio.Lock())
            async with lock:
                if origin not in self._rules:
                    reply = await self._walk(
                        origin + "/robots.txt", robots=True, retry=retry, authorize=authorize
                    )
                    if reply.error is None:
                        rules = reply.body.decode("utf-8-sig", errors="replace")
                    elif reply.status in (404, 410):
                        rules = ""
                    elif reply.status in (401, 403):
                        rules = "User-agent: *\nDisallow: /"
                    else:
                        # Unavailable policy fails closed. Transient errors can recover on retry.
                        return reply.error
                    self._rules[origin] = Protego.parse(rules)
        return None if self._rules[origin].can_fetch(url, AGENT) else "robots_denied"

    async def _walk(
        self, url: str, *, robots: bool, retry: bool, authorize: Callable[[], None] | None
    ) -> _Reply:
        seen = set()
        reply = _Reply(url)
        while True:
            # When a hop is rejected, preserve the last actual response and its URL.
            if not in_scope(url, self.options.allowed_hosts) or urlsplit(url).port is not None:
                reply.error = "out_of_scope"
            elif len(url) > self.options.max_url_length:
                reply.error = "url_too_long"
            elif url in seen:
                reply.error = "redirect_loop"
            elif len(seen) > self.options.max_redirects:
                reply.error = "redirect_limit"
            elif not robots:
                reply.error = await self._robots_error(url, retry, authorize)
            if reply.error:
                return reply
            kind = "robots" if robots else ("redirect" if seen else "page")
            seen.add(url)
            reply = await self._request(url, kind, retry, authorize)
            if not reply.location:
                return reply
            try:
                url = normalize_url(reply.location, url)
            except ValueError:
                return _Reply(url, status=reply.status, error="invalid_redirect")
            if (
                self.options.same_host_redirects_only
                and urlsplit(url).hostname != urlsplit(reply.url).hostname
            ):
                reply.error = "cross_host_redirect"
                return reply

    async def fetch(self, url: str, *, authorize: Callable[[], None] | None = None) -> FetchResult:
        started = perf_counter()
        result = FetchResult(url, url)
        try:
            initial = normalize_url(url)
        except ValueError:
            result.error = "invalid_url"
            return result
        for i in range(self.options.retries + 1):
            reply = await self._walk(initial, robots=False, retry=i > 0, authorize=authorize)
            result.attempts = i + 1
            if reply.error not in TEMPORARY or i >= self.options.retries:
                break
            self.metrics["retries"] += 1
            await asyncio.sleep(self.options.backoff * 2**i)
        result.effective_url = reply.url
        result.status = reply.status
        result.content_type = reply.content_type
        result.body = reply.body
        result.error = reply.error
        result.fetch_seconds = perf_counter() - started
        return result
