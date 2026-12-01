"""Host-routed SimWeb HTTP service."""

import json
import logging
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import cast

from .model import Config, Graph

logger = logging.getLogger(__name__)
TEXT = "text/plain; charset=utf-8"
HTML = "text/html; charset=utf-8"


class SiteServer(ThreadingHTTPServer):
    def __init__(self, config: Config, address: tuple[str, int]) -> None:
        self.graph = Graph(config)
        self.site_by_host = {name: n for n, name in enumerate(self.graph.hosts)}
        self.observed_run = os.getenv("EC_OBSERVE_RUN", "")
        self.counter_lock = threading.Lock()
        self.seen_urls: set[tuple[str, str]] = set()
        self.counts = dict(
            total_requests=0,
            page_requests=0,
            robots_requests=0,
            redirect_requests=0,
            retry_requests=0,
        )
        super().__init__(address, SiteHandler)

    def observations(self) -> dict:
        with self.counter_lock:
            unique = len(self.seen_urls)
            return dict(
                run_id=self.observed_run,
                **self.counts,
                unique_page_urls=unique,
                duplicate_page_requests=self.counts["page_requests"] - unique,
            )


def observation_server(site: SiteServer, address: tuple[str, int]) -> ThreadingHTTPServer:
    """Serve only the aggregate counters on the private Compose listener."""

    class Counters(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path != "/observations" or not site.observed_run:
                self.send_error(404)
                return
            body = json.dumps(site.observations()).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            logger.debug(format, *args)

    return ThreadingHTTPServer(address, Counters)


def create_server(config: Config, address: tuple[str, int]) -> SiteServer:
    return SiteServer(config, address)


class SiteHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        logger.debug(format, *args)

    def do_HEAD(self) -> None:
        self.do_GET()

    def do_GET(self) -> None:
        if self.path == "/healthz":
            self.reply(200, b"ok\n")
            return
        server = cast(SiteServer, self.server)
        graph = server.graph
        hosts = self.headers.get_all("Host", [])
        authority = hosts[0].lower() if len(hosts) == 1 else ""
        host, sep, port = authority.partition(":")
        if (
            self.path == "/__observations"
            and server.observed_run
            and host in {"127.0.0.1", "localhost"}
            and self.client_address[0] == "127.0.0.1"
        ):
            self.reply(200, json.dumps(server.observations()).encode(), "application/json")
            return
        if sep and (not re.fullmatch(r"[0-9]{1,5}", port) or not 1 <= int(port) <= 65535):
            self.reply(400, b"invalid port\n")
            return
        site = server.site_by_host.get(host)
        if site is None:
            self.reply(404, b"unknown site\n")
            return
        if server.observed_run and self.command == "GET":
            category = (
                "robots"
                if self.path == "/robots.txt"
                else "redirect"
                if self.headers.get("X-SimWeb-Kind") == "redirect"
                else "page"
            )
            with server.counter_lock:
                server.counts["total_requests"] += 1
                server.counts[category + "_requests"] += 1
                server.counts["retry_requests"] += self.headers.get("X-SimWeb-Retry") == "1"
                if category == "page":
                    server.seen_urls.add((host, self.path))
        if self.path == "/robots.txt":
            self.reply(200, b"User-agent: *\nAllow: /p/\nDisallow: /fault/\n")
            return
        if graph.config.faults and self.path.startswith("/fault/"):
            self.fault(graph, site)
            return
        match = re.fullmatch(r"/p/(0|[1-9][0-9]*)", self.path)
        if match and len(match[1]) <= len(str(graph.config.pages - 1)):
            page = int(match[1])
            if page < graph.config.pages and graph.site(page) == site:
                if graph.config.delay_ms:
                    time.sleep(graph.config.delay_ms / 1000)
                self.reply(200, graph.render(page), HTML)
                return
        self.reply(404, b"unknown page\n")

    def fault(self, graph: Graph, site: int) -> None:
        if self.path == "/fault/error":
            self.reply(503, b"injected service outage\n")
        elif self.path == "/fault/timeout":
            time.sleep(graph.config.timeout_ms / 1000)
            self.reply(200, b"delayed response\n")
        elif self.path == "/fault/redirect":
            self.reply(302, b"", location=f"/p/{graph.starts[site]}")
        elif self.path in {"/fault/duplicate-a", "/fault/duplicate-b"}:
            self.fault_page("Duplicate specimen")
        elif self.path in {"/fault/loop-a", "/fault/loop-b"}:
            other = "b" if self.path.endswith("a") else "a"
            self.fault_page("Loop", f'<a href="/fault/loop-{other}">Next</a>')
        elif match := re.fullmatch(r"/fault/calendar/(0|[1-9][0-9]{0,999})", self.path):
            month = int(match[1])
            self.fault_page(
                f"Calendar {2000 + month // 12}-{month % 12 + 1:02}",
                f'<a href="/fault/calendar/{month + 1}">Next month</a>',
            )
        else:
            self.reply(404, b"unknown scenario\n")

    def fault_page(self, title: str, link: str = "") -> None:
        body = (
            '<!doctype html><html lang="en"><head><meta charset="utf-8">'
            f"<title>{title}</title></head><body><h1>{title}</h1>{link}</body></html>\n"
        )
        self.reply(200, body.encode(), HTML)

    def reply(self, status: int, body: bytes, kind: str = TEXT, location: str = "") -> None:
        # A client deliberately timing out may close its socket before headers are sent.
        try:
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            if location:
                self.send_header("Location", location)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            logger.debug("client disconnected before the response completed")
