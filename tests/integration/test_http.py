import threading
import time
from collections import deque
from contextlib import contextmanager
from dataclasses import replace
from html.parser import HTMLParser
from http.client import HTTPConnection
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import pytest

from elasticcrawler.simweb.model import Config, Graph
from elasticcrawler.simweb.server import create_server

SMALL = Config.from_file(Path(__file__).resolve().parents[2] / "configs/small.toml")


class Anchors(HTMLParser):
    def __init__(self):
        super().__init__()
        self.hrefs = []

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            self.hrefs.append(dict(attrs)["href"])


@contextmanager
def serving(config):
    with create_server(config, ("127.0.0.1", 0)) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join()


def get(port, path, host="site-001.sim", *, timeout=5, method="GET"):
    conn = HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, headers={"Host": host})
        response = conn.getresponse()
        return response.status, dict(response.getheaders()), response.read()
    finally:
        conn.close()


def test_traverse_small_graph_through_real_html():
    graph = Graph(SMALL)
    seed = graph.url(0)
    pending, visited = deque([seed]), {seed}
    forms = set()
    with serving(SMALL) as port:
        while pending:
            url = pending.popleft()
            parsed = urlsplit(url)
            status, headers, body = get(port, parsed.path, parsed.hostname)
            assert status == 200 and headers["Content-Type"] == "text/html; charset=utf-8"
            assert int(headers["Content-Length"]) == len(body)
            index = int(parsed.path.rsplit("/", 1)[1])
            assert body == graph.render(index)
            anchors = Anchors()
            anchors.feed(body.decode("utf-8"))
            links = [urljoin(url, href) for href in anchors.hrefs]
            assert links == [graph.url(i) for i in graph.links(index)]
            forms.update(
                "absolute" if href.startswith("http://") else "relative" for href in anchors.hrefs
            )
            for link in links:
                if link not in visited:
                    pending.append(link)
                    visited.add(link)
    assert visited == {graph.url(i) for i in range(SMALL.pages)}
    assert forms == {"absolute", "relative"}


def test_routing_health_robots_and_boundaries():
    with serving(SMALL) as port:
        assert get(port, "/healthz", "localhost")[::2] == (200, b"ok\n")
        assert get(port, "/p/0", "SITE-001.SIM:80")[0] == 200
        assert get(port, "/p/0", "site-002.sim")[0] == 404
        assert get(port, "/p/0", "unknown.sim")[0] == 404
        assert get(port, "/p/0", "site-001.sim:abc")[0] == 400
        for path in ("/p/48", "/p/-1", "/p/00", "/p/x", "/p/١", "/unknown", "/fault/error"):
            # HTTP request-targets carry non-ASCII text as percent-encoded bytes.
            assert get(port, path.replace("١", "%D9%A1"))[0] == 404
        for host in Graph(SMALL).hosts:
            status, _, robots = get(port, "/robots.txt", host)
            assert status == 200 and b"Allow: /p/" in robots and b"Disallow: /fault/" in robots
        _, headers, body = get(port, "/p/0", method="HEAD")
        assert body == b"" and int(headers["Content-Length"]) == len(Graph(SMALL).render(0))


def test_isolated_faults():
    config = replace(SMALL, faults=True, timeout_ms=180, delay_ms=50)
    with serving(config) as port:
        start = time.perf_counter()
        assert get(port, "/p/0")[0] == 200
        assert time.perf_counter() - start >= 0.05
        assert get(port, "/fault/error")[0] == 503
        with pytest.raises(TimeoutError):
            get(port, "/fault/timeout", timeout=0.035)
        assert get(port, "/healthz")[0] == 200
        assert get(port, "/fault/timeout")[::2] == (200, b"delayed response\n")
        status, headers, _ = get(port, "/fault/redirect", "site-002.sim")
        assert status == 302
        assert get(port, headers["Location"], "site-002.sim")[0] == 200
        duplicate = get(port, "/fault/duplicate-a")
        assert duplicate[0] == 200 and duplicate[2] == get(port, "/fault/duplicate-b")[2]
        for route, target in (
            ("loop-a", "loop-b"),
            ("loop-b", "loop-a"),
            ("calendar/0", "calendar/1"),
            ("calendar/11", "calendar/12"),
            ("calendar/99999", "calendar/100000"),
        ):
            status, _, body = get(port, "/fault/" + route)
            assert status == 200
            links = Anchors()
            links.feed(body.decode())
            assert links.hrefs == ["/fault/" + target]
        assert get(port, "/fault/absent")[0] == 404
        assert get(port, "/p/0")[2] == Graph(SMALL).render(0)
