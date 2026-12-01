"""The HTTP server counts arrivals independently of client process survival."""

import http.client
import json
import threading
from pathlib import Path

from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import create_server


def test_wire_observation_keeps_body_and_counts_duplicates(monkeypatch):
    monkeypatch.setenv("EC_OBSERVE_RUN", "observation-test")
    with create_server(Config.from_file(Path("configs/small.toml")), ("127.0.0.1", 0)) as server:
        worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        try:
            con = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
            for path, extra in [
                ("/robots.txt", {}),
                ("/p/0", {}),
                ("/p/0", {"X-SimWeb-Retry": "1"}),
                ("/p/0", {"X-SimWeb-Kind": "redirect"}),
            ]:
                con.request("GET", path, headers={"Host": "site-001.sim", **extra})
                r = con.getresponse()
                assert r.status == 200
                body = r.read()
                if path == "/p/0":
                    assert body == server.graph.render(0)
            con.request("GET", "/__observations")
            data = json.loads(con.getresponse().read())
            assert data == dict(
                run_id="observation-test",
                total_requests=4,
                unique_page_urls=1,
                duplicate_page_requests=1,
                page_requests=2,
                robots_requests=1,
                redirect_requests=1,
                retry_requests=1,
            )
            con.close()
        finally:
            server.shutdown()
            worker.join(3)
