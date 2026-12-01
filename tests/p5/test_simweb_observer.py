import http.client
import json
from contextlib import ExitStack
from pathlib import Path
from threading import Thread

from elasticcrawler.simweb.model import Config
from elasticcrawler.simweb.server import create_server, observation_server


def test_private_counter_listener_is_separate_from_the_corpus(monkeypatch):
    monkeypatch.setenv("EC_OBSERVE_RUN", "counter-test")
    config = Config.from_file(Path("configs/small.toml"))
    with ExitStack() as stack:
        site = stack.enter_context(create_server(config, ("127.0.0.1", 0)))
        stats = stack.enter_context(observation_server(site, ("127.0.0.1", 0)))
        for listener in (site, stats):
            t = Thread(target=listener.serve_forever, kwargs={"poll_interval": 0.01})
            t.start()
            stack.callback(t.join)
            stack.callback(listener.shutdown)
        client = http.client.HTTPConnection(*site.server_address, timeout=2)
        client.request("GET", "/p/0", headers={"Host": "site-001.sim"})
        assert client.getresponse().read() == site.graph.render(0)
        client.request("GET", "/observations", headers={"Host": "site-001.sim"})
        assert client.getresponse().status == 404
        client.close()
        stats_client = http.client.HTTPConnection(*stats.server_address, timeout=2)
        stats_client.request("GET", "/observations")
        data = json.loads(stats_client.getresponse().read())
        assert data["run_id"] == "counter-test"
        assert data["unique_page_urls"] == 2 and data["duplicate_page_requests"] == 0
        stats_client.request("GET", "/p/0", headers={"Host": "site-001.sim"})
        assert stats_client.getresponse().status == 404
        stats_client.close()
