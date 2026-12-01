"""Exercise Observer reads against real P4 keys and SQL, including the failure paths."""

import asyncio
import json
import os
import uuid

import pytest
from aiohttp.test_utils import TestClient, TestServer
from redis import Redis

from elasticcrawler.distributed.controller import digest
from elasticcrawler.distributed.ownership import Ownership
from elasticcrawler.distributed.parser_recovery import ParserRecovery
from elasticcrawler.distributed.storage import Storage
from elasticcrawler.distributed.streams import Streams
from elasticcrawler.observer.database import DatabaseSource, reconciliation
from elasticcrawler.observer.sampling import Sampler
from elasticcrawler.observer.server import application


@pytest.fixture
def rig(tmp_path):
    run = "p5-observer-" + uuid.uuid4().hex
    with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as rw, Storage() as store:
        store.migrate()
        config = {
            "partition_count": 64,
            "automatic_recovery": True,
            "hosts": ["site-001.sim"],
            "profile": {"pages": 48, "sites": 4},
            "password": "PRIVATE_FIXTURE",
            "network": {"destination": "internal-private"},
            "low_water": 32,
            "high_water": 64,
        }
        store.create_run(run, [], config, digest(config), "test")
        store.set_status(run, "running")
        streams = Streams(rw, run)
        streams.init(
            digest(config),
            allowed_hosts=config["hosts"],
            partition_count=64,
            automatic_recovery=True,
        )
        owners = Ownership(streams)
        owners.setup()
        owners.register("node", "session-1")
        owners.coordinate()
        assert owners.acquire(0, "node", "session-1")
        ParserRecovery(streams).register("parser", "parser-1", 15000)
        streams.admit(["http://site-001.sim/p/0"], source_url="", depth=0)
        streams.seal()
        client = Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2, decode_responses=True)
        yield (
            Sampler(run, client, DatabaseSource(run), tmp_path, interval=1, sql_interval=1),
            streams,
            store,
        )
        client.close()


def test_redis_snapshot_reads_authority_without_advancing_protocol(rig):
    sampler, streams, _ = rig
    rw = streams.client
    prefix = streams.prefix + ":"
    before = {k: rw.dump(k) for k in rw.scan_iter(match=prefix + "*")}
    first = sampler.redis.read()
    second = sampler.redis.read()
    assert {k: rw.dump(k) for k in before} == before
    assert first["summary"]["admitted"] == 1
    assert first["summary"]["current_pages_s"] is None
    assert second["summary"]["current_pages_s"] == 0
    assert first["queues"]["frontier"] == {"length": 1, "lag": 1, "pending": 0}
    assert first["queues"]["pages"] == {
        "length": 0,
        "lag": 0,
        "pending": 0,
        "delivery_work": 0,
        "backlog": 0,
    }
    assert len(first["partitions"]) == 64
    assert first["partitions"][0]["owner"] == "node" and first["partitions"][0]["ttl_seconds"] > 0
    assert [w["status"] for w in first["workers"]] == ["ACTIVE", "ACTIVE"]
    # A delayed coordinator has not rewritten ACTIVE or deleted the lease. Authority follows Redis TIME.
    m = json.loads(rw.hget(prefix + "members", "node"))
    m["expires_ms"] = 1
    rw.hset(prefix + "members", "node", json.dumps(m))
    sample = sampler.redis.read()
    assert sample["workers"][0]["status"] == "EXPIRED" and not sample["partitions"][0]["valid"]
    assert json.loads(rw.hget(prefix + "members", "node"))["status"] == "ACTIVE"


def test_redis_unknown_lag_and_pending_are_distinct(rig):
    sampler, streams, _ = rig
    redis = streams.client
    stream = streams.pages
    for i in range(4):
        redis.xadd(stream, {"fixture": 1}, id=f"{100 + i * 2}-0")
    # The ID falls between two retained entries; Redis reports an unknown lag.
    redis.xgroup_setid(stream, "parsers", "101-0")
    snapshot = sampler.redis.read()
    assert snapshot["queues"]["pages"] == dict(
        length=4, lag=None, pending=0, delivery_work=None, backlog=0
    )
    redis.xgroup_setid(stream, "parsers", "0-0", entries_read=0)
    redis.xreadgroup("parsers", "observer-fixture", {stream: ">"}, count=2)
    assert sampler.redis.read()["queues"]["pages"] == dict(
        length=4, lag=2, pending=2, delivery_work=4, backlog=0
    )


def test_event_cursor_advances_without_recounting_or_unbounded_reads(rig):
    sampler, streams, _ = rig
    key = streams.prefix + ":recovery_events"
    for n in range(260):
        streams.client.xadd(
            key,
            {"event": json.dumps({"kind": "backpressure_pause", "role": "fetcher", "at_ms": n})},
        )
    a = sampler.redis.read()
    assert a["recovery"]["caught_up"] is False
    b = sampler.redis.read()
    assert b["recovery"]["caught_up"]
    assert b["recovery"]["counters"]["fetcher"]["backpressure_pause"] == 260
    c = sampler.redis.read()
    assert b["events"] == c["events"] and b["recovery"] == c["recovery"]


def test_sql_snapshots_filter_private_fields_and_skip_live_table_scans(rig):
    sampler, _, store = rig
    src = sampler.db
    with src.connection() as conn:
        assert (
            conn.execute("SHOW transaction_read_only").fetchone()["transaction_read_only"] == "on"
        )
    live = src.read()
    assert (
        live["postgres"]["outbox_pending"] == 0
        and live["postgres"]["oldest_outbox_seconds"] is None
    )
    assert "pages" not in live["postgres"] and "edges" not in live["postgres"]
    assert "PRIVATE_FIXTURE" not in json.dumps(live) and "internal-private" not in json.dumps(live)
    store.set_status(sampler.run_id, "cancelled")
    final = src.read()
    assert final["postgres"]["pages"] == final["postgres"]["edges"] == 0
    assert final["postgres"]["mean_parse_seconds"] is None
    assert src.final_stats and final["run"]["status"] == "cancelled"


def test_sampler_stale_unavailable_recovery_and_throughput_reset(rig, monkeypatch):
    sampler, streams, _ = rig

    async def check():
        original = sampler.redis.read

        def offline():
            raise ConnectionError("could include credentials")

        monkeypatch.setattr(sampler.redis, "read", offline)
        await sampler.sample("redis")
        assert sampler.snapshot()["sources"]["redis"]["state"] == "unavailable"
        monkeypatch.setattr(sampler.redis, "read", original)
        await sampler.sample("redis")
        measured = sampler.snapshot()
        assert measured["sources"]["redis"]["state"] == "ok"
        monkeypatch.setattr(sampler.redis, "read", offline)
        await sampler.sample("redis")
        stale = sampler.snapshot()
        assert stale["sources"]["redis"]["state"] == "stale"
        assert stale["sources"]["redis"]["sampled_at"] == measured["sources"]["redis"]["sampled_at"]
        assert stale["summary"] == measured["summary"] and "could include" not in json.dumps(stale)
        monkeypatch.setattr(sampler.redis, "read", original)
        await sampler.sample("redis")
        assert sampler.sources()["redis"]["state"] == "ok"
        sampler.redis.previous = (1, 999, "old-digest")
        assert sampler.redis.read()["summary"]["current_pages_s"] is None

    asyncio.run(check())


def test_http_cache_scope_pagination_and_read_only_routes(rig, monkeypatch):
    sampler, streams, _ = rig

    async def check():
        async with TestClient(TestServer(application(sampler))) as client:
            for _ in range(60):
                if (
                    sampler.sources()["postgres"]["state"] == "ok"
                    and sampler.sources()["redis"]["state"] == "ok"
                ):
                    break
                await asyncio.sleep(0.05)
            snap = await (await client.get("/api/runs/" + sampler.run_id)).json()
            assert snap["summary"]["target_pages"] == 48 and snap["summary"]["outstanding"] == 1
            assert (await client.get("/readyz")).status == 200
            assert (await client.post("/api/runs/" + sampler.run_id)).status == 405
            assert (await client.get("/api/runs/invalid!")).status == 400
            assert (await client.get("/api/runs/no-such-p5-observer-run")).status == 404
            assert (await client.get("/api/runs?limit=1000")).status == 400
            assert (await client.get("/api/runs?offset=-1")).status == 400
            assert "PRIVATE_FIXTURE" not in await (await client.get("/api/runs")).text()
            events = "/api/runs/" + sampler.run_id + "/events"
            page = await (await client.get(events + "?limit=1")).json()
            assert len(page["items"]) == 1 and page["next_cursor"]
            other = await (
                await client.get(events, params={"limit": "1", "cursor": page["next_cursor"]})
            ).json()
            assert other["items"] and other["items"] != page["items"]
            filtered = await (
                await client.get(events + "?partition=0&kind=acquired&worker=node")
            ).json()
            assert len(filtered["items"]) == 1 and filtered["items"][0]["kind"] == "acquired"
            assert (await client.get(events + "?cursor=bad&limit=1")).status == 400
            assert (await client.get(events + "?from_ms=2&to_ms=1")).status == 400
            assert (await client.get("/static/private.env")).status == 404

            def unexpected():
                raise AssertionError("scrape called backend")

            monkeypatch.setattr(sampler.redis, "read", unexpected)
            body = await (await client.get("/metrics")).text()
            assert "elasticcrawler_" in body and sampler.run_id in body

    asyncio.run(check())


def test_reconciliation_requires_matching_run_and_fixed_public_fields(tmp_path):
    folder = tmp_path / "one"
    folder.mkdir()
    assert reconciliation(tmp_path, "one") is None
    path = folder / "reconciliation.json"
    path.write_text(json.dumps({"ok": True, "run_id": "other", "coverage": 1}))
    assert reconciliation(tmp_path, "one") is None
    path.write_text(
        json.dumps(
            {"ok": True, "run_id": "one", "coverage": 1, "password": "secret", "differences": []}
        )
    )
    assert reconciliation(tmp_path, "one") == {"ok": True, "coverage": 1}
    assert reconciliation(tmp_path, "../one") is None


def test_old_fetcher_session_does_not_inherit_new_membership(rig):
    sampler, streams, _ = rig
    authority = Ownership(streams)
    streams.client.hset(
        streams.prefix + ":workers",
        "session-1",
        json.dumps({"role": "fetcher", "node_id": "node", "completed": 9}),
    )
    assert authority.leave("node", "session-1")
    assert authority.register("node", "session-2")
    first = sampler.redis.read()
    by_session = {w["session"]: w for w in first["workers"]}
    assert (
        by_session["session-1"]["status"] == "LEFT"
        and by_session["session-1"]["metrics"]["completed"] == 9
    )
    assert by_session["session-2"]["status"] == "ACTIVE" and not by_session["session-2"]["metrics"]
    assert not first["partitions"][0]["valid"]


def test_unavailable_sources_do_not_expose_stale_counters(rig):
    from elasticcrawler.observer.metrics import render

    sampler, _, _ = rig

    async def check():
        await sampler.sample("redis")
        await sampler.sample("postgres")
        await sampler.sample("simweb")
        assert sampler.sources()["simweb"]["state"] == "disabled"
        assert sampler.sources()["simweb"]["sampled_at"] is None
        original = sampler.redis.client
        with Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2) as unreachable:
            sampler.redis.client = unreachable
            await sampler.sample("redis")
            sampler.redis.client = original
        sampler.db.conninfo = "host=127.0.0.1 port=1"
        await sampler.sample("postgres")
        assert (
            sampler.sources()["redis"]["state"] == sampler.sources()["postgres"]["state"] == "stale"
        )
        wire = render(sampler.snapshot()).decode()
        assert "elasticcrawler_run_admitted_tasks_total{" not in wire
        assert "elasticcrawler_outbox_pending{" not in wire
        assert sampler.snapshot()["summary"]["admitted"] == 1
        sampler.db.conninfo = ""
        await sampler.sample("redis")
        await sampler.sample("postgres")
        assert sampler.sources()["redis"]["state"] == sampler.sources()["postgres"]["state"] == "ok"

    asyncio.run(check())


def test_receiver_scope_and_unavailable_finish_timestamp(rig):
    import aiohttp
    from aiohttp import web

    sampler, streams, _ = rig
    observed = {"run_id": "other", "page_requests": 999}

    async def handler(request):
        return web.json_response(observed)

    async def check():
        app = web.Application()
        app.router.add_get("/observations", handler)
        async with TestServer(app) as source, aiohttp.ClientSession() as client:
            sampler.simweb_url = str(source.make_url("/observations"))
            sampler.session = client
            await sampler.sample("simweb")
            assert (
                sampler.sources()["simweb"]["state"] == "absent"
                and not sampler.snapshot()["simweb"]
            )
            observed.update(run_id=sampler.run_id, page_requests=0)
            await sampler.sample("simweb")
            assert sampler.snapshot()["simweb"] == {"run_id": sampler.run_id, "page_requests": 0}
        await sampler.sample("postgres")
        streams.abort("cancelled")
        await sampler.sample("redis")
        s = sampler.snapshot()["summary"]
        assert s["status"] == "cancelled" and s["elapsed_seconds"] is None

    asyncio.run(check())


def test_observed_recovery_duration_uses_matching_task_and_grant(rig):
    sampler, streams, _ = rig
    key = streams.prefix + ":recovery_events"
    claim = {
        "kind": "claim",
        "role": "fetcher",
        "at_ms": 100,
        "mid": "1-0",
        "stream": streams.frontier(0, 12),
        "task_id": "abc",
        "session": "successor",
        "token": 3,
        "partition": 12,
    }
    for row in [
        claim,
        {**claim, "kind": "recovered", "at_ms": 120, "token": 2},
        {**claim, "kind": "recovered", "at_ms": 150, "task_id": "other"},
    ]:
        streams.client.xadd(key, {"event": json.dumps(row)})
    assert "fetcher" not in sampler.redis.read()["recovery"]["last_claim_to_completion_seconds"]
    streams.client.xadd(key, {"event": json.dumps({**claim, "kind": "recovered", "at_ms": 200})})
    assert sampler.redis.read()["recovery"]["last_claim_to_completion_seconds"] == {"fetcher": 0.1}
    parser = {**claim, "role": "parser", "stream": streams.pages, "from_session": "old", "epoch": 2}
    for row in (
        parser,
        {**parser, "epoch": 3},
        {k: v for k, v in {**parser, "kind": "recovered", "at_ms": 210}.items() if k != "epoch"},
    ):
        streams.client.xadd(key, {"event": json.dumps(row)})
    assert "parser" not in sampler.redis.read()["recovery"]["last_claim_to_completion_seconds"]
