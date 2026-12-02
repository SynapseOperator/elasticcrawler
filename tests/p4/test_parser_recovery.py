"""Real Parser deliveries, process death and the SQL/Redis handoff windows."""

import asyncio
import hashlib
import json
import os
import subprocess
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest
from redis import Redis

from elasticcrawler.distributed import workers
from elasticcrawler.distributed.contracts import Page
from elasticcrawler.distributed.ownership import Ownership
from elasticcrawler.distributed.parser_recovery import ParserRecovery
from elasticcrawler.distributed.persist_study import PersistStudy
from elasticcrawler.distributed.ring import host_partition
from elasticcrawler.distributed.storage import Storage
from elasticcrawler.distributed.streams import LeaseLost, Streams
from elasticcrawler.fetch import FetchResult

HOST = "site-001.sim"
SEED = f"http://{HOST}/start"
HTML = b'<html><a href="/a">one</a><a href="/b">two</a></html>'


@pytest.fixture
def stores():
    with Storage() as db, Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as redis:
        db.migrate()
        s = Streams(redis, "parser-recovery-" + uuid.uuid4().hex)
        db.create_run(s.run_id, [SEED], {}, "b" * 64, "test")
        s.init("b" * 64, allowed_hosts=[HOST], partition_count=64, automatic_recovery=True)
        db.set_status(s.run_id, "running")
        auth = Ownership(s)
        auth.setup(member_ttl_ms=30000, lease_ttl_ms=30000)
        assert auth.register("fixture", "http-fixture")
        auth.coordinate()
        p = host_partition(HOST)
        lease = auth.acquire(p, "fixture", "http-fixture")
        yield s, db, {p: lease}


def publish(s, leases, count):
    batch = s.read_owned("fixture", "http-fixture", leases, count)
    assert len(batch) == count
    for mid, task in batch:
        url = task.canonical_url
        raw = HTML if url == SEED else b"<html>leaf</html>"
        page = Page.from_fetch(
            task, FetchResult(url, url, 200, "text/html", raw, 1, 0.01), "http-fixture"
        )
        assert s.publish_owned(mid, page, "fixture", "http-fixture", leases[task.partition])


def test_parser_expiry_pagination_and_lost_read_reply(stores):
    s, _, lease = stores
    s.admit([SEED + str(n) for n in range(43)])
    s.seal()
    publish(s, lease, 43)
    a, b, c = (ParserRecovery(s) for _ in range(3))
    assert a.register("one", "healthy", 30000)
    assert b.register("two", "interrupted", 30000)
    assert c.register("three", "scanner", 30000)
    live, _ = a.read("one", "healthy", 40)
    orphan, _ = b.read("two", "interrupted", 3)
    b.leave("two", "interrupted")
    assert not b.register("two", "interrupted", 30000)
    assert b.register("two", "restarted", 30000)
    assert not b.heartbeat("two", "interrupted")
    assert c.read("three", "scanner", 3) == ([], 0)
    assert c.cursor.startswith("(")
    # Discard the reply of the claim; the new PEL owner must find its own work.
    claimed, n = c.read("three", "scanner", 3)
    assert n == 3 and {r[0] for r in claimed} == {r[0] for r in orphan}
    assert all(r[2] == 2 for r in claimed)
    redelivered = []
    for _ in range(6):
        redelivered, n = c.read("three", "scanner", 3)
        if redelivered:
            break
    assert n == 3 and all(r[2] == 3 for r in redelivered)
    mid, page, _ = redelivered[0]
    with pytest.raises(LeaseLost):
        s.finish(mid, page, True, delivery=("scanner", 2))
    with pytest.raises(LeaseLost):
        s.finish(mid, page, True, delivery=("interrupted", 1))
    assert s.snapshot()["pages_pending"] == 43
    assert all(
        s.finish(mid, page, True, delivery=("scanner", epoch)) for mid, page, epoch in redelivered
    )
    assert all(s.finish(mid, page, True, delivery=("healthy", epoch)) for mid, page, epoch in live)
    assert s.advance(0) == "completed"
    assert s.client.hlen(s.prefix + ":parser_deliveries") == 0


def test_stale_sql_writer_racing_a_new_grant(stores, monkeypatch):
    s, db, lease = stores
    s.admit([SEED])
    s.seal()
    publish(s, lease, 1)
    old, new = ParserRecovery(s), ParserRecovery(s)
    assert old.register("one", "old", 30000)
    assert new.register("two", "new", 30000)
    [(mid, page, first)], _ = old.read("one", "old", 1)
    before_insert = threading.Barrier(2, timeout=5)
    ready = threading.Event()
    persist = db.persist

    def concurrent_insert(*args):
        ready.set()
        before_insert.wait()
        return persist(*args)

    monkeypatch.setattr(db, "persist", concurrent_insert)

    async def race():
        with ThreadPoolExecutor(2) as pool:
            stale = asyncio.create_task(
                workers.process_page(s, db, mid, page, "old", pool, epoch=first)
            )
            assert await asyncio.to_thread(ready.wait, 4)
            old.leave("one", "old")
            [(other_mid, other_page, second)], replays = new.read("two", "new", 1)
            assert other_mid == mid and other_page == page and replays == 1 and second > first
            with pytest.raises(LeaseLost):
                s.finish(mid, page, True, delivery=("old", first))
            current = asyncio.create_task(
                workers.process_page(s, db, mid, page, "new", pool, epoch=second)
            )
            results = await asyncio.wait_for(
                asyncio.gather(stale, current, return_exceptions=True), 8
            )
            assert isinstance(results[0], LeaseLost) or results[0] is False
            assert results[1] is True
            assert not s.finish(mid, page, True, delivery=("old", first))

    asyncio.run(race())
    stats = db.stats(s.run_id)
    assert (stats["pages"], stats["edges"], stats["outbox_pending"]) == (1, 2, 0)
    snap = s.snapshot()
    assert snap["pages_pending"] == 0 and snap["succeeded"] == 1 and snap["admitted"] == 3
    assert snap["outstanding"] == 2 and snap["status"] == "running"


def test_batch_outbox_recovers_after_prior_parser_loses_its_grant(stores, monkeypatch):
    streams, db, leases = stores
    streams.admit([SEED, SEED + "-other"])
    streams.seal()
    publish(streams, leases, 2)
    old, new = ParserRecovery(streams), ParserRecovery(streams)
    assert old.register("one", "old", 30000) and new.register("two", "new", 30000)
    deliveries, _ = old.read("one", "old", 2)
    committed = threading.Event()
    release_reply = threading.Event()
    persist = db.persist_batch

    def gated(items, parser):
        results = persist(items, parser)
        committed.set()
        assert release_reply.wait(10)
        return results

    monkeypatch.setattr(db, "persist_batch", gated)

    async def run():
        with ThreadPoolExecutor(2) as executor:
            study = PersistStudy(db, "old", 2, 100)
            stale = asyncio.gather(
                *(
                    workers.process_page(
                        streams, db, mid, page, "old", executor, epoch=epoch, study=study
                    )
                    for mid, page, epoch in deliveries
                ),
                return_exceptions=True,
            )
            try:
                assert await asyncio.to_thread(committed.wait, 5)
                snap = streams.snapshot()
                assert snap["succeeded"] == 0 and snap["pages_pending"] == 2
                stats = db.stats(streams.run_id)
                assert stats["pages"] == stats["edges"] == stats["outbox_pending"] == 2
                old.leave("one", "old")
                claimed, count = new.read("two", "new", 2)
                assert count == 2 and {r[0] for r in claimed} == {r[0] for r in deliveries}
                release_reply.set()
                for result in await stale:
                    assert isinstance(result, LeaseLost)
                assert streams.snapshot()["succeeded"] == 0
                assert study.metrics["transaction_sizes"] == {2: 1}
                result = await asyncio.gather(
                    *(
                        workers.process_page(streams, db, mid, page, "new", executor, epoch=epoch)
                        for mid, page, epoch in claimed
                    )
                )
                assert all(result)
            finally:
                release_reply.set()
                await stale

    asyncio.run(asyncio.wait_for(run(), 15))
    assert db.stats(streams.run_id)["parser_tasks"] == {"old": 2}
    assert db.pending_count(streams.run_id) == 0
    snap = streams.snapshot()
    assert (
        snap["pages_pending"],
        snap["parser_bindings"],
        snap["succeeded"],
        snap["outstanding"],
    ) == (0, 0, 2, 2)


def test_rolled_back_batch_retains_both_deliveries_until_replay(stores, monkeypatch):
    streams, db, leases = stores
    streams.admit([SEED, SEED + "-other"])
    streams.seal()
    publish(streams, leases, 2)
    old, new = ParserRecovery(streams), ParserRecovery(streams)
    assert old.register("one", "first", 30_000) and new.register("two", "second", 30_000)
    deliveries, _ = old.read("one", "first", 2)
    insert = db._insert_page
    wrote_row = False

    def interrupt(conn, page, parsed, parser):
        nonlocal wrote_row
        result = insert(conn, page, parsed, parser)
        if not wrote_row:
            wrote_row = True
            raise psycopg.OperationalError("interrupted after SQL inserts")
        return result

    monkeypatch.setattr(db, "_insert_page", interrupt)

    async def replay():
        with ThreadPoolExecutor(2) as executor:
            study = PersistStudy(db, "first", 2, 100)
            outcomes = await asyncio.gather(
                *(
                    workers.process_page(
                        streams, db, mid, page, "first", executor, epoch=epoch, study=study
                    )
                    for mid, page, epoch in deliveries
                ),
                return_exceptions=True,
            )
            assert wrote_row and all(isinstance(e, psycopg.OperationalError) for e in outcomes)
            stats = db.stats(streams.run_id)
            assert stats["pages"] == stats["edges"] == stats["outbox"] == 0
            snap = streams.snapshot()
            assert (snap["admitted"], snap["succeeded"], snap["outstanding"]) == (2, 0, 2)
            assert snap["pages_pending"] == snap["parser_bindings"] == 2
            old.leave("one", "first")
            claimed, recovered = new.read("two", "second", 2)
            assert recovered == 2 and {r[0] for r in deliveries} == {r[0] for r in claimed}
            assert all(r[2] > 1 for r in claimed)
            study = PersistStudy(db, "second", 2, 100)
            assert all(
                await asyncio.gather(
                    *(
                        workers.process_page(
                            streams, db, mid, page, "second", executor, epoch=epoch, study=study
                        )
                        for mid, page, epoch in claimed
                    )
                )
            )
            assert study.metrics["transaction_sizes"] == {2: 1}

    asyncio.run(asyncio.wait_for(replay(), 12))
    stats = db.stats(streams.run_id)
    assert stats["pages"] == stats["edges"] == stats["outbox"] == 2
    assert stats["outbox_pending"] == 0 and stats["parser_tasks"] == {"second": 2}
    snap = streams.snapshot()
    assert (
        snap["pages_pending"],
        snap["parser_bindings"],
        snap["admitted"],
        snap["outstanding"],
    ) == (0, 0, 4, 2)


def test_healthy_parser_blocked_on_sql_and_bounded_drain(stores):
    s, db, lease = stores
    s.admit([SEED])
    s.seal()
    publish(s, lease, 1)
    stop = asyncio.Event()
    peer = ParserRecovery(s)
    assert peer.register("peer", "peer", 30000)

    async def test():
        with db.pool.connection() as block:
            # The new outbox row's foreign key must acquire a key-share lock.
            block.execute("SELECT run_id FROM ec.runs WHERE run_id=%s FOR UPDATE", (s.run_id,))
            pid = block.info.backend_pid
            old = asyncio.create_task(
                workers.parse_worker(
                    s,
                    db,
                    "b" * 64,
                    automatic_recovery=True,
                    node_id="busy",
                    heartbeat_ms=40,
                    member_ttl_ms=350,
                    drain_ms=200,
                    stop=stop,
                    prefetch=1,
                )
            )

            def blocked():
                with db.pool.connection() as conn:
                    return conn.execute(
                        "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE %s = ANY(pg_blocking_pids(pid))) AS blocked",
                        (pid,),
                    ).fetchone()["blocked"]

            await until(blocked)
            session = s.client.hget(s.prefix + ":parser_nodes", "busy").decode()

            def member():
                return json.loads(s.client.hget(s.prefix + ":parser_sessions", session))

            before = member()["heartbeat_ms"]
            await until(lambda: member()["heartbeat_ms"] - before > 400)
            assert member()["status"] == "ACTIVE" and peer.read("peer", "peer", 1) == ([], 0)
            stop.set()
            await asyncio.wait_for(old, 2)
            assert member()["status"] in {"EXPIRED", "LEFT"}
            ([(mid, page, epoch)], n) = peer.read("peer", "peer", 1)
            assert n == 1 and epoch == 2 and db.pending_count(s.run_id) == 0
        # A previously dispatched SQL write may now commit after lease loss.
        with ThreadPoolExecutor(1) as pool:
            assert await workers.process_page(s, db, mid, page, "peer", pool, epoch=epoch)
        assert db.stats(s.run_id)["pages"] == 1 and s.snapshot()["pages_pending"] == 0

    asyncio.run(asyncio.wait_for(test(), 12))


async def until(check, seconds=8):
    async with asyncio.timeout(seconds):
        while not (value := check()):
            await asyncio.sleep(0.015)
        return value


@pytest.mark.parametrize(
    "stage,sql,admitted,pending,pel",
    [
        ("received", 0, 1, 0, 1),
        ("before_sql", 0, 1, 0, 1),
        ("after_sql", 1, 1, 1, 1),
        ("partial_admit", 1, 2, 1, 1),
        ("after_admit", 1, 3, 1, 1),
        ("after_mark", 1, 3, 0, 1),
        ("after_finish", 1, 3, 0, 0),
    ],
)
def test_kill_parser_at_handoff(stores, tmp_path, stage, sql, admitted, pending, pel):
    s, db, lease = stores
    s.admit([SEED])
    s.seal()
    publish(s, lease, 1)
    s.client.set(s.prefix + ":fault:arm", stage)
    program = """
import asyncio,os,sys
from redis import Redis
from elasticcrawler.distributed.storage import Storage
from elasticcrawler.distributed.streams import Streams
from elasticcrawler.distributed.workers import parse_worker
with Storage() as db, Redis.from_url(os.environ["EC_REDIS_URL"],protocol=2) as redis:
    asyncio.run(parse_worker(Streams(redis,sys.argv[1]),db,"b"*64,
      automatic_recovery=True,node_id="victim",heartbeat_ms=40,member_ttl_ms=400,prefetch=1))
"""

    async def run():
        proc = subprocess.Popen([sys.executable, "-c", program, s.run_id])
        try:
            hit = json.loads(await until(lambda: s.client.get(s.prefix + ":fault:hit")))
            assert hit["stage"] == stage
            first = s.snapshot()
            assert first["admitted"] == admitted and first["pages_pending"] == pel
            counts = db.stats(s.run_id)
            assert (counts["pages"], counts["outbox_pending"]) == (sql, pending)
            proc.kill()
            assert proc.wait(timeout=5) != 0
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
        survivor = asyncio.create_task(
            workers.parse_worker(
                s,
                db,
                "b" * 64,
                automatic_recovery=True,
                node_id="survivor",
                prefetch=2,
                heartbeat_ms=50,
                member_ttl_ms=800,
            )
        )
        try:
            await until(lambda: s.snapshot()["succeeded"] == 1)
            assert s.advance(db.pending_count(s.run_id)) == "running"
            assert s.snapshot()["depth"] == 1
            publish(s, lease, 2)
            await until(lambda: s.advance(db.pending_count(s.run_id)) == "completed")
            await asyncio.wait_for(survivor, 3)
        finally:
            if not survivor.done():
                s.abort()
                await asyncio.wait_for(survivor, 3)
        db.set_status(s.run_id, "completed")
        final = s.snapshot()
        assert final["admitted"] == final["succeeded"] == 3
        assert final["pages_pending"] == final["outstanding"] == db.pending_count(s.run_id) == 0
        assert not s.client.exists(s.prefix + ":parser_deliveries")
        rows = [json.loads(v[b"event"]) for _, v in s.client.xrange(s.prefix + ":recovery_events")]
        claims = [r for r in rows if r["kind"] == "claim"]
        assert len(claims) == pel and all(r["from_session"] == hit["session"] for r in claims)
        assert len([r for r in rows if r["kind"] == "recovered"]) == pel
        db.export(s.run_id, tmp_path)
        pages = [json.loads(line) for line in (tmp_path / "pages.jsonl").read_text().splitlines()]
        edges = [json.loads(line) for line in (tmp_path / "edges.jsonl").read_text().splitlines()]
        assert len(pages) == len({p["canonical_url"] for p in pages}) == 3
        assert [
            (p["body_bytes"], p["body_sha256"]) for p in pages if p["canonical_url"] == SEED
        ] == [(len(HTML), hashlib.sha256(HTML).hexdigest())]
        assert {(row["source_url"], row["destination_url"]) for row in edges} == {
            (SEED, f"http://{HOST}/a"),
            (SEED, f"http://{HOST}/b"),
        }
        assert len(edges) == 2
        print(
            "P4_WINDOW "
            + json.dumps(
                dict(
                    stage=stage,
                    run_id=s.run_id,
                    victim=hit["session"],
                    original_mid=hit["mid"],
                    victim_exit=proc.returncode,
                    sql_pages_at_hit=sql,
                    pending_outbox_at_hit=pending,
                    admitted_at_hit=admitted,
                    pel_at_hit=pel,
                    claims=claims,
                    final_pages=3,
                    final_edges=2,
                    final_pending=0,
                )
            )
        )

    asyncio.run(run())
