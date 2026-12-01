"""Fixed-store recovery barriers, orphan diagnosis and restartable closure."""

import os
import uuid

import pytest
from redis import Redis, ResponseError

from elasticcrawler.distributed.contracts import task_id
from elasticcrawler.distributed.controller import digest, inspect_outbox, wait_run
from elasticcrawler.distributed.storage import Storage
from elasticcrawler.distributed.streams import Streams


@pytest.fixture
def stores():
    run = "p4-close-" + uuid.uuid4().hex
    with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as redis, Storage() as db:
        db.migrate()
        streams = Streams(redis, run)
        config = {"automatic_recovery": True, "partition_count": 64, "member_ttl_ms": 1000}
        db.create_run(run, [], config, digest(config), "test")
        streams.init(
            digest(config),
            allowed_hosts=["site-001.sim"],
            partition_count=64,
            automatic_recovery=True,
        )
        db.set_status(run, "running")
        yield streams, db


def test_each_incomplete_delivery_blocks_final_layer(stores, tmp_path):
    streams, db = stores
    streams.seal()
    for suffix in ("delivery_epochs", "parser_deliveries", "recovered_pages", "recovered_frontier"):
        key = streams.prefix + ":" + suffix
        streams.client.hset(key, "fixture", "pending")
        assert streams.advance(0) == "running"
        streams.client.hdel(key, "fixture")
    assert streams.advance(1) == "running"
    assert streams.advance(0) == "completed"
    assert db.get_run(streams.run_id)["status"] == "running"
    # Crash window after Redis closure, before the previous coordinator committed SQL.
    assert wait_run(db, streams, streams.run_id, tmp_path, 0.01) == "completed"
    assert db.get_run(streams.run_id)["status"] == "completed"
    with pytest.raises(ResponseError, match="closed"):
        streams.admit(["http://site-001.sim/p/0"])


def test_unpublished_orphan_keeps_evidence_and_fails_run(stores):
    streams, db = stores
    url = "http://site-001.sim/p/0"
    tid = task_id(streams.run_id, url)
    streams.admit([url])
    streams.seal()
    with db.pool.connection() as conn:
        conn.execute(
            "INSERT INTO ec.outbox(run_id,task_id,canonical_url,depth,failed) VALUES (%s,%s,%s,0,false)",
            (streams.run_id, tid, url),
        )
    with pytest.raises(RuntimeError, match="no recoverable Pages delivery"):
        inspect_outbox(db, streams, "", 0)
    assert db.pending_count(streams.run_id) == 1
    assert streams.client.hget(streams.prefix + ":diagnostics", "orphan_outbox") == tid.encode()
    assert db.get_run(streams.run_id)["status"] == streams.status() == "error"
