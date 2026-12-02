"""Exercise the binary post-HTTP gate and external stale-grant probe against a live Redis PEL."""

import asyncio
import hashlib
import json
import os
import subprocess
import sys
import uuid
from dataclasses import replace

from redis import Redis

from elasticcrawler.distributed.contracts import Page
from elasticcrawler.distributed.failpoint import checkpoint
from elasticcrawler.distributed.frontier_recovery import FrontierRecovery
from elasticcrawler.distributed.ownership import Ownership
from elasticcrawler.distributed.ring import host_partition
from elasticcrawler.distributed.streams import Streams
from elasticcrawler.fetch import FetchResult


def test_original_captured_response_cannot_ack_successor_delivery():
    host = "site-001.sim"
    part = host_partition(host)
    run = "s71-test-" + uuid.uuid4().hex
    with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as client:
        st = Streams(client, run)
        st.init("test", allowed_hosts=[host], partition_count=64, automatic_recovery=True)
        ctrl = Ownership(st)
        ctrl.setup()
        assert ctrl.register("A", "old")
        ctrl.coordinate()
        token = ctrl.acquire(part, "A", "old")
        url = f"http://{host}/p/0"
        st.admit([url])
        ((mid, task),) = st.read_owned("A", "old", {part: token})
        body = b"<html>\x00\xfe</html>"
        captured = replace(
            Page.from_fetch(task, FetchResult(url, url, 200, "text/html", body, 1, 0.01), "old"),
            frontier_id=mid,
            owner_node="A",
            fetch_session="old",
            fencing_token=token,
        )
        stage = "fetch_fetched_capture"
        client.set(st.prefix + ":fault:arm", stage)

        async def capture_once():
            async with asyncio.timeout(3):
                suspended = asyncio.create_task(
                    checkpoint(st, stage, "old", task.task_id, mid, capture=captured)
                )
                while not client.get(st.prefix + ":fault:hit"):
                    await asyncio.sleep(0.01)
                assert Page.decode(client.hgetall(st.prefix + ":fault:response"), run) == captured
                client.delete(st.prefix + ":fault:hit")
                await suspended

        asyncio.run(capture_once())
        assert ctrl.release(part, "A", "old", token)
        assert ctrl.leave("A", "old") and ctrl.register("B", "new")
        ctrl.coordinate()
        newer = ctrl.acquire(part, "B", "new")
        assert newer > token
        assert FrontierRecovery(st, "B", "new").scan({part: newer}, 1, set()) == [(mid, task)]
        report = json.loads(
            subprocess.check_output(
                [sys.executable, "scripts/p71_fault_probe.py", run, task.task_id, mid, "old"],
                env={**os.environ, "EC_RUN_ID": run},
                timeout=10,
                text=True,
            )
        )
        assert report["body_sha256"] == hashlib.sha256(body).hexdigest()
        assert [e["operation"] for e in report["denied"]] == ["read", "renew", "publish"]
        assert client.xlen(st.pages) == 0 and st.pending_owned(part, "new") == 1
