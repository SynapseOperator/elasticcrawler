"""Invoke the public Worker APIs with the original captured delivery in a trial container."""

import hashlib
import json
import os
import sys

from redis import Redis

from elasticcrawler.distributed.contracts import Page
from elasticcrawler.distributed.ownership import Ownership
from elasticcrawler.distributed.streams import LeaseLost, Streams


def main():
    run, expected_task, expected_mid, expected_session = sys.argv[1:]
    if run != os.environ["EC_RUN_ID"]:
        raise ValueError("probe run does not match container")
    with Redis.from_url(os.environ["EC_REDIS_URL"], protocol=2) as client:
        st = Streams(client, run)
        page = Page.decode(client.hgetall(st.prefix + ":fault:response"), run)
        if (page.task_id, page.frontier_id, page.fetch_session) != (
            expected_task,
            expected_mid,
            expected_session,
        ):
            raise ValueError("captured response has a different original delivery")
        node, session, p, token = (
            page.owner_node,
            page.fetch_session,
            page.partition,
            page.fencing_token,
        )
        member = Ownership(st)
        if st.status() != "running":
            raise ValueError("probe requires a running crawl")
        key = st.prefix + ":ownership_events"
        start = client.xrevrange(key, count=1)[0][0].decode()
        read = st.read_owned(node, session, {p: token}, 1)
        renew = member.renew(p, node, session, token)
        try:
            st.publish_owned(page.frontier_id, page, node, session, token)
        except LeaseLost as err:
            refusal = str(err)
        else:
            raise AssertionError("stale publication returned without Redis fencing refusal")
        denied = []
        for mid, fields in client.xrange(key, min="(" + start):
            event = json.loads(fields[b"event"])
            if (
                event["kind"] == "denied"
                and event["session"] == session
                and event["partition"] == p
            ):
                denied.append(dict(event_id=mid.decode(), **event))
        if read or renew or [e["operation"] for e in denied] != ["read", "renew", "publish"]:
            raise AssertionError(f"missing server-side fencing evidence: {denied}")
        print(
            json.dumps(
                dict(
                    task_id=page.task_id,
                    stream=page.frontier_stream,
                    mid=page.frontier_id,
                    session=session,
                    partition=p,
                    original_token=token,
                    body_bytes=len(page.body),
                    body_sha256=hashlib.sha256(page.body).hexdigest(),
                    refused=refusal,
                    denied=denied,
                    ack_path="Frontier ACK is inside the refused atomic publication",
                )
            )
        )


if __name__ == "__main__":
    main()
