"""One-shot, run-scoped synchronization between opted-in experiments and workers."""

import asyncio

from .contracts import Page
from .streams import Streams

HIT = """
if redis.call('GET',KEYS[1])~=ARGV[1] then return false end
local t=redis.call('TIME')
local record=cjson.encode({stage=ARGV[1],session=ARGV[2],task_id=ARGV[3],mid=ARGV[4],
    at_ms=t[1]*1000+math.floor(t[2]/1000)})
if #ARGV>4 then redis.call('HSET',KEYS[3],unpack(ARGV,5)) end
redis.call('DEL',KEYS[1])
redis.call('SET',KEYS[2],record)
return record
"""


async def checkpoint(
    streams: Streams,
    stage: str,
    session: str,
    task_id: str,
    mid: str,
    *,
    capture: Page | None = None,
) -> None:
    key = streams.prefix + ":fault:hit"
    # The P7.1 experiment retains the single winning response with its original grant.
    fields = [item for pair in capture.encode().items() for item in pair] if capture else []
    marker = streams.client.eval(
        HIT,
        3,
        streams.prefix + ":fault:arm",
        key,
        streams.prefix + ":fault:response",
        stage,
        session,
        task_id,
        mid,
        *fields,
    )
    if marker:
        while streams.client.get(key) == marker and streams.status() == "running":
            await asyncio.sleep(0.025)
