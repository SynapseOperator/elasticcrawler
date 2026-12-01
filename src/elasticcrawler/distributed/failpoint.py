"""One-shot, run-scoped synchronization between opted-in experiments and workers."""

import asyncio

from .streams import Streams

HIT = """
if redis.call('GET',KEYS[1])~=ARGV[1] then return false end
local t=redis.call('TIME')
local record=cjson.encode({stage=ARGV[1],session=ARGV[2],task_id=ARGV[3],mid=ARGV[4],
    at_ms=t[1]*1000+math.floor(t[2]/1000)})
redis.call('DEL',KEYS[1])
redis.call('SET',KEYS[2],record)
return record
"""


async def checkpoint(streams: Streams, stage: str, session: str, task_id: str, mid: str) -> None:
    key = streams.prefix + ":fault:hit"
    marker = streams.client.eval(
        HIT, 2, streams.prefix + ":fault:arm", key, stage, session, task_id, mid
    )
    if marker:
        while streams.client.get(key) == marker and streams.status() == "running":
            await asyncio.sleep(0.025)
