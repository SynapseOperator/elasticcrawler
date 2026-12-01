"""Inspect one fault trial using Redis time and independently compare recovered delivery IDs."""

import json
from pathlib import Path

# Called only by the experiment observer, on the selected run and current BFS depth.
PROBE = """
local base=KEYS[1]..':'
local function fields(flat)
    local m={}
    for i=1,#flat,2 do m[flat[i]]=flat[i+1] end
    return m
end
local clock=redis.call('TIME')
local m=fields(redis.call('HGETALL',base..'meta'))
local out={at_ms=tonumber(clock[1])*1000+math.floor(tonumber(clock[2])/1000),
    succeeded=tonumber(m.succeeded),outstanding=tonumber(m.outstanding),depth=tonumber(m.depth),
    status=m.status,admitted=tonumber(m.admitted),members={},frontier_lag=0,frontier_pel=0,
    pages_lag=0,pages_pel=0,held={},generation=tonumber(redis.call('HGET',base..'control','generation'))}
local session=ARGV[1]
for _,k in ipairs({'members','parser_sessions'}) do
    for _,raw in ipairs(redis.call('HVALS',base..k)) do
        local row=cjson.decode(raw)
        if row.status=='ACTIVE' and row.expires_ms>out.at_ms then out.members[row.session]=row.node end
    end
end
for p=-1,63 do
    local ispage=p==-1
    local stream=ispage and base..'pages' or base..'frontier:'..p..':'..m.depth
    if redis.call('EXISTS',stream)==1 then
        local cg=ispage and 'parsers' or 'fetchers'
        local role=ispage and 'pages' or 'frontier'
        for _,raw in ipairs(redis.call('XINFO','GROUPS',stream)) do
            local group=fields(raw)
            if group.name==cg then
                out[role..'_pel']=out[role..'_pel']+group.pending
                out[role..'_lag']=out[role..'_lag']+(group.lag or 0)
                if session~='' and group.pending>0 then
                    for _,row in ipairs(redis.call('XPENDING',stream,cg,'-','+',512,session)) do
                        local mid=row[1]
                        local entry=redis.call('XRANGE',stream,mid,mid)
                        local task=fields(entry[1][2])
                        table.insert(out.held,{mid=mid,task_id=task.task_id,url=task.canonical_url,
                            partition=tonumber(task.partition),stream=stream,deliveries=row[4]})
                    end
                end
            end
        end
    end
end
local hit=redis.call('GET',base..'fault:hit')
if hit then out.hit=cjson.decode(hit) end
if session~='' then
    out.leases={}
    for _,raw in ipairs(redis.call('HVALS',base..'leases')) do
        local row=cjson.decode(raw)
        if row.session==session then out.leases[tostring(row.partition)]=row end
    end
end
return cjson.encode(out)
"""


def save(path: Path, value) -> None:
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def recovery_report(faults, recovery, ownership, samples):
    """Only count original PEL entries recovered and completed by an identified successor."""
    result = []
    for fault in faults:
        if not fault.get("held"):
            continue
        at, old = fault["at_ms"], fault["session"]
        claims = []
        done = []
        grant_times = []
        for entry in fault["held"]:
            matched = [
                event
                for event in recovery
                if event.get("task_id") == entry["task_id"]
                and event.get("mid") == entry["mid"]
                and event.get("stream") == entry["stream"]
                and event.get("role") == fault["role"]
                and (fault["role"] != "fetcher" or event.get("partition") == entry["partition"])
                and event["at_ms"] >= at
            ]
            claim = next(
                (e for e in matched if e["kind"] == "claim" and e["from_session"] == old), None
            )
            finish = next((e for e in matched if e["kind"] == "recovered"), None)
            if (
                not claim
                or not finish
                or claim["session"] == old
                or claim["session"] != finish["session"]
                or claim["node"] != finish["node"]
                or finish["at_ms"] < claim["at_ms"]
            ):
                raise ValueError(f"unproven recovery of {entry['task_id']}: {matched}")
            if fault["role"] == "fetcher":
                previous = fault["leases"][str(entry["partition"])]
                grant = next(
                    (
                        e
                        for e in ownership
                        if e["kind"] == "acquired"
                        and e["partition"] == claim["partition"]
                        and e["token"] == claim["token"]
                        and e["session"] == claim["session"]
                        and e["node"] == claim["node"]
                        and at <= e["at_ms"] <= claim["at_ms"]
                    ),
                    None,
                )
                if (
                    not grant
                    or previous["token"] != claim["old_token"]
                    or not claim["old_token"] < claim["token"] == finish["token"]
                ):
                    raise ValueError(f"unproven grant for {entry['task_id']}")
                grant_times.append(grant["at_ms"])
            else:
                # The Parser's claim itself establishes delivery authority.
                if finish["from_session"] != old or claim["epoch"] < 2:
                    raise ValueError(f"unproven Parser reassignment for {entry['task_id']}")
                grant_times.append(claim["at_ms"])
            claims.append(claim)
            done.append(finish)
        death = [
            e["at_ms"]
            for e in ownership + recovery
            if e.get("session") == old and e["kind"] in {"expired", "parser_expired"}
        ]
        first = min(c["at_ms"] for c in claims)
        last = max(e["at_ms"] for e in done)

        def rate(start, end):
            window = [s for s in samples if start <= s["at_ms"] <= end]
            if len(window) < 2 or window[-1]["at_ms"] - window[0]["at_ms"] < 1000:
                return None
            return (
                (window[-1]["succeeded"] - window[0]["succeeded"])
                * 1000
                / (window[-1]["at_ms"] - window[0]["at_ms"])
            )

        result.append(
            dict(
                role=fault["role"],
                session=old,
                at_ms=at,
                recoveries=len(done),
                successors=sorted({c["session"] for c in claims}),
                first_claim_ms=first - at,
                detection_ms=min(death) - at if death else None,
                takeover_ms=min(grant_times) - at,
                first_recovery_ms=min(e["at_ms"] for e in done) - at,
                drain_ms=last - at,
                before_pages_s=rate(at - 5000, at),
                during_pages_s=rate(at, last),
                after_pages_s=rate(last, last + 5000),
                claims=claims,
                completions=done,
            )
        )
    return result
