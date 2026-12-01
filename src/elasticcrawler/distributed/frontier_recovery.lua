-- Each invocation visits a bounded page of current-layer PEL entries on a
-- few leased partitions. The cursor advances past healthy, locally busy IDs.
local prefix = KEYS[1]..':'
local meta = prefix..'meta'
if redis.call('HGET',meta,'automatic_recovery') ~= '1' then
    return redis.error_reply('automatic recovery is disabled for this run')
end
if ARGV[1]=='watermark' then
    local event={kind=ARGV[2],role='fetcher',session=ARGV[3],node=ARGV[4],
        backlog=tonumber(ARGV[5]),in_flight=tonumber(ARGV[6]),at_ms=server_ms()}
    return redis.call('XADD',prefix..'recovery_events','*','event',cjson.encode(event))
end
local depth = redis.call('HGET',meta,'depth')
local node, session, limit = ARGV[2], ARGV[3], tonumber(ARGV[4])
local busy, grants = cjson.decode(ARGV[5]), cjson.decode(ARGV[6])
local bindings, events, marked = prefix..'delivery_epochs', prefix..'recovery_events', prefix..'recovered_frontier'
local function check_type(key,wanted)
    local actual=redis.call('TYPE',key).ok
    if actual~='none' and actual~=wanted then error('unexpected type for '..key) end
end
check_type(bindings,'hash')
check_type(events,'stream')
check_type(marked,'hash')
local result={}
for _,grant in ipairs(grants) do
    local p,token = tostring(grant[1]),tostring(grant[2])
    local stream = prefix..'frontier:'..p..':'..depth
    if authorized(prefix,node,session,p,token,true) and redis.call('EXISTS',stream)==1 then
        local start = grant[3]==depth and grant[4] or '-'
        local entries = redis.call('XPENDING',stream,'fetchers',start,'+',32)
        local next_cursor, records = '-', {}
        for index,entry in ipairs(entries) do
            local mid,old = entry[1],entry[2]
            local location = depth..':'..p..':'..mid
            if not busy[location] then
                local binding = redis.call('HGET',bindings,location)
                local old_token,old_session
                if binding then old_token,old_session=string.match(binding,'^(%d+):(.+)$') end
                if old_session~=old then error('PEL owner disagrees with Frontier delivery binding') end
                -- Only this lease can be active for the partition. A different
                -- grant has lost authority. For our own live grant, the single
                -- scheduler excludes every locally scheduled entry above.
                if tonumber(old_token)>tonumber(token) or (old_token==token and old_session~=session) then
                    error('conflicting partition token in pending delivery')
                end
                local original = redis.call('XRANGE',stream,mid,mid)
                if #original~=1 then error('pending Frontier entry is missing') end
                local fields = original[1][2]
                local id
                for i=1,#fields,2 do if fields[i]=='task_id' then id=fields[i+1] end end
                if not id or redis.call('HGET',prefix..'states',id)~='F:'..location then
                    error('pending Frontier entry disagrees with task stage')
                end
                redis.call('XCLAIM',stream,'fetchers',session,0,mid)
                redis.call('HSET',bindings,location,token..':'..session)
                redis.call('HSET',marked,id,1)
                local event={kind='claim',role='fetcher',at_ms=server_ms(),task_id=id,
                    from_session=old,session=session,node=node,mid=mid,stream=stream,
                    depth=tonumber(depth),partition=tonumber(p),old_token=tonumber(old_token),
                    token=tonumber(token)}
                redis.call('XADD',events,'*','event',cjson.encode(event))
                records[#records+1]=original[1]
                limit=limit-1
            end
            if index<#entries or #entries==32 then next_cursor='('..mid else next_cursor='-' end
            if limit==0 then break end
        end
        result[#result+1]={p,depth,next_cursor,records}
        if limit==0 then break end
    end
end
return result
