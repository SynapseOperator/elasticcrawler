-- Sessions are single-use. Keep exited records to reject late registration and renewals.
local prefix=KEYS[1]..':'
if redis.call('HGET',prefix..'meta','automatic_recovery')~='1' then
    return redis.error_reply('automatic recovery is disabled for this run')
end
local op,node,session=ARGV[1],ARGV[2],ARGV[3]
local sessions,nodes=prefix..'parser_sessions',prefix..'parser_nodes'
local pages,bindings=prefix..'pages',prefix..'parser_deliveries'
local now=server_ms()
local function save(member,status)
    member.status=status
    redis.call('HSET',sessions,member.session,cjson.encode(member))
end
local function active(id)
    local m=cp_record(sessions,id)
    if m and (m.status=='ACTIVE' or m.status=='DRAINING') and not parser_live(m,now) then
        save(m,'EXPIRED')
        parser_event(prefix,'expired',{session=id,node=m.node,expires_ms=m.expires_ms})
    end
    return m
end
if op=='expire' then
    -- At most one current session for each stable node name.
    for _,id in ipairs(redis.call('HVALS',nodes)) do active(id) end
    return 1
end
local m=active(session)
local running=redis.call('HGET',prefix..'meta','status')=='running'
if op=='register' then
    if not running then return 0 end
    if m then return m.node==node and m.status=='ACTIVE' and 1 or 0 end
    local old=redis.call('HGET',nodes,node)
    if old and parser_live(active(old),now) then return 0 end
    local ttl=tonumber(ARGV[4])
    assert(ttl and ttl>0,'invalid session lifetime')
    save({role='parser',node=node,session=session,registered_ms=now,heartbeat_ms=now,
        expires_ms=now+ttl,ttl_ms=ttl},'ACTIVE')
    redis.call('HSET',nodes,node,session)
    parser_event(prefix,'registered',{session=session,node=node})
    return 1
end
if not m or m.node~=node or not parser_live(m,now) then return 0 end
if op=='leave' then
    save(m,'LEFT')
    parser_event(prefix,'left',{session=session,node=node})
    return 1
end
if not running then return 0 end
if op=='heartbeat' then
    m.heartbeat_ms=now
    m.expires_ms=now+m.ttl_ms
    save(m,m.status)
    return 1
elseif op=='drain' then
    if m.status=='ACTIVE' then
        m.drain_until_ms=now+tonumber(ARGV[4])
        save(m,'DRAINING')
        parser_event(prefix,'draining',{session=session,node=node})
    end
    return 1
end
assert(op=='read','unknown parser operation')
if m.status~='ACTIVE' then return 0 end
local limit,cursor=tonumber(ARGV[4]),ARGV[5]
assert(limit and limit>=1 and limit<=4096,'invalid parser prefetch')
local depth=redis.call('HGET',prefix..'meta','depth')
local kind=redis.call('TYPE',bindings).ok
assert(kind=='none' or kind=='hash','invalid parser delivery registry')
local batch={}
local function task_of(row)
    local fields={}
    for i=1,#row[2],2 do fields[row[2][i]]=row[2][i+1] end
    local id=fields.task_id
    assert(fields.run_id==ARGV[7] and fields.depth==depth and
        redis.call('HGET',prefix..'states',id)=='P:'..depth..':'..fields.partition..':'..row[1],
        'invalid pending Pages task or active layer')
    return id
end
local function fresh()
    if #batch>=limit then return end
    local reply=redis.call('XREADGROUP','GROUP','parsers',session,'COUNT',limit-#batch,'STREAMS',pages,'>')
    if not reply then return end
    for _,row in ipairs(reply[1][2]) do
        task_of(row)
        redis.call('HSET',bindings,row[1],session..'|1')
        batch[#batch+1]={row[1],row[2],1}
    end
end
-- Callers may scan only when their previous batch is complete. A healthy own
-- PEL entry then means the reply was lost or the prior attempt was interrupted.
if ARGV[6]=='fresh' then
    fresh()
    if #batch>0 then return {cursor,batch,0} end
end
local reclaimed=0
if cursor~='' and #batch<limit then
    local pending=redis.call('XPENDING',pages,'parsers',cursor,'+',math.max(limit,32))
    cursor='-'
    for index,entry in ipairs(pending) do
        local mid,old=entry[1],entry[2]
        local binding=redis.call('HGET',bindings,mid)
        assert(binding==old..'|'..entry[4],'Pages PEL and delivery binding disagree')
        if old==session or not parser_live(active(old),now) then
            local source=redis.call('XRANGE',pages,mid,mid)
            assert(#source==1,'pending Pages body missing')
            local task=task_of(source[1])
            local rows=redis.call('XCLAIM',pages,'parsers',session,0,mid)
            local epoch=entry[4]+1
            redis.call('HSET',bindings,mid,session..'|'..epoch)
            redis.call('HSET',prefix..'recovered_pages',task,old)
            parser_event(prefix,'claim',{node=node,session=session,from_session=old,task_id=task,
                mid=mid,stream=pages,epoch=epoch})
            batch[#batch+1]={mid,rows[1][2],epoch}
            reclaimed=reclaimed+1
        end
        if #batch>=limit or index==math.max(limit,32) then
            cursor='('..mid
            break
        end
    end
end
if ARGV[6]~='fresh' then fresh() end
return {cursor,batch,reclaimed}
