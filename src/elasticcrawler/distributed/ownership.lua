-- Redis TIME is the time source for authority. A session identifier is never reused.
local prefix = cp_prefix(KEYS[1])
local op, now = ARGV[1], server_ms()
local ctl, members, desired = prefix..'control', prefix..'members', prefix..'desired'
local leases, tokens = prefix..'leases', prefix..'lease_tokens'
local counters, handoffs = prefix..'ownership_counters', prefix..'handoffs'
local running = redis.call('HGET', prefix..'meta','status') == 'running'
local function readnum(key, field) return tonumber(redis.call('HGET',key,field) or '0') end
local function save(key, field, row) redis.call('HSET',key,field,cjson.encode(row)) end
local function event(kind, extra)
    cp_event(prefix,kind,now,extra)
    redis.call('HINCRBY',counters,kind,1)
end
if op == 'setup' then
    if redis.call('HGET',ctl,'config') then
        if redis.call('HGET',ctl,'config') ~= ARGV[2] then return redis.error_reply('immutable control config') end
        return 0
    end
    if not running then return redis.error_reply('unknown or closed run') end
    if redis.call('HGET',prefix..'meta','partition_count') ~= tostring(cjson.decode(ARGV[2]).partition_count) then
        return redis.error_reply('partition count differs from run')
    end
    redis.call('HSET',ctl,'config',ARGV[2],'version',0,'assigned_version',-1,'generation',0)
    return 1
end
local config = cp_record(ctl,'config')
if not config then return redis.error_reply('partition control is not initialized') end
local generation = readnum(ctl,'generation')
local function member_change(kind,row)
    save(members,row.node,row)
    redis.call('HINCRBY',ctl,'version',1)
    event(kind,{node=row.node,session=row.session})
end
local function expire(member)
    if member and (member.status=='ACTIVE' or member.status=='DRAINING') and member.expires_ms <= now then
        member.status='EXPIRED'
        member_change('expired',member)
    end
end
-- Detect membership expiry again on the CAS write. A snapshot may already be stale
-- even if no registration or heartbeat has been received since it was computed.
local function active_nodes()
    local active={}
    for _,raw in ipairs(redis.call('HVALS',members)) do
        local member=cjson.decode(raw)
        expire(member)
        if member.status=='ACTIVE' then table.insert(active,member.node) end
    end
    table.sort(active)
    return active
end
if op=='members' then
    local active=active_nodes()
    return {readnum(ctl,'version'),generation,readnum(ctl,'assigned_version'),active}
end
if op=='assign' then
    if not running then return -1 end
    local active=active_nodes()
    if readnum(ctl,'version')~=tonumber(ARGV[2]) or generation~=tonumber(ARGV[3]) then return -1 end
    if readnum(ctl,'assigned_version')==tonumber(ARGV[2]) then return generation end
    local target=cjson.decode(ARGV[4])
    local eligible={}
    for _,name in ipairs(active) do eligible[name]=true end
    for p=0,config.partition_count-1 do
        local owner=target[tostring(p)]
        if (owner and not eligible[owner]) or (not owner and #active>0) then
            return redis.error_reply('incomplete or ineligible assignment')
        end
    end
    generation=redis.call('HINCRBY',ctl,'generation',1)
    for p=0,config.partition_count-1 do
        local field=tostring(p)
        local old=redis.call('HGET',desired,field)
        local new=target[field]
        if (old or '')~=(new or '') then
            local lease=cp_record(leases,field)
            if lease and lease.node~=new and lease.expires_ms>now then
                lease.drain_until_ms=math.min(lease.drain_until_ms or (now+config.drain_ms),now+config.drain_ms)
                lease.expires_ms=math.min(lease.expires_ms,lease.drain_until_ms)
                save(leases,field,lease)
            elseif lease and lease.node==new and lease.expires_ms>now then
                lease.drain_until_ms=nil
                save(leases,field,lease)
            end
            if new then redis.call('HSET',desired,field,new) else redis.call('HDEL',desired,field) end
            local handoff={partition=p,from_node=old or '',to_node=new or '',generation=generation,
                created_ms=now}
            if old and old~='' and new then
                if lease and lease.node==new and lease.expires_ms>now then
                    redis.call('HDEL',handoffs,field)
                else
                    save(handoffs,field,handoff)
                end
                event('plan',handoff)
            else
                redis.call('HDEL',handoffs,field)
            end
        end
    end
    redis.call('HSET',ctl,'assigned_version',ARGV[2])
    event('assignment',{generation=generation,nodes=active,version=tonumber(ARGV[2])})
    return generation
end
local node,session=ARGV[2],ARGV[3]
local member=node and cp_record(members,node)
if op=='register' then
    if not running then return 0 end
    expire(member)
    if redis.call('HEXISTS',prefix..'sessions',session)==1 then
        return member and member.session==session and member.status=='ACTIVE' and 1 or 0
    end
    if member and (member.status=='ACTIVE' or member.status=='DRAINING') then return 0 end
    member={node=node,session=session,status='ACTIVE',registered_ms=now,heartbeat_ms=now,
        expires_ms=now+config.member_ttl_ms}
    redis.call('HSET',prefix..'sessions',session,node)
    member_change('registered',member)
    return 1
end
if op=='heartbeat' then
    if not running or not cp_valid_member(member,session,now) then return 0 end
    member.heartbeat_ms=now
    member.expires_ms=now+config.member_ttl_ms
    if member.status=='DRAINING' then member.expires_ms=math.min(member.expires_ms,member.drain_until_ms) end
    save(members,node,member)
    redis.call('HINCRBY',counters,'heartbeat',1)
    return 1
end
if op=='drain' then
    if not cp_valid_member(member,session,now) then return 0 end
    if member.status=='DRAINING' then return 1 end
    member.status='DRAINING'
    member.drain_until_ms=now+config.drain_ms
    member.expires_ms=math.min(member.expires_ms,member.drain_until_ms)
    member_change('draining',member)
    return 1
end
if op=='leave' then
    if not member or member.session~=session then return 0 end
    if member.status=='LEFT' then return 1 end
    if member.status=='EXPIRED' or member.expires_ms<=now then expire(member); return 0 end
    member.status='LEFT'
    member.expires_ms=now
    member_change('left',member)
    return 1
end
local function acquire(p)
    local want=redis.call('HGET',desired,p)
    if not running or not cp_valid_member(member,session,now) or member.status~='ACTIVE' or want~=node then return nil end
    local lease=cp_record(leases,p)
    if lease and lease.expires_ms>now then
        if lease.node==node and lease.session==session then return lease.token end
        return nil
    end
    local previous=redis.call('HGET',prefix..'last_owner',p)
    local token=redis.call('HINCRBY',tokens,p,1)
    lease={partition=tonumber(p),node=node,session=session,token=token,generation=generation,expires_ms=now+config.lease_ttl_ms}
    save(leases,p,lease)
    redis.call('HSET',prefix..'last_owner',p,node)
    event('acquired',lease)
    local handoff=cp_record(handoffs,p)
    if handoff and handoff.to_node==node then
        handoff.wait_ms=now-handoff.created_ms
        handoff.token=token
        if previous and previous~=node then
            handoff.from_node=previous
            event('moved',handoff)
        end
        redis.call('HDEL',handoffs,p)
    end
    return token
end
local function renew(p,token)
    if not running or not cp_valid_member(member,session,now) then return false end
    local lease=cp_record(leases,p)
    if not lease or lease.session~=session or lease.node~=node or lease.token~=token or lease.expires_ms<=now then return false end
    lease.expires_ms=math.min(now+config.lease_ttl_ms,lease.drain_until_ms or math.huge,member.drain_until_ms or math.huge)
    save(leases,p,lease)
    redis.call('HINCRBY',counters,'renewed',1)
    return true
end
if op=='sync' then
    local held=cjson.decode(ARGV[4])
    local expected,live={},{}
    for i=0,config.partition_count-1 do
        local p=tostring(i)
        local want=running and cp_valid_member(member,session,now) and member.status=='ACTIVE' and redis.call('HGET',desired,p)==node
        if want then table.insert(expected,i) end
        if held[p] and renew(p,held[p]) then live[p]=held[p]
        else
            if held[p] then denied(prefix,node,session,p,held[p],'renew') end
            if want then
                live[p]=acquire(p)
                if not live[p] then redis.call('HINCRBY',counters,'acquire_failed',1) end
            end
        end
    end
    return cjson.encode({generation=generation,desired=expected,leases=live})
end
local p=ARGV[4]
if not p or not tonumber(p) or tonumber(p)<0 or tonumber(p)>=config.partition_count then return redis.error_reply('invalid partition') end
local token=tonumber(ARGV[5])
if op=='acquire' then
    local granted=acquire(p)
    if not granted then redis.call('HINCRBY',counters,'acquire_failed',1) end
    return granted or 0
end
if op=='renew' then
    if renew(p,token) then return 1 end
    denied(prefix,node,session,p,token,'renew')
    return 0
end
if op=='validate' then
    if authorized(prefix,node,session,p,token,ARGV[6]=='1') then return 1 end
    denied(prefix,node,session,p,token,'validate')
    return 0
end
if op=='release' then
    local lease=cp_record(leases,p)
    if lease and lease.node==node and lease.session==session and lease.token==token and lease.expires_ms>now then
        redis.call('HDEL',leases,p)
        event('released',{partition=tonumber(p),node=node,session=session,token=token,generation=generation})
        return 1
    end
    denied(prefix,node,session,p,token,'release')
    return 0
end
return redis.error_reply('unknown ownership operation')
