-- Shared by the control script and fenced data-plane transitions.
local function cp_prefix(prefix) return string.gsub(prefix, ':?$', '') .. ':' end
local function server_ms()
    local t = redis.call('TIME')
    return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
local function cp_record(key, field)
    local raw = redis.call('HGET', key, field)
    if raw then return cjson.decode(raw) end
end
local function cp_valid_member(member, session, now)
    return member and member.session == session and member.expires_ms > now and
        (member.status == 'ACTIVE' or (member.status == 'DRAINING' and member.drain_until_ms > now))
end
local function authorized(prefix,node,session,partition,token,reading)
    prefix = cp_prefix(prefix)
    local now = server_ms()
    local member = cp_record(prefix..'members', node)
    if redis.call('HGET',prefix..'meta','status') ~= 'running' or
        not cp_valid_member(member,session,now) then return false end
    local lease = cp_record(prefix..'leases',partition)
    if not lease or lease.node ~= node or lease.session ~= session or
        tostring(lease.token) ~= tostring(token) or lease.expires_ms <= now then return false end
    if reading then
        return member.status == 'ACTIVE' and redis.call('HGET',prefix..'desired',partition) == node
    end
    return true
end
local function cp_event(prefix, kind, now, extra)
    extra.kind = kind
    extra.at_ms = now
    redis.call('XADD',prefix..'ownership_events','*','event',cjson.encode(extra))
end
local function denied(prefix,node,session,partition,token,action)
    prefix = cp_prefix(prefix)
    redis.call('HINCRBY',prefix..'ownership_counters','rejected_'..action,1)
    cp_event(prefix,'denied',server_ms(),{node=node,session=session,partition=tonumber(partition),token=tonumber(token),operation=action})
end
