local function parser_event(prefix, kind, record)
    record.kind,record.role,record.at_ms=kind,'parser',server_ms()
    redis.call('XADD',prefix..'recovery_events','*','event',cjson.encode(record))
end
local function parser_live(member,now)
    return member and member.expires_ms>now and (member.status=='ACTIVE' or
        (member.status=='DRAINING' and member.drain_until_ms>now))
end
local function parser_grant(prefix,session,epoch,mid)
    if not session or not epoch or not mid then return false end
    local member=cp_record(prefix..'parser_sessions',session)
    if not parser_live(member,server_ms()) or
        redis.call('HGET',prefix..'parser_deliveries',mid)~=session..'|'..epoch then return false end
    local pel=redis.call('XPENDING',prefix..'pages','parsers',mid,mid,1)
    return #pel==1 and pel[1][2]==session
end
