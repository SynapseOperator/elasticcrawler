-- P7 bounded, read-only sample for the active BFS layer and the shared Pages group.
local base = KEYS[1] .. ':'
local clk = redis.call('TIME')
local row = {at_ms=clk[1]*1000+math.floor(clk[2]/1000), members={}}
for _, k in ipairs({'succeeded','outstanding','depth','admitted'}) do
    row[k] = tonumber(redis.call('HGET',base..'meta',k))
end
row.status = redis.call('HGET',base..'meta','status')
row.generation = tonumber(redis.call('HGET',base..'control','generation'))
for _, k in ipairs({'members','parser_sessions'}) do
    for _, raw in ipairs(redis.call('HVALS',base..k)) do
        local member = cjson.decode(raw)
        if member.status == 'ACTIVE' and member.expires_ms > row.at_ms then
            row.members[member.session] = member.node
        end
    end
end
local function add(stream, group, role)
    if redis.call('EXISTS',stream)==0 then return end
    for _, raw in ipairs(redis.call('XINFO','GROUPS',stream)) do
        local g = {}
        for j=1,#raw,2 do g[raw[j]]=raw[j+1] end
        if g.name==group then
            row[role..'_pel']=row[role..'_pel']+g.pending
            local lag = role..'_lag'
            if g.lag==false or g.lag==nil or row[lag]==cjson.null then
                row[lag]=cjson.null
            else
                row[lag]=row[lag]+g.lag
            end
        end
    end
end
row.pages_pel, row.pages_lag, row.frontier_pel, row.frontier_lag = 0,0,0,0
add(base..'pages','parsers','pages')
for p=0,63 do add(base..'frontier:'..p..':'..row.depth,'fetchers','frontier') end
local hit=redis.call('GET',base..'fault:hit')
if hit then row.hit=cjson.decode(hit) end
return cjson.encode(row)

