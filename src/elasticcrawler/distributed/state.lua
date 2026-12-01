-- Atomic transitions for a single run on the standalone Redis server.
-- Keys share the same hash tag. Check inputs, key types, counters and PEL before
-- writes: Redis scripts serialize execution but do not undo earlier writes.
local prefix = KEYS[1] .. ':'
local meta, admitted, states = prefix..'meta', prefix..'admitted', prefix..'states'
local layers, hosts, host_counts = prefix..'layers', prefix..'hosts', prefix..'host_counts'
local pages = prefix..'pages'
local registry, routing = prefix..'frontiers', prefix..'host_partitions'
local totals, completions = prefix..'partition_admitted', prefix..'partition_completed'
local deliveries = prefix..'delivery_epochs'
local op, run_id = ARGV[1], ARGV[2]
local function valid(ok, why)
    if not ok then error('ElasticCrawler: '..why, 0) end
end
local function kind(k) return redis.call('TYPE', k).ok end
local function typed(k, t, optional)
    local actual = kind(k)
    valid(actual == t or (optional and actual == 'none'), 'unexpected type for '..k)
end
local function number(s)
    valid(s and #s <= 15 and (s == '0' or string.match(s, '^[1-9]%d*$')),
          'invalid nonnegative integer')
    return tonumber(s)
end
local function get(k, f) return redis.call('HGET', k, f) end
local function count(k, f) return number(get(k,f) or '0') end
local function add(k,f,n) return redis.call('HINCRBY',k,f,n) end
local function frontier(d,p) return prefix..'frontier:'..(p or '0')..':'..d end
local function group(k, name)
    typed(k, 'stream', false)
    local groups = redis.call('XINFO','GROUPS',k)
    valid(#groups == 1, 'one consumer group required on '..k)
    local fields = {}
    for i=1,#groups[1],2 do fields[groups[1][i]]=groups[1][i+1] end
    valid(fields.name == name and type(fields.lag) == 'number', 'unexpected consumer group or unknown lag')
    return fields
end
local function init_group(k, name)
    if kind(k) == 'none' then
        redis.call('XGROUP','CREATE',k,name,'0','MKSTREAM')
    else
        group(k,name)
    end
end
if op == 'init' then
    typed(meta,'hash',true)
    if kind(meta) ~= 'none' then
        valid(get(meta,'digest') == ARGV[3] and
              (get(meta,'partition_count') or '1')==ARGV[8] and
              (get(meta,'automatic_recovery') or '0')==ARGV[9], 'run configuration mismatch')
        return 0
    end
    for _,k in ipairs({admitted,states,layers,hosts,host_counts,pages,frontier(0),registry,routing,totals,completions,deliveries}) do
        valid(kind(k) == 'none','orphaned run state')
    end
    for i=4,7 do number(ARGV[i]) end
    local partitions = number(ARGV[8])
    valid((ARGV[9]=='0' or (ARGV[9]=='1' and partitions>1)), 'invalid recovery mode')
    valid(partitions>=1 and partitions<=64 and #ARGV>=11 and (#ARGV-9)%2==0
        and ARGV[3] ~= '', 'invalid partition/host configuration')
    for i=10,#ARGV,2 do
        valid(#ARGV[i]>0 and number(ARGV[i+1])<partitions,'invalid host partition')
    end
    if partitions==1 then init_group(frontier(0),'fetchers') end
    init_group(pages,'parsers')
    for i=10,#ARGV,2 do
        redis.call('SADD',hosts,ARGV[i])
        if partitions>1 then redis.call('HSET',routing,ARGV[i],ARGV[i+1]) end
    end
    redis.call('HSET',layers,'0','0')
    redis.call('HSET',meta,'status','running','digest',ARGV[3],'sealed','0','depth','0',
        'max_depth',ARGV[4],'max_pages',ARGV[5],'per_host_pages',ARGV[6],'max_url_length',ARGV[7],
        'outstanding','0','admitted','0','succeeded','0','failed','0','pages_backlog','0',
        'duplicates','0','limited','0','out_of_scope','0','partition_count',ARGV[8],'automatic_recovery',ARGV[9])
    return 1
end
typed(meta,'hash',false)
local status = get(meta,'status')
if op == 'abort' then
    valid(ARGV[3] == 'error' or ARGV[3] == 'cancelled','invalid stop status')
    if status == 'running' then redis.call('HSET',meta,'status',ARGV[3]) end
    return get(meta,'status')
end
if op == 'seal' then
    valid(status == 'running', 'run is closed')
    redis.call('HSET', meta,'sealed','1')
    return 1
end
-- Check cardinality at transitions so evicted, manually altered or partially
-- written critical state cannot silently reach a successful terminal state.
typed(admitted,'set',true)
typed(states,'hash',true)
typed(layers,'hash',false)
local total = number(get(meta,'admitted'))
local outstanding = number(get(meta,'outstanding'))
local succeeded = number(get(meta,'succeeded'))
local failed = number(get(meta,'failed'))
local backlog = number(get(meta,'pages_backlog'))
local depth = number(get(meta,'depth'))
local partitions=number(get(meta,'partition_count') or '1')
local partitioned=partitions>1
valid(redis.call('SCARD',admitted)==total and redis.call('HLEN',states)==total
    and total==outstanding+succeeded+failed and backlog<=outstanding, 'inconsistent task accounting')
if op == 'admit' or op == 'admit_granted' then
    local granted=op=='admit_granted'
    local start=granted and 9 or 6
    if get(meta,'automatic_recovery')=='1' and ARGV[4]~='' then
        local mid,session,epoch=ARGV[6],ARGV[7],ARGV[8]
        local current=get(states,ARGV[5]) or ''
        if not granted or status~='running' or not parser_grant(prefix,session,epoch,mid)
            or string.match(current,'^P:%d+:%d+:(%d+%-%d+)$')~=mid then
            parser_event(prefix,'denied',{session=granted and session or '',task_id=ARGV[5],mid=mid,operation='admit'})
            return redis.error_reply('STALE_PARSER admission refused')
        end
    end
    valid(status=='running', 'run is closed')
    typed(hosts,'set',false)
    typed(host_counts,'hash',true)
    if partitioned then
        typed(registry,'set',true); typed(routing,'hash',false); typed(totals,'hash',true)
    end
    local level, source, parent = number(ARGV[3]), ARGV[4], ARGV[5]
    local n=(#ARGV-start+1)/3
    valid(n>0 and n<=128 and n==math.floor(n), 'invalid admission batch')
    local sealed=get(meta,'sealed')=='1'
    if source=='' then
        valid(level==0, 'invalid seed depth')
        if sealed then
            for i=start,#ARGV,3 do
                valid(redis.call('SISMEMBER',admitted,ARGV[i])==1,'external seed input sealed')
            end
            return 0
        end
    else
        valid(level==depth+1 and string.sub(get(states,parent) or '',1,#('P:'..depth..':'))=='P:'..depth..':',
            'parent must be a pages task in the active layer')
    end
    local max_depth = number(get(meta,'max_depth'))
    local max_pages = number(get(meta,'max_pages'))
    local per_host = number(get(meta,'per_host_pages'))
    local max_len = number(get(meta,'max_url_length'))
    count(meta,'duplicates'); count(meta,'limited'); count(meta,'out_of_scope'); count(layers,tostring(level))
    local fresh, local_seen, occupancy, destinations = {}, {}, {}, {}
    local repeated, limited, outside = 0,0,0
    for i=start,#ARGV,3 do
        local url,id,host=ARGV[i],ARGV[i+1],ARGV[i+2]
        valid(#url>0 and #id==64 and #host>0, 'invalid candidate')
        if local_seen[url] or redis.call('SISMEMBER',admitted,url)==1 then repeated=repeated+1
        elseif redis.call('SISMEMBER',hosts,host)==0 then outside=outside+1
        else
            occupancy[host]=occupancy[host] or count(host_counts,host)
            if level>max_depth or #url>max_len or total+#fresh>=max_pages or occupancy[host]>=per_host then
                limited=limited+1
            else
                valid(redis.call('HEXISTS',states,id)==0, 'conflicting task identity')
                local p='0'
                if partitioned then
                    p=get(routing,host)
                    valid(p and number(p)<partitions,'invalid host partition')
                end
                fresh[#fresh+1]={url,id,host,p}
                destinations[p]=(destinations[p] or 0)+1
                local_seen[url]=true
                occupancy[host]=occupancy[host]+1
            end
        end
    end
    if #fresh>0 then
        -- Inspect *every* touched stream before creating any groups or publishing.
        for p,_ in pairs(destinations) do
            if partitioned then count(totals,p) end
            local stream=frontier(level,p)
            if kind(stream)~='none' then group(stream,'fetchers') end
            if partitioned then
                valid((kind(stream)~='none')==(redis.call('SISMEMBER',registry,stream)==1),
                      'unregistered or missing frontier stream')
            end
        end
        for p,n in pairs(destinations) do
            local stream=frontier(level,p)
            init_group(stream,'fetchers')
            if partitioned then
                redis.call('SADD',registry,stream)
                add(totals,p,n)
            end
        end
        for _,entry in ipairs(fresh) do
            local url,id,host,p=unpack(entry)
            local stream=frontier(level,p)
            local fields={'schema_version',partitioned and '2' or '1','run_id',run_id,'task_id',id,
                'canonical_url',url,'source_url',source,'depth',level,'partition',p}
            if partitioned then
                fields[#fields+1]='frontier_stream'; fields[#fields+1]=stream
            end
            local mid=redis.call('XADD',stream,'*',unpack(fields))
            redis.call('SADD',admitted,url)
            redis.call('HSET',states,id,'F:'..level..':'..(partitioned and p..':' or '')..mid)
            add(host_counts,host,1)
        end
        add(layers,tostring(level),#fresh)
        add(meta,'admitted',#fresh)
        add(meta,'outstanding',#fresh)
    end
    if repeated>0 then add(meta,'duplicates',repeated) end
    if limited>0 then add(meta,'limited',limited) end
    if outside>0 then add(meta,'out_of_scope',outside) end
    return #fresh
end
if op=='read_owned' then
    valid(partitioned, 'partition leases require schema 2')
    if status~='running' then return {} end
    typed(deliveries,'hash',true)
    local node,session,limit,old=ARGV[3],ARGV[4],number(ARGV[5]),ARGV[6]
    valid(limit>0 and (#ARGV-6)%2==0, 'invalid read batch')
    local batches={}
    for i=7,#ARGV,2 do
        local p,token=ARGV[i],ARGV[i+1]
        if authorized(prefix,node,session,p,token,true) then
            local stream=frontier(depth,p)
            if redis.call('EXISTS',stream)==1 then
                local rows=nil
                if old~='' then
                    local entries=redis.call('XPENDING',stream,'fetchers','-','+',limit,old)
                    if #entries>0 then
                        local ids={}
                        for _,r in ipairs(entries) do ids[#ids+1]=r[1] end
                        rows=redis.call('XCLAIM',stream,'fetchers',session,0,unpack(ids))
                    end
                else
                    local reply=redis.call('XREADGROUP','GROUP','fetchers',session,
                        'COUNT',limit,'STREAMS',stream,'>')
                    if reply then rows=reply[1][2] end
                end
                if rows and #rows>0 then
                    -- The PEL contains a consumer name, but not the epoch at delivery.
                    -- An explicit re-delivery transfers this binding to the claimant.
                    for _,row in ipairs(rows) do
                        redis.call('HSET',deliveries,depth..':'..p..':'..row[1],token..':'..session)
                    end
                    batches[#batches+1]={stream,rows}
                    limit=limit-#rows
                    if limit==0 then break end
                end
            end
        else
            denied(prefix,node,session,p,token,old=='' and 'read' or 'claim')
        end
    end
    return batches
end
if op == 'publish' or op == 'finish' then
    local id,mid,level=ARGV[3],ARGV[4],number(ARGV[5])
    local p=ARGV[6]
    valid(number(p)<partitions,'partition outside run')
    local state=get(states,id)
    valid(state, 'unknown task')
    local fetching=op=='publish'
    if fetching and partitioned then
        if status~='running' or not authorized(prefix,ARGV[7],ARGV[8],p,ARGV[9],false) then
            denied(prefix,ARGV[7],ARGV[8],p,ARGV[9],'publish')
            return redis.error_reply('STALE_LEASE publication refused')
        end
    end
    if state=='S' or state=='E' or (fetching and string.sub(state,1,2)=='P:') then return 0 end
    local parser_fenced=not fetching and get(meta,'automatic_recovery')=='1'
    if parser_fenced and (status~='running' or not parser_grant(prefix,ARGV[8],ARGV[9],mid)) then
        parser_event(prefix,'denied',{session=ARGV[8] or '',task_id=id,mid=mid,operation='finish'})
        return redis.error_reply('STALE_PARSER finish refused')
    end
    local location=level..':'..(partitioned and p..':' or '')
    valid(status=='running' and level==depth and
        state==(fetching and 'F:' or 'P:')..location..mid,'invalid stage or message identity')
    local stream=fetching and frontier(level,p) or pages
    local cg=fetching and 'fetchers' or 'parsers'
    group(stream,cg)
    local pending=redis.call('XPENDING',stream,cg,mid,mid,1)
    valid(#pending==1, 'message must be pending')
    if fetching and partitioned and pending[1][2]~=ARGV[8] then
        denied(prefix,ARGV[7],ARGV[8],p,ARGV[9],'pending_owner')
        return redis.error_reply('STALE_LEASE pending entry belongs to another consumer')
    end
    if fetching and partitioned and get(deliveries,location..mid)~=ARGV[9]..':'..ARGV[8] then
        denied(prefix,ARGV[7],ARGV[8],p,ARGV[9],'delivery_epoch')
        return redis.error_reply('STALE_LEASE original delivery epoch required')
    end
    if fetching then
        group(pages,'parsers')
        if get(meta,'automatic_recovery')=='1' then
            typed(prefix..'recovered_frontier','hash',true)
            typed(prefix..'recovery_events','stream',true)
        end
        if partitioned then
            -- Verify the outgoing envelope against its actual source entry. A valid
            -- lease on one stream cannot authorize a payload naming another.
            local payload={}
            for i=10,#ARGV,2 do payload[ARGV[i]]=ARGV[i+1] end
            local source=redis.call('XRANGE',stream,mid,mid)
            valid(#source==1, 'missing frontier source')
            local original={}
            for i=1,#source[1][2],2 do original[source[1][2][i]]=source[1][2][i+1] end
            valid(payload.schema_version=='2' and payload.run_id==run_id and
                  payload.task_id==original.task_id and payload.canonical_url==original.canonical_url and
                  payload.source_url==original.source_url and payload.partition==p and
                  payload.depth==tostring(level) and payload.frontier_stream==stream and
                  payload.frontier_id==mid and payload.owner_node==ARGV[7] and
                  payload.fetcher==ARGV[8] and payload.fetch_session==ARGV[8] and
                  payload.fencing_token==ARGV[9], 'page does not match authorized source entry')
        end
        local next_id=redis.call('XADD',pages,'*',unpack(ARGV,10))
        redis.call('HSET',states,id,'P:'..location..next_id)
        add(meta,'pages_backlog',1)
    else
        local left=count(layers,tostring(level))
        valid(outstanding>0 and left>0 and backlog>0 and (ARGV[7]=='S' or ARGV[7]=='E'),
            'invalid completion counters')
        if partitioned then
            typed(completions,'hash',true); typed(totals,'hash',false)
            valid(count(completions,p)<count(totals,p),'invalid partition completion count')
        end
        if parser_fenced then
            local old=get(prefix..'recovered_pages',id)
            if old then
                local member=cp_record(prefix..'parser_sessions',ARGV[8])
                parser_event(prefix,'recovered',{node=member.node,session=ARGV[8],from_session=old,
                    mid=mid,task_id=id,stream=pages})
                redis.call('HDEL',prefix..'recovered_pages',id)
            end
            redis.call('HDEL',prefix..'parser_deliveries',mid)
        end
        if partitioned then
            add(completions,p,1)
        end
        redis.call('HSET',states,id,ARGV[7])
        add(layers,tostring(level),-1)
        add(meta,'outstanding',-1)
        add(meta,'pages_backlog',-1)
        add(meta,ARGV[7]=='S' and 'succeeded' or 'failed',1)
    end
    redis.call('XACK',stream,cg,mid)
    if fetching and partitioned then redis.call('HDEL',deliveries,location..mid) end
    if fetching and get(meta,'automatic_recovery')=='1' and redis.call('HDEL',prefix..'recovered_frontier',id)>0 then
        local event={kind='recovered',role='fetcher',at_ms=server_ms(),task_id=id,mid=mid,stream=stream,
                     session=ARGV[8],node=ARGV[7],token=tonumber(ARGV[9]),partition=tonumber(p),depth=level}
        redis.call('XADD',prefix..'recovery_events','*','event',cjson.encode(event))
    end
    return 1
end
if op=='outbox_path' then
    -- A committed, unpublished SQL intent should still have its delivered Pages entry.
    local state=get(states,ARGV[3]) or ''
    local mid=string.match(state,'^P:%d+:%d+:(%d+%-%d+)$')
    if not mid then return 0 end
    local entry=redis.call('XRANGE',pages,mid,mid)
    local pending=redis.call('XPENDING',pages,'parsers',mid,mid,1)
    local binding=get(prefix..'parser_deliveries',mid) or ''
    local session=string.match(binding,'^([^|]+)|%d+$')
    if #entry~=1 or #pending~=1 or session~=pending[1][2] then return 0 end
    local fields=entry[1][2]
    for i=1,#fields,2 do
        if fields[i]=='task_id' then return fields[i+1]==ARGV[3] and 1 or 0 end
    end
    return 0
end
if op=='advance' then
    if status~='running' then return status end
    if get(meta,'sealed')~='1' or count(layers,tostring(depth))>0 then return status end
    local function drained(d)
        for p=0,partitions-1 do
            local stream=frontier(d,p)
            if not partitioned or redis.call('SISMEMBER',registry,stream)==1 then
                local g=group(stream,'fetchers')
                if g.pending>0 or g.lag>0 then return false end
            end
        end
        return true
    end
    local pg=group(pages,'parsers')
    if not drained(depth) or pg.pending>0 or pg.lag>0 or backlog>0 then return status end
    if get(meta,'automatic_recovery')=='1' then
        for _,suffix in ipairs({'delivery_epochs','parser_deliveries','recovered_frontier','recovered_pages'}) do
            if redis.call('HLEN',prefix..suffix)>0 then
                redis.call('HSET',prefix..'diagnostics','unresolved_binding',suffix)
                return status
            end
        end
    end
    if number(ARGV[3])~=0 then return status end
    local next_depth=tostring(depth+1)
    if outstanding>0 then
        valid(count(layers,next_depth)==outstanding,'unaccounted layer work')
        if not partitioned then group(frontier(depth+1),'fetchers') end
        redis.call('HSET',meta,'depth',next_depth)
        return status
    end
    if ARGV[4]~='1' then return status end
    for _,d in ipairs(redis.call('HKEYS',layers)) do
        if not drained(d) or count(layers,d)~=0 then return status end
    end
    if partitioned then
        for p=0,partitions-1 do
            valid(count(completions,tostring(p))==count(totals,tostring(p)),'partition work remains')
        end
    end
    if count(meta,'limited')>0 then status='limited'
    elseif failed>0 then status='completed_with_failures'
    else status='completed' end
    redis.call('HSET',meta,'status',status)
    return status
end
error('unknown transition')
