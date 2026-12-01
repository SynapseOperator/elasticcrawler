-- Atomic transitions for a single run on the standalone Redis server.
-- Keys share the same hash tag. Check inputs, key types, counters and PEL before
-- writes: Redis scripts serialize execution but do not undo earlier writes.
local prefix = KEYS[1] .. ':'
local meta, admitted, states = prefix..'meta', prefix..'admitted', prefix..'states'
local layers, hosts, host_counts = prefix..'layers', prefix..'hosts', prefix..'host_counts'
local pages = prefix..'pages'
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
local function frontier(d) return prefix..'frontier:0:'..d end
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
        valid(get(meta,'digest') == ARGV[3], 'run configuration mismatch')
        return 0
    end
    for _,k in ipairs({admitted,states,layers,hosts,host_counts,pages,frontier(0)}) do
        valid(kind(k) == 'none','orphaned run state')
    end
    for i=4,7 do number(ARGV[i]) end
    valid(#ARGV >= 8 and ARGV[3] ~= '', 'missing configuration')
    init_group(frontier(0),'fetchers')
    init_group(pages,'parsers')
    redis.call('SADD',hosts,unpack(ARGV,8))
    redis.call('HSET',layers,'0','0')
    redis.call('HSET',meta,'status','running','digest',ARGV[3],'sealed','0','depth','0',
        'max_depth',ARGV[4],'max_pages',ARGV[5],'per_host_pages',ARGV[6],'max_url_length',ARGV[7],
        'outstanding','0','admitted','0','succeeded','0','failed','0','pages_backlog','0',
        'duplicates','0','limited','0','out_of_scope','0')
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
valid(redis.call('SCARD',admitted)==total and redis.call('HLEN',states)==total
    and total==outstanding+succeeded+failed and backlog<=outstanding, 'inconsistent task accounting')
if op == 'admit' then
    valid(status=='running', 'run is closed')
    typed(hosts,'set',false)
    typed(host_counts,'hash',true)
    local level, source, parent = number(ARGV[3]), ARGV[4], ARGV[5]
    local n=(#ARGV-5)/3
    valid(n>0 and n<=128 and n==math.floor(n), 'invalid admission batch')
    local sealed=get(meta,'sealed')=='1'
    if source=='' then
        valid(level==0, 'invalid seed depth')
        if sealed then
            for i=6,#ARGV,3 do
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
    local fresh, local_seen, occupancy = {}, {}, {}
    local repeated, limited, outside = 0,0,0
    for i=6,#ARGV,3 do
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
                fresh[#fresh+1]={url,id,host}
                local_seen[url]=true
                occupancy[host]=occupancy[host]+1
            end
        end
    end
    if #fresh>0 then
        local stream=frontier(level)
        init_group(stream,'fetchers')
        for _,entry in ipairs(fresh) do
            local url,id,host=unpack(entry)
            local mid=redis.call('XADD',stream,'*','schema_version','1','run_id',run_id,'task_id',id,
                'canonical_url',url,'source_url',source,'depth',level,'partition','0')
            redis.call('SADD',admitted,url)
            redis.call('HSET',states,id,'F:'..level..':'..mid)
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
if op == 'publish' or op == 'finish' then
    local id,mid,level=ARGV[3],ARGV[4],number(ARGV[5])
    local state=get(states,id)
    valid(state, 'unknown task')
    local fetching=op=='publish'
    if state=='S' or state=='E' or (fetching and string.sub(state,1,2)=='P:') then return 0 end
    valid(status=='running' and level==depth and
        state==(fetching and 'F:' or 'P:')..level..':'..mid,'invalid stage or message identity')
    local stream=fetching and frontier(level) or pages
    local cg=fetching and 'fetchers' or 'parsers'
    group(stream,cg)
    valid(#redis.call('XPENDING',stream,cg,mid,mid,1)==1, 'message must be pending')
    if fetching then
        group(pages,'parsers')
        local next_id=redis.call('XADD',pages,'*',unpack(ARGV,6))
        redis.call('HSET',states,id,'P:'..level..':'..next_id)
        add(meta,'pages_backlog',1)
    else
        local left=count(layers,tostring(level))
        valid(outstanding>0 and left>0 and backlog>0 and (ARGV[6]=='S' or ARGV[6]=='E'),
            'invalid completion counters')
        redis.call('HSET',states,id,ARGV[6])
        add(layers,tostring(level),-1)
        add(meta,'outstanding',-1)
        add(meta,'pages_backlog',-1)
        add(meta,ARGV[6]=='S' and 'succeeded' or 'failed',1)
    end
    redis.call('XACK',stream,cg,mid)
    return 1
end
if op=='advance' then
    if status~='running' then return status end
    if get(meta,'sealed')~='1' or count(layers,tostring(depth))>0 then return status end
    local current=group(frontier(depth),'fetchers')
    local pg=group(pages,'parsers')
    if current.pending>0 or current.lag>0 or pg.pending>0 or pg.lag>0 or backlog>0 then return status end
    if number(ARGV[3])~=0 then return status end
    local next_depth=tostring(depth+1)
    if outstanding>0 then
        valid(count(layers,next_depth)==outstanding,'unaccounted layer work')
        group(frontier(depth+1),'fetchers')
        redis.call('HSET',meta,'depth',next_depth)
        return status
    end
    if ARGV[4]~='1' then return status end
    for _,d in ipairs(redis.call('HKEYS',layers)) do
        local g=group(frontier(d),'fetchers')
        if g.pending>0 or g.lag>0 or count(layers,d)~=0 then return status end
    end
    if count(meta,'limited')>0 then status='limited'
    elseif failed>0 then status='completed_with_failures'
    else status='completed' end
    redis.call('HSET',meta,'status',status)
    return status
end
error('unknown transition')
