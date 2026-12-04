-- Add/update presence information.
-- KEYS[1] - presence zset key
-- KEYS[2] - presence hash key
-- KEYS[3] - per-user zset key
-- KEYS[4] - per-user hash key
-- KEYS[5] - join/leave mark key: a set of client IDs (zset mode), a zset of
--           client ID -> expire at (hash field TTL mode). Used with the sweep.
-- KEYS[6] - sweep index key (zset of channels). Used with the sweep.
-- ARGV[1] - key expire seconds
-- ARGV[2] - expire at for set member
-- ARGV[3] - client ID
-- ARGV[4] - info payload
-- ARGV[5] - user ID
-- ARGV[6] - enable user mapping "0" or "1"
-- ARGV[7] - use hash field TTL "0" or "1"
-- ARGV[8] - emit join "0" or "1"
-- ARGV[9] - PUB/SUB channel for join
-- ARGV[10] - publish command: "publish" or "spublish"
-- ARGV[11] - sweep "0" or "1": the sweep removes expired entries and
--            publishes the leaves of marked ones (the index shares the slot)
-- ARGV[12] - channel (sweep index member)
-- ARGV[13] - expire seconds of the keys with the sweep: longer than the
--            entries' TTL, so the sweep sees the last entry expire
-- Returns 1 if join was published, 0 otherwise.

local sweep = ARGV[11] ~= '0'
local marked = sweep and ARGV[8] ~= '0'
local keyExpire = ARGV[1]
if sweep then
    keyExpire = ARGV[13]
end

-- Check if client ID is new.
local isNewClient = false
if ARGV[6] ~= '0' or ARGV[8] ~= '0' then
    isNewClient = redis.call("hexists", KEYS[2], ARGV[3]) == 0
end

-- Add per-client presence.
redis.call("hset", KEYS[2], ARGV[3], ARGV[4])
redis.call("expire", KEYS[2], keyExpire)
if ARGV[7] == '0' then
    redis.call("zadd", KEYS[1], ARGV[2], ARGV[3])
    redis.call("expire", KEYS[1], keyExpire)
    if marked then
        redis.call("sadd", KEYS[5], ARGV[3])
        redis.call("expire", KEYS[5], keyExpire)
    end
elseif marked then
    -- A marked entry has no field TTL: Redis must not drop it (and its info)
    -- before the sweep publishes its leave. Its expiry is in the mark zset.
    redis.call("hpersist", KEYS[2], "FIELDS", "1", ARGV[3])
    redis.call("zadd", KEYS[5], ARGV[2], ARGV[3])
    redis.call("expire", KEYS[5], keyExpire)
else
    redis.call("hexpire", KEYS[2], ARGV[1], "FIELDS", "1", ARGV[3])
end

-- The sweep index: the channel is due no later than this entry expires. The
-- score only moves earlier here (touches move entries later, the sweep
-- rescores). In hash field TTL mode Redis expires entries without a mark.
if sweep and (ARGV[7] == '0' or marked) then
    local due = redis.call("zscore", KEYS[6], ARGV[12])
    if not due or tonumber(due) > tonumber(ARGV[2]) then
        redis.call("zadd", KEYS[6], ARGV[2], ARGV[12])
    end
end

-- Add per-user information.
if ARGV[6] ~= '0' then
    if isNewClient then
        redis.call("hincrby", KEYS[4], ARGV[5], 1)
    end
    redis.call("expire", KEYS[4], keyExpire)
    if ARGV[7] == '0' then
        redis.call("zadd", KEYS[3], ARGV[2], ARGV[5])
        redis.call("expire", KEYS[3], keyExpire)
    else
        redis.call("hexpire", KEYS[4], ARGV[1], "FIELDS", "1", ARGV[5])
    end
end

if ARGV[8] ~= '0' and isNewClient then
    redis.call(ARGV[10], ARGV[9], "j" .. ARGV[4])
    return 1
end
return 0
