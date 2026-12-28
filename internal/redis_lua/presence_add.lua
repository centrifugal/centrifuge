-- Add/update presence information.
-- KEYS[1] - presence zset key
-- KEYS[2] - presence hash key
-- KEYS[3] - per-user zset key
-- KEYS[4] - per-user hash key
-- The rest of the keys, and ARGV from 11, are absent in calls without the sweep:
-- KEYS[5] - join/leave mark key: a set of client IDs (zset mode), a zset of
--           client ID -> expire at (hash field TTL mode). Used with the sweep.
-- KEYS[6] - sweep index key (zset of channels). Used with the sweep.
-- KEYS[7] - order key: zset of client ID -> join time (Unix ms). Written in
--           channels with ordered presence (zset mode with the sweep only).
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
-- ARGV[14] - expire seconds of what only the sweep removes (mark key, sweep
--            index, marked fields in hash field TTL mode): long, renewed as
--            the index score moves (refresh or sweep)
-- ARGV[15] - ordered presence "0" or "1"
-- Returns {joined, join time}: joined is 1 if join was published, 0
-- otherwise; the join time (Unix ms) is 0 when the channel is not ordered.
-- Nil (cheaper) instead of {0, 0}.

local sweep = ARGV[11] == '1'
local marked = sweep and ARGV[8] ~= '0'
local fieldTTL = ARGV[7] ~= '0'
local keyExpire = ARGV[1]
if sweep then
    keyExpire = ARGV[13]
end

-- Add per-client presence. HSET returns 1 when it created the field: the
-- client is new (in hash field TTL mode also when its field had expired).
local isNewClient = redis.call("hset", KEYS[2], ARGV[3], ARGV[4]) == 1
redis.call("expire", KEYS[2], keyExpire)
if fieldTTL and sweep and not marked then
    -- An entry marked by an earlier add stays marked, as in zset mode: its
    -- expiry is in the mark zset, which reads and the sweep go by. A new entry
    -- is not marked: a mark left behind is of an entry which is gone.
    if isNewClient then
        redis.call("zrem", KEYS[5], ARGV[3])
    else
        marked = redis.call("zscore", KEYS[5], ARGV[3]) and true or false
    end
end
if not fieldTTL then
    redis.call("zadd", KEYS[1], ARGV[2], ARGV[3])
    redis.call("expire", KEYS[1], keyExpire)
    -- The sweep deletes the mark key with the channel's last entry; its long
    -- expiry (renewed by the sweep) only drops it once no node sweeps.
    if marked and isNewClient then
        redis.call("sadd", KEYS[5], ARGV[3])
        redis.call("expire", KEYS[5], ARGV[14])
    end
elseif marked then
    -- A marked entry gets the long field TTL, not the entry's: Redis must
    -- not drop it (and its info) before the sweep publishes its leave. Its
    -- expiry is in the mark zset; the field TTL only drops it once no node
    -- sweeps (or the mark zset is gone). HSET cleared the field's TTL.
    redis.call("hexpire", KEYS[2], ARGV[14], "FIELDS", "1", ARGV[3])
    redis.call("zadd", KEYS[5], ARGV[2], ARGV[3])
    if isNewClient then
        redis.call("expire", KEYS[5], ARGV[14])
    end
else
    redis.call("hexpire", KEYS[2], ARGV[1], "FIELDS", "1", ARGV[3])
end

-- The sweep index: the channel is due no later than this entry expires. A new
-- entry only moves the score earlier, a refresh moves it on (below).
-- In hash field TTL mode Redis expires entries without a mark.
if sweep and isNewClient and (not fieldTTL or marked) then
    local due = redis.call("zscore", KEYS[6], ARGV[12])
    if not due or tonumber(due) > tonumber(ARGV[2]) then
        redis.call("zadd", KEYS[6], ARGV[2], ARGV[12])
        redis.call("expire", KEYS[6], ARGV[14])
    end
end

-- Ordered presence: the join time is set when the entry is created, and kept
-- by later adds. A created entry always gets a new one (overwriting: a score
-- may be left by keys which expired as a whole). Another add sets it only if
-- missing (ordering was turned on after the entry was created): a refresh
-- costs one ZSCORE.
local joinedAt = 0
if ARGV[15] == '1' then
    local score = false
    if not isNewClient then
        score = redis.call("zscore", KEYS[7], ARGV[3])
    end
    if score then
        joinedAt = tonumber(score)
    else
        local t = redis.call("time")
        joinedAt = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
        redis.call("zadd", KEYS[7], joinedAt, ARGV[3])
        -- Only the sweep and removals take members out: the long expiry of
        -- what only the sweep removes, renewed by sweep visits.
        redis.call("expire", KEYS[7], ARGV[14])
    end
end

-- Add per-user information. The user may be gone while the entry is still
-- there (the user expired, the sweep has not removed the entry yet, and this
-- update came late): count the user again. The user's other connections are
-- not in the count then; one leaving may remove the user until the next update
-- of another.
if ARGV[6] ~= '0' then
    if isNewClient then
        redis.call("hincrby", KEYS[4], ARGV[5], 1)
    end
    if not fieldTTL then
        if redis.call("zadd", KEYS[3], ARGV[2], ARGV[5]) == 1 and not isNewClient then
            redis.call("hincrby", KEYS[4], ARGV[5], 1)
        end
        redis.call("expire", KEYS[3], keyExpire)
    elseif redis.call("hexpire", KEYS[4], ARGV[1], "FIELDS", "1", ARGV[5])[1] == -2 then
        redis.call("hincrby", KEYS[4], ARGV[5], 1)
        redis.call("hexpire", KEYS[4], ARGV[1], "FIELDS", "1", ARGV[5])
    end
    redis.call("expire", KEYS[4], keyExpire)
end

-- A refresh moves the channel's index score on, to the earliest expiry of its
-- entries (and users, which the sweep removes too): a channel whose clients are
-- all refreshed is never due and costs no sweep. Only when the score is less
-- than half a TTL away, so most refreshes in a channel with many clients cost
-- one ZSCORE, and only when it moves by 1/20 of a TTL: the entry of a client
-- which is gone holds it, and refreshes rarer than half a TTL keep it near.
-- Renews what the sweep would otherwise renew (see ARGV[14]).
if sweep and not isNewClient and (not fieldTTL or marked) then
    local due = redis.call("zscore", KEYS[6], ARGV[12])
    if not due or tonumber(due) < tonumber(ARGV[2]) - tonumber(ARGV[1]) / 2 then
        local earliest = redis.call("zrange", fieldTTL and KEYS[5] or KEYS[1], 0, 0, "WITHSCORES")[2]
        if ARGV[6] ~= '0' and not fieldTTL then
            local user = redis.call("zrange", KEYS[3], 0, 0, "WITHSCORES")[2]
            if tonumber(user) < tonumber(earliest) then
                earliest = user
            end
        end
        if not due or tonumber(earliest) - tonumber(due) >= tonumber(ARGV[1]) / 20 then
            redis.call("zadd", KEYS[6], earliest, ARGV[12])
            -- About once per half of their long expiry.
            local half = tonumber(ARGV[14]) / 2
            if not due or math.floor(tonumber(earliest) / half) ~= math.floor(tonumber(due) / half) then
                redis.call("expire", KEYS[6], ARGV[14])
                redis.call("expire", KEYS[5], ARGV[14])
                if ARGV[15] == '1' then
                    redis.call("expire", KEYS[7], ARGV[14])
                end
            end
        end
    end
end

if ARGV[8] ~= '0' and isNewClient then
    redis.call(ARGV[10], ARGV[9], "j" .. ARGV[4])
    return {1, joinedAt}
end
if joinedAt ~= 0 then
    return {0, joinedAt}
end
