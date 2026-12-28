-- Remove client presence.
-- KEYS[1] - presence set key
-- KEYS[2] - presence hash key
-- KEYS[3] - per-user zset key
-- KEYS[4] - per-user hash key
-- The rest of the keys, and ARGV from 9, are absent in calls without the sweep:
-- KEYS[5] - join/leave mark key (see presence_add.lua)
-- KEYS[6] - order key (see presence_add.lua): the member goes also in
--           channels without ordered presence, so turning it off and on
--           again finds no join time of a client which left meanwhile
-- KEYS[7] - sweep index key (see presence_add.lua)
-- ARGV[1] - client ID
-- ARGV[2] - user ID
-- ARGV[3] - enable user mapping "0" or "1"
-- ARGV[4] - use hash field TTL "0" or "1"
-- ARGV[5] - emit leave "0" or "1"
-- ARGV[6] - PUB/SUB channel for leave
-- ARGV[7] - info payload for leave
-- ARGV[8] - publish command: "publish" or "spublish"
-- ARGV[9] - sweep "0" or "1" (see presence_add.lua)
-- ARGV[10] - channel (sweep index member)
-- Returns 1 if leave was published, 0 otherwise.

local sweep = ARGV[9] == '1'

-- HDEL returns 1 when the client was present.
local clientExists = redis.call("hdel", KEYS[2], ARGV[1]) == 1
if ARGV[4] == '0' then
    redis.call("zrem", KEYS[1], ARGV[1])
    if sweep then
        redis.call("srem", KEYS[5], ARGV[1])
    end
elseif sweep then
    redis.call("zrem", KEYS[5], ARGV[1])
end
if sweep then
    redis.call("zrem", KEYS[6], ARGV[1])
    -- No entry left: nothing to sweep (or the sweep would visit every channel
    -- which was closed, a TTL later).
    if clientExists and redis.call("exists", KEYS[2]) == 0 then
        redis.call("zrem", KEYS[7], ARGV[10])
    end
end

if ARGV[3] ~= '0' and clientExists then
    local connectionsCount = redis.call("hincrby", KEYS[4], ARGV[2], -1)
    -- If the number of connections for this user is zero, remove the user
    -- from the sorted set and clean hash.
    if connectionsCount <= 0 then
        if ARGV[4] == '0' then
            redis.call("zrem", KEYS[3], ARGV[2])
        end
        redis.call("hdel", KEYS[4], ARGV[2])
    end
end

if ARGV[5] ~= '0' and clientExists then
    redis.call(ARGV[8], ARGV[6], "l" .. ARGV[7])
    return 1
end
return 0
