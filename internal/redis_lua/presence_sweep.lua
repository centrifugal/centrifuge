-- Sweep a channel's expired presence: remove the expired entries, publish
-- the leaves of the marked ones (with their stored info), and rescore the
-- channel in the sweep index, or remove it there when nothing is left to
-- sweep. Everything in one call, so a sweeper crashing loses nothing and a
-- concurrent sweeper finds nothing left (see tla/presence in Centrifugo PRO).
-- KEYS[1] - presence zset key
-- KEYS[2] - presence hash key
-- KEYS[3] - per-user zset key
-- KEYS[4] - per-user hash key
-- KEYS[5] - join/leave mark key (see presence_add.lua)
-- KEYS[6] - sweep index key
-- KEYS[7] - order key (see presence_add.lua): swept members go also in
--           channels without ordered presence (see presence_rem.lua)
-- ARGV[1] - now (unix seconds)
-- ARGV[2] - channel (sweep index member)
-- ARGV[3] - enable user mapping "0" or "1"
-- ARGV[4] - use hash field TTL "0" or "1"
-- ARGV[5] - max entries per call
-- ARGV[6] - PUB/SUB channel for leaves
-- ARGV[7] - publish command: "publish" or "spublish"
-- ARGV[8] - expire seconds of the mark, index and order keys (see presence_add.lua)
-- ARGV[9] - ordered presence "0" or "1"
-- Returns the number of leaves published.

local zsetMode = ARGV[4] == '0'
local ordered = ARGV[9] == '1'
-- Expiries the sweep is responsible for: every entry in zset mode, the
-- marked ones (no field TTL) in hash field TTL mode.
local expiryKey = KEYS[1]
if not zsetMode then
    expiryKey = KEYS[5]
end

local expired = redis.call("zrangebyscore", expiryKey, "-inf", ARGV[1], "LIMIT", 0, tonumber(ARGV[5]))
local leaves = 0
for _, uid in ipairs(expired) do
    local info = redis.call("hget", KEYS[2], uid)
    redis.call("hdel", KEYS[2], uid)
    local marked
    if zsetMode then
        redis.call("zrem", KEYS[1], uid)
        marked = redis.call("srem", KEYS[5], uid) == 1
    else
        marked = redis.call("zrem", KEYS[5], uid) == 1
    end
    redis.call("zrem", KEYS[7], uid)
    if marked and info then
        redis.call(ARGV[7], ARGV[6], "l" .. info)
        leaves = leaves + 1
    end
end

-- Users whose entries all expired (zset mode; in hash field TTL mode Redis
-- expires the user fields). At most ARGV[5] per call too: when a big room
-- expires at once (its node crashed), all its users do.
local userMode = ARGV[3] ~= '0' and zsetMode
if userMode then
    local users = redis.call("zrangebyscore", KEYS[3], "-inf", ARGV[1], "LIMIT", 0, tonumber(ARGV[5]))
    for _, user in ipairs(users) do
        redis.call("hdel", KEYS[4], user)
        redis.call("zrem", KEYS[3], user)
    end
end

-- Due again at the next entry expiry, or the next user expiry if earlier:
-- users left over by the limit keep the channel due.
local next = redis.call("zrange", expiryKey, 0, 0, "WITHSCORES")
local due = next[2]
if userMode then
    local nextUser = redis.call("zrange", KEYS[3], 0, 0, "WITHSCORES")
    if nextUser[2] and (not due or tonumber(nextUser[2]) < tonumber(due)) then
        due = nextUser[2]
    end
end
if #next == 0 then
    -- No entry left to sweep: the marks go too, and the order (with any
    -- member left behind, as by keys which expired as a whole).
    redis.call("del", KEYS[5])
    if ordered then
        redis.call("del", KEYS[7])
    end
end
if not due then
    redis.call("zrem", KEYS[6], ARGV[2])
else
    redis.call("zadd", KEYS[6], due, ARGV[2])
    -- Renew the long expiry of what only the sweep removes: it runs out
    -- only when no node sweeps any more.
    redis.call("expire", KEYS[6], ARGV[8])
    redis.call("expire", KEYS[5], ARGV[8])
    if ordered then
        redis.call("expire", KEYS[7], ARGV[8])
    end
end
return leaves
