-- Get presence stats information.
-- KEYS[1] - presence set key
-- KEYS[2] - presence hash key
-- KEYS[3] - per-user zset key
-- KEYS[4] - per-user hash key
-- KEYS[5] - join/leave mark key (see presence_add.lua)
-- ARGV[1] - current timestamp in seconds
-- ARGV[2] - use hash field TTL "0" or "1"
-- ARGV[3] - sweep "0" or "1" (see presence_get.lua)
local sweep = ARGV[3] ~= '0'
if sweep then
    -- Read-only: expired entries the sweep has not removed yet are not counted.
    local expiryKey = KEYS[1]
    if ARGV[2] ~= '0' then
        expiryKey = KEYS[5]
    end
    local clientCount = redis.call("hlen", KEYS[2]) - redis.call("zcount", expiryKey, "-inf", ARGV[1])
    local userCount = redis.call("hlen", KEYS[4])
    if ARGV[2] == '0' then
        userCount = userCount - redis.call("zcount", KEYS[3], "-inf", ARGV[1])
    end
    if clientCount < 0 then
        clientCount = 0
    end
    if userCount < 0 then
        userCount = 0
    end
    return { clientCount, userCount }
end

if ARGV[2] == '0' then
    local expired = redis.call("zrangebyscore", KEYS[1], "0", ARGV[1])
    if #expired > 0 then
        for num = 1, #expired do
            redis.call("hdel", KEYS[2], expired[num])
        end
        redis.call("zremrangebyscore", KEYS[1], "0", ARGV[1])
    end
end

if ARGV[2] == '0' then
    local userExpired = redis.call("zrangebyscore", KEYS[3], "0", ARGV[1])
    if #userExpired > 0 then
        for num = 1, #userExpired do
            redis.call("hdel", KEYS[4], userExpired[num])
        end
        redis.call("zremrangebyscore", KEYS[3], "0", ARGV[1])
    end
end

local clientCount = redis.call("hlen", KEYS[2])
local userCount = redis.call("hlen", KEYS[4])

return { clientCount, userCount }
