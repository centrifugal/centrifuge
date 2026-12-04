-- Get presence information.
-- KEYS[1] - presence set key
-- KEYS[2] - presence hash key
-- KEYS[3] - join/leave mark key (see presence_add.lua)
-- ARGV[1] - current timestamp in seconds
-- ARGV[2] - use hash field TTL "0" or "1"
-- ARGV[3] - sweep "0" or "1": the sweep removes expired entries, the read
--           only leaves them out (read-only). Without the sweep the read
--           deletes them.
local sweep = ARGV[3] ~= '0'
if not sweep then
    if ARGV[2] == '0' then
        local expired = redis.call("zrangebyscore", KEYS[1], "0", ARGV[1])
        if #expired > 0 then
            for num = 1, #expired do
                redis.call("hdel", KEYS[2], expired[num])
            end
            redis.call("zremrangebyscore", KEYS[1], "0", ARGV[1])
        end
    end
    return redis.call("hgetall", KEYS[2])
end

local expiryKey = KEYS[1]
if ARGV[2] ~= '0' then
    expiryKey = KEYS[3]
end
local expired = redis.call("zrangebyscore", expiryKey, "-inf", ARGV[1])
local all = redis.call("hgetall", KEYS[2])
if #expired == 0 then
    return all
end
local skip = {}
for _, uid in ipairs(expired) do
    skip[uid] = true
end
local result = {}
for i = 1, #all, 2 do
    if not skip[all[i]] then
        result[#result + 1] = all[i]
        result[#result + 1] = all[i + 1]
    end
end
return result
