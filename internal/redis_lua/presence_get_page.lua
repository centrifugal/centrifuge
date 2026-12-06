-- Get a page of presence information. Read-only: expired entries are left
-- out, never deleted (the sweep or a full read deletes them).
-- KEYS[1] - presence set key
-- KEYS[2] - presence hash key
-- KEYS[3] - join/leave mark key (see presence_add.lua)
-- ARGV[1] - current timestamp in seconds
-- ARGV[2] - use hash field TTL "0" or "1"
-- ARGV[3] - HSCAN cursor ("0" to start)
-- ARGV[4] - HSCAN COUNT hint
-- Returns {next cursor ("0" when done), {client id, info, ...}}.
local scan = redis.call("hscan", KEYS[2], ARGV[3], "COUNT", ARGV[4])
local entries = scan[2]
-- Zset mode: every entry has its expiry in the presence set. Hash field TTL
-- mode: entries with join/leave keep it in the mark zset, others expire as
-- fields by themselves.
local expiryKey = KEYS[1]
if ARGV[2] ~= '0' then
    expiryKey = KEYS[3]
end
local now = tonumber(ARGV[1])
local result = {}
for i = 1, #entries, 2 do
    local score = redis.call("zscore", expiryKey, entries[i])
    if not score or tonumber(score) > now then
        result[#result + 1] = entries[i]
        result[#result + 1] = entries[i + 1]
    end
end
return {scan[1], result}
