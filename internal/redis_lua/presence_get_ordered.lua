-- Get presence ordered by join time: a page after a position, or all of it.
-- Read-only (also on replicas): expired entries and order members without an
-- entry are left out, never deleted (the sweep deletes them).
-- KEYS[1] - presence zset key (entry expiry)
-- KEYS[2] - presence hash key
-- KEYS[3] - order key: zset of client ID -> join time (see presence_add.lua)
-- ARGV[1] - current timestamp in seconds
-- ARGV[2] - position join time ("" to start from the beginning)
-- ARGV[3] - position client ID
-- ARGV[4] - limit, 0 for all
-- ARGV[5] - reverse "0" or "1": newest first
-- Returns {next join time, next client ID, {client ID, info, join time, ...}}:
-- the position of the last member examined, "" when nothing is left after it.
--
-- Members are ordered by (join time, client ID): Redis orders equal scores by
-- member, byte-wise, so a position is exact and pages have no duplicates and
-- no gaps while members come and go.

local now = tonumber(ARGV[1])
local posScore = ARGV[2]
local posID = ARGV[3]
local limit = tonumber(ARGV[4])
local reverse = ARGV[5] == '1'

-- Byte-wise a < b (Lua compares strings with strcoll, which depends on the
-- locale of Redis).
local function less(a, b)
    local n = math.min(#a, #b)
    for i = 1, n do
        local x, y = string.byte(a, i), string.byte(b, i)
        if x ~= y then
            return x < y
        end
    end
    return #a < #b
end

local start = posScore
if posScore == "" then
    start = reverse and "+inf" or "-inf"
end
local pos = tonumber(posScore)

local function fetch(offset, count)
    if reverse then
        return redis.call("zrevrangebyscore", KEYS[3], start, "-inf", "WITHSCORES", "LIMIT", offset, count)
    end
    return redis.call("zrangebyscore", KEYS[3], start, "+inf", "WITHSCORES", "LIMIT", offset, count)
end

-- Members examined per call are bounded (expired or stray ones are skipped):
-- a short page then comes with a position to continue from.
local chunk = 1000
local budget = -1
if limit > 0 then
    chunk = limit
    budget = 4 * limit
end

local entries = {}
local found = 0
local examined = 0
local offset = 0
local lastScore, lastID = "", ""
while true do
    local batch = fetch(offset, chunk)
    offset = offset + #batch / 2
    for i = 1, #batch, 2 do
        local id, score = batch[i], batch[i + 1]
        local skip = false
        if pos and tonumber(score) == pos then
            -- At the position's join time: only members after its client ID.
            if reverse then
                skip = not less(id, posID)
            else
                skip = not less(posID, id)
            end
        end
        if not skip then
            examined = examined + 1
            lastScore, lastID = score, id
            -- A member without an expiry is a stray (left while ordering was
            -- off, or by keys expired as a whole).
            local expireAt = redis.call("zscore", KEYS[1], id)
            if expireAt and tonumber(expireAt) > now then
                local info = redis.call("hget", KEYS[2], id)
                if info then
                    entries[#entries + 1] = id
                    entries[#entries + 1] = info
                    entries[#entries + 1] = score
                    found = found + 1
                end
            end
            if limit > 0 and (found >= limit or examined >= budget) then
                -- Stopped: is anything left after this member?
                local more = i + 1 < #batch or #fetch(offset, 1) > 0
                if not more then
                    lastScore, lastID = "", ""
                end
                return {lastScore, lastID, entries}
            end
        end
    end
    if #batch / 2 < chunk then
        return {"", "", entries}
    end
end
