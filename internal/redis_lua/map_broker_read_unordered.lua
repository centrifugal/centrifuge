-- Read unordered keyed state with cursor-based pagination.
-- KEYS[1] = state hash key
-- KEYS[2] = state expire zset key (optional, empty '' to disable expiration cleanup)
-- KEYS[3] = meta key
-- KEYS[4] = state meta key
-- KEYS[5] = lineage token key
-- KEYS[6] = stream key (dropped with a meta of another lineage)
-- ARGV[1] = cursor (use "0" to start, returned cursor for next page)
-- ARGV[2] = limit (0 = return all via HGETALL, >0 = use HSCAN)
-- ARGV[3] = now (current timestamp)
-- ARGV[4] = meta_ttl (milliseconds, 0 to disable)
-- ARGV[5] = state_ttl (milliseconds, 0 to disable - refreshes TTL on read)
-- ARGV[6] = streamless ("1" = skip meta/epoch logic, "0" = normal streamed mode)
-- ARGV[7] = TTL of a meta without publications (milliseconds, 0: meta_ttl)
-- ARGV[8] = "1": extend only below half the TTL
-- ARGV[9] = the epoch of a meta this read creates (unique per call: a recreated
--           meta never takes an epoch it had)

local hash_key = KEYS[1]
local expire_key = KEYS[2]
local meta_key = KEYS[3]
local state_meta_key = KEYS[4]
local token_key = KEYS[5]
local stream_key = KEYS[6]

local cursor = ARGV[1]
local limit = tonumber(ARGV[2])
local now_str = ARGV[3]
local now = tonumber(now_str)
local meta_ttl = tonumber(ARGV[4])
local state_ttl = tonumber(ARGV[5])
local streamless = ARGV[6] == "1"

local epoch = ""
-- epoch_out is the epoch replied, with its observation suffix (see lineage_obs).
local epoch_out = ""
local offset = "0"

if not streamless then
    -- Update meta TTL and get current offset
    if meta_key ~= '' then
        local token, ancestor = lineage_token(token_key)
        local dropped, dropped_top
        epoch, dropped, dropped_top = lineage_map_meta(meta_key, stream_key, token, ancestor)
        if not epoch then
            epoch = ARGV[9]
            lineage_map_create(meta_key, state_meta_key, epoch, token, dropped, dropped_top)
        end

        offset = redis.call("hget", meta_key, "s")
        if not offset then
            offset = "0"
        end

        map_meta_expire(meta_key, meta_ttl, ARGV[7] or "0", ARGV[8] == "1", offset)
        epoch_out = epoch .. lineage_map_obs(meta_key) .. lineage_reset_ext(dropped)
    end

    -- Validate state epoch against stream epoch
    if state_meta_key ~= '' then
        local state_meta_exists = redis.call("exists", state_meta_key)
        if state_meta_exists == 0 then
            -- No state metadata = state is invalid/evicted
            return {offset, epoch_out, "0", {}}
        end

        local state_epoch = redis.call("hget", state_meta_key, "epoch")
        if state_epoch ~= epoch then
            -- Epoch mismatch = state is stale (from old epoch)
            return {offset, epoch_out, "0", {}}
        end
    end
end

-- IMPORTANT: We do NOT cleanup expired entries here.
-- Expired entries MUST be removed by the cleanup worker (broker_state_cleanup.lua)
-- which generates LEAVE events to the stream, updates user tracking, etc.
-- Inline cleanup would bypass LEAVE event generation, breaking convergence guarantees.

-- Refresh state TTL on read (LRU behavior)
if state_ttl > 0 then
    redis.call("pexpire", hash_key, state_ttl)
    if expire_key ~= '' then
        redis.call("pexpire", expire_key, state_ttl)
    end
    if not streamless and state_meta_key ~= '' then
        redis.call("pexpire", state_meta_key, state_ttl)
    end
end

-- Return offset, epoch and raw HSCAN/HGETALL result (no table building)
if limit > 0 then
    local result = redis.call("hscan", hash_key, cursor, "COUNT", limit)
    return {offset, epoch_out, result[1], result[2]}  -- offset, epoch, cursor, key-value array
else
    local data = redis.call("hgetall", hash_key)
    return {offset, epoch_out, "0", data}  -- offset, epoch, cursor="0", key-value array
end
