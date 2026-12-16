-- KEYS: waiting, sequence, active deadlines, tokens, admission bucket, buyer bucket
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local buyer = ARGV[1]
local function permit(key, rate, burst)
    local old = redis.call('HMGET', key, 'last', 'credit')
    local credit = math.min(math.min(burst or rate, rate) * 1000, tonumber(old[2] or rate * 1000)
        + math.max(0, now - tonumber(old[1] or now)) * rate)
    if credit < 1000 then return false end
    redis.call('HSET', key, 'last', now, 'credit', credit - 1000)
    redis.call('EXPIRE', key, 2)
    return true
end

if not permit(KEYS[6], tonumber(ARGV[6])) then return 'LIMIT' end

-- Each poll advances at most one FIFO entry. Bound stale cleanup per invocation.
local stale = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', now, 'LIMIT', 0, 32)
for _, id in ipairs(stale) do
    redis.call('ZREM', KEYS[3], id)
    redis.call('HDEL', KEYS[4], id)
end
local deadline = tonumber(redis.call('ZSCORE', KEYS[3], buyer) or 0)
if deadline <= now and not redis.call('ZSCORE', KEYS[1], buyer) then
    redis.call('ZADD', KEYS[1], redis.call('INCR', KEYS[2]), buyer)
end
local rate = tonumber(ARGV[4])
local capacity = tonumber(ARGV[3])
-- Mode 2 shares the payment rate ceiling without changing the active ticket cap.
if ARGV[8] == '1' or ARGV[8] == '2' then
    -- A healthy node cannot immediately override another node's lower limit.
    local previous = redis.call('HMGET', KEYS[5], 'ceiling', 'untilMs')
    if tonumber(previous[2] or 0) > now and tonumber(previous[1]) < rate then
        rate = tonumber(previous[1])
    else
        redis.call('HSET', KEYS[5], 'ceiling', rate, 'untilMs', now + 500)
        redis.call('EXPIRE', KEYS[5], 2)
    end
    -- Do not revoke existing tickets when the limit falls.
    if ARGV[8] == '1' then capacity = math.min(capacity, rate) end
end
if redis.call('ZCARD', KEYS[3]) < capacity
    and redis.call('ZCARD', KEYS[1]) > 0 and permit(KEYS[5], rate, tonumber(ARGV[7])) then
    local head = redis.call('ZPOPMIN', KEYS[1])[1]
    redis.call('ZADD', KEYS[3], now + tonumber(ARGV[5]), head)
    redis.call('HSET', KEYS[4], head, ARGV[2])
end
for i = 1,4 do redis.call('EXPIRE', KEYS[i], 86400) end
local rank = redis.call('ZRANK', KEYS[1], buyer)
if rank then return 'WAIT:' .. (rank + 1) end
return 'PASS:' .. redis.call('HGET', KEYS[4], buyer)
