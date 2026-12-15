-- KEYS: deal stock hash, pending admissions ordered by their lease deadlines.
-- ARGV: operation, admission, attempt, committed inventory version, available_qty.
local stock, pending = KEYS[1], KEYS[2]
local op, admission, attempt = ARGV[1], ARGV[2], ARGV[3]
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local version = redis.call('HGET', stock, 'version')
if not version and ARGV[4] == '' then return 'COLD' end

-- Compare decimal strings without losing precision on BIGINT versions.
local v = ARGV[4]
if v ~= '' and (not version or #v > #version or (#v == #version and v >= version)) then
    redis.call('HSET', stock, 'version', v, 'base', ARGV[5])
end

-- Bound cleanup even after a long outage. A new attempt owns a distinct token.
local expired = redis.call('ZRANGEBYSCORE', pending, '-inf', now, 'LIMIT', 0, 128)
for _, id in ipairs(expired) do
    redis.call('ZREM', pending, id)
    redis.call('HDEL', stock, id)
end
if op == 'finish' and redis.call('HGET', stock, admission) == attempt then
    redis.call('ZREM', pending, admission)
    redis.call('HDEL', stock, admission)
end

local left = math.max(0, tonumber(redis.call('HGET', stock, 'base')) - redis.call('ZCARD', pending))
local result = 'OK'
if op == 'hold' then
    if redis.call('ZSCORE', pending, admission) then
        result = 'BUSY'
    elseif left == 0 then
        result = 'EMPTY'
    else
        redis.call('ZADD', pending, now + 15000, admission)
        redis.call('HSET', stock, admission, attempt)
        left = left - 1
    end
end
redis.call('HSET', stock, 'left', left)
redis.call('EXPIRE', stock, 86400)
redis.call('EXPIRE', pending, 86400)
if op == 'sync' and redis.call('ZCARD', pending) > 0 then return 'PENDING' end
return result
