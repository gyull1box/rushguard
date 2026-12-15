if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then return 'INVALID' end
if ARGV[3] == 'finish' then
    redis.call('ZREM', KEYS[1], ARGV[1])
    redis.call('HDEL', KEYS[2], ARGV[1])
    return 'DONE'
end
local t = redis.call('TIME')
local deadline = tonumber(redis.call('ZSCORE', KEYS[1], ARGV[1]) or 0)
if deadline > t[1] * 1000 + math.floor(t[2] / 1000) then return 'VALID' end
return 'INVALID'
