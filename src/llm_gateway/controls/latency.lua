-- Score observations by Redis time. Distinct member IDs preserve ties.
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local ttl = tonumber(ARGV[1])
local key = KEYS[1]
if ARGV[2] then
    redis.call('ZADD', key, now, ARGV[2])
    redis.call('ZREMRANGEBYRANK', key, 0, -257)
    redis.call('PEXPIRE', key, ttl + 1000)
    return {}
end
return redis.call('ZRANGEBYSCORE', key, '(' .. (now - ttl), '+inf', 'LIMIT', 0, 256)
