-- One script per admission stage. All KEYS belong to the same quota subject.
-- Request buckets store credits in units of 1/period_ms of one request.
-- Integer arithmetic preserves fractions across frequent small reservations.
local timestamp = redis.call('TIME')
local now = tonumber(timestamp[1]) * 1000 + math.floor(tonumber(timestamp[2]) / 1000)
local op, id = ARGV[1], ARGV[2]

local function load(key, period, rate, burst)
    local data = redis.call('HMGET', key, 'credit', 'time', 'rate', 'burst')
    local capacity = burst * period
    local credit = capacity
    local updated = now
    if data[1] then
        local previous = tonumber(data[2])
        local previous_rate = tonumber(data[3])
        updated = math.max(previous, now)
        -- Refill at the old rate until the policy change is observed, then clamp.
        credit = math.min(capacity, tonumber(data[4]) * period,
            tonumber(data[1]) + (updated - previous) * previous_rate)
    end
    return {key=key, period=period, rate=rate, burst=burst, credit=credit, time=updated}
end

local function save(bucket, debit)
    local period = bucket.period
    local capacity = bucket.burst * period
    local after = math.min(capacity, bucket.credit - debit * period)
    redis.call('HSET', bucket.key, 'credit', after, 'time', bucket.time,
        'rate', bucket.rate, 'burst', bucket.burst)
    -- An expired bucket may safely start full only after its full refill time.
    local refill = math.ceil(capacity / bucket.rate)
    redis.call('PEXPIRE', bucket.key, refill + bucket.time - now + 1000)
end

local function check(bucket, units, reason)
    local missing = units * bucket.period - bucket.credit
    if missing <= 0 then return nil end
    -- Reservations larger than the configured burst can never fit.
    local wait = -1
    if units <= bucket.burst then
        wait = math.ceil(missing / bucket.rate) + bucket.time - now
    end
    local full = math.ceil((bucket.burst * bucket.period - bucket.credit) / bucket.rate)
    return {reason, bucket.burst, math.floor(bucket.credit / bucket.period), wait,
            full + bucket.time - now}
end

if op == 'reserve' then
    local units = tonumber(ARGV[5])
    local existing = redis.call('GET', KEYS[2])
    if existing then
        if tonumber(existing) == units then return {} end
        return redis.error_reply('conflicting attempt reservation')
    end
    local tokens = load(KEYS[1], 60000, tonumber(ARGV[3]), tonumber(ARGV[4]))
    local denied = check(tokens, units, 'tpm')
    if denied then return denied end
    save(tokens, units)
    redis.call('SET', KEYS[2], units, 'PX', ARGV[6])
    return {}
end

if op == 'refund' then
    local reserved = tonumber(redis.call('GET', KEYS[2]))
    if not reserved or reserved <= 0 then return {} end
    local rate = redis.call('HMGET', KEYS[1], 'rate', 'burst')
    if rate[1] then
        local tokens = load(KEYS[1], 60000, tonumber(rate[1]), tonumber(rate[2]))
        save(tokens, -math.min(reserved, tonumber(ARGV[3])))
    end
    redis.call('SET', KEYS[2], 'closed', 'KEEPTTL')
    return {}
end

-- A globally unique logical request ID is the ownership token. An expired
-- lease cannot be brought back to life by a late heartbeat.
local leases = KEYS[1]
if op == 'release' then
    redis.call('ZREM', leases, id)
    return {}
end
redis.call('ZREMRANGEBYSCORE', leases, '-inf', now)
local lease = tonumber(ARGV[3])
local held = redis.call('ZSCORE', leases, id)
if op == 'renew' and not held then return 0 end
if op == 'admit' and not held then
    local max_inflight = tonumber(ARGV[4])
    local minute = load(KEYS[2], 60000, tonumber(ARGV[5]), tonumber(ARGV[6]))
    local hour = load(KEYS[3], 3600000, tonumber(ARGV[7]), tonumber(ARGV[8]))
    local denied = check(minute, 1, 'rpm') or check(hour, 1, 'rph')
    if denied then return denied end
    local inflight = redis.call('ZCARD', leases)
    if inflight >= max_inflight then
        local index = inflight - max_inflight
        local first = redis.call('ZRANGE', leases, index, index, 'WITHSCORES')
        local wait = tonumber(first[2]) - now
        return {'concurrency', max_inflight, 0, wait, wait}
    end
    save(minute, 1)
    save(hour, 1)
end
redis.call('ZADD', leases, now + lease, id)
local latest = redis.call('ZRANGE', leases, -1, -1, 'WITHSCORES')
redis.call('PEXPIRE', leases, tonumber(latest[2]) - now + 1000)
if op == 'renew' then return 1 end
return {}
