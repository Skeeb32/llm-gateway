-- State is scoped to one deployment and failure domain. A fresh epoch fences
-- out results from attempts started before a trip or subsequent recovery.
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local state, failures, samples, ticket = unpack(KEYS)
local op, attempt = ARGV[1], ARGV[2]
local values = redis.call('HMGET', state, 'epoch','open_until','owner','lease','throttle')
local epoch, until_ms = values[1], tonumber(values[2])
local probing = values[3] and tonumber(values[4]) > now
local throttled = tonumber(values[5] or '0') > now
local blocked = throttled or (until_ms and until_ms > now)

if op == 'state' then
    if blocked then return 'OPEN' end
    if until_ms then return 'HALF_OPEN' end
    return 'CLOSED'
end
if op == 'eligible' then
    if blocked or probing then return 0 end
    return 1
end

-- Never let an OPEN state lapse into normal traffic without a probe.
-- Closed state and abandoned attempt tickets eventually expire.
local ticket_ttl = 3600000
local window, cooldown, lease = tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[5])
if op == 'acquire' then
    if blocked or probing or redis.call('EXISTS', ticket) == 1 then return 0 end
    if not epoch then
        epoch = attempt
        redis.call('HSET', state, 'epoch', epoch)
    end
    if until_ms then
        redis.call('HSET', state, 'owner', attempt, 'lease', now + lease)
    else
        redis.call('PEXPIRE', state, ticket_ttl + window)
    end
    redis.call('SET', ticket, epoch, 'PX', ticket_ttl)
    return 1
end

local issued = redis.call('GET', ticket)
if not issued or issued ~= epoch then return 0 end
redis.call('DEL', ticket)
local result = ARGV[8]

local function trip()
    redis.call('HSET', state, 'epoch', 'open-' .. attempt, 'open_until', now + cooldown)
    redis.call('HDEL', state, 'owner','lease')
    redis.call('PERSIST', state)
    redis.call('DEL', failures, samples)
end

if until_ms then
    if not probing or values[3] ~= attempt then return 0 end
    redis.call('HDEL', state, 'owner', 'lease')
    if result == 'success' then
        redis.call('DEL', state)
        return 1
    end
    if result == 'failure' then
        trip()
        return 1
    end
end
if result == 'throttle' then
    local resume = math.max(tonumber(values[5] or '0'), now + tonumber(ARGV[9]))
    redis.call('HSET', state, 'throttle', resume)
    if not until_ms then redis.call('PEXPIRE', state, resume - now + ticket_ttl + window) end
    return 1
end
if result == 'neutral' then return 1 end

-- To check "at least N samples in the window", keeping the latest N
-- observations suffices. Memory and pruning time stay bounded under load.
local function enough(key, required, record)
    redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
    if record then
        redis.call('ZADD', key, now, attempt)
        redis.call('ZREMRANGEBYRANK', key, 0, -required - 1)
        redis.call('PEXPIRE', key, window + 1000)
    end
    return redis.call('ZCARD', key) >= required
end
local failed = enough(failures, tonumber(ARGV[6]), result == 'failure')
local observed = enough(samples, tonumber(ARGV[7]), true)
if failed and observed then trip() end
return 1
