-- 在同一次 Lua 调用内检查 RPM、TPM 和在途名额。拒绝时不扣任何预算。
-- KEYS[1] 是分钟窗口，KEYS[2] 是独立于窗口的在途集合。
local key, active = KEYS[1], KEYS[2]
local rpm, tpm, estimate = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local cap, lifetime = tonumber(ARGV[4]), tonumber(ARGV[5])
local requests = tonumber(redis.call('HGET', key, 'requests') or '0')
local tokens = tonumber(redis.call('HGET', key, 'tokens') or '0')
if requests >= rpm or tokens + estimate > tpm then
    return ''
end

local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
if cap > 0 then
    redis.call('ZREMRANGEBYSCORE', active, '-inf', now_ms)
    if redis.call('ZCARD', active) >= cap then
        return 'busy'
    end
end

if requests == 0 then
    redis.call('HSET', key, 'window', now[1] .. '-' .. now[2])
    redis.call('EXPIRE', key, 60)
end
local id = redis.call('HINCRBY', key, 'requests', 1)
redis.call('HINCRBY', key, 'tokens', estimate)
local ticket = redis.call('HGET', key, 'window') .. ':' .. id
redis.call('HSET', key, ticket, estimate)
if cap > 0 then
    redis.call('ZADD', active, now_ms + lifetime, ticket)
    -- 各副本的请求时限可能不同，短请求不能缩短已有长流的租期。
    local last = redis.call('ZREVRANGE', active, 0, 0, 'WITHSCORES')
    redis.call('PEXPIREAT', active, last[2])
end
return ticket
