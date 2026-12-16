-- 每层有一个固定窗口和一个在途集合。先检查全部层，再统一扣账。
-- ARGV 为预估 token、租期毫秒，之后每层依次为 RPM、TPM、并发上限。
local estimate, lifetime = tonumber(ARGV[1]), tonumber(ARGV[2])
local now = redis.call('TIME')
local ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local layers = #KEYS / 2
for i = 1, layers do
    local key, active = KEYS[2*i-1], KEYS[2*i]
    local rpm, tpm, cap = tonumber(ARGV[3*i]), tonumber(ARGV[3*i+1]), tonumber(ARGV[3*i+2])
    local requests = tonumber(redis.call('HGET', key, 'requests') or '0')
    local tokens = tonumber(redis.call('HGET', key, 'tokens') or '0')
    if requests >= rpm or tokens + estimate > tpm then return -i end
    if cap > 0 then
        redis.call('ZREMRANGEBYSCORE', active, '-inf', ms)
        if redis.call('ZCARD', active) >= cap then return i end
    end
end

-- 同一供应商会接收多个应用的票据，身份必须包含应用与窗口。
local ticket
for i = 1, layers do
    local key, active = KEYS[2*i-1], KEYS[2*i]
    local n = redis.call('HINCRBY', key, 'requests', 1)
    if n == 1 then
        redis.call('HSET', key, 'window', now[1] .. '-' .. now[2])
        redis.call('EXPIRE', key, 60)
    end
    if i == 1 then
        ticket = key .. ':' .. redis.call('HGET', key, 'window') .. ':' .. n
    end
    redis.call('HINCRBY', key, 'tokens', estimate)
    redis.call('HSET', key, ticket, estimate)
    if tonumber(ARGV[3*i+2]) > 0 then
        redis.call('ZADD', active, ms + lifetime, ticket)
        local last = redis.call('ZREVRANGE', active, 0, 0, 'WITHSCORES')
        redis.call('PEXPIREAT', active, last[2])
    end
end
return ticket
