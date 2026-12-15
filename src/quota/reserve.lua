-- 单键原子准入。窗口从首笔成功请求开始，写入后固定 60 秒，不滑动续期。
-- KEYS[1] 为服务端选定的租户键；ARGV 为 RPM、TPM、估算用量。
local key = KEYS[1]
local max_requests, max_tokens, estimate = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local requests = tonumber(redis.call('HGET', key, 'requests') or '0')
local tokens = tonumber(redis.call('HGET', key, 'tokens') or '0')
if requests >= max_requests or tokens + estimate > max_tokens then
    return ''
end
if requests == 0 then
    local now = redis.call('TIME')
    redis.call('HSET', key, 'window', now[1] .. '-' .. now[2])
    redis.call('EXPIRE', key, 60)
end
local id = redis.call('HINCRBY', key, 'requests', 1)
redis.call('HINCRBY', key, 'tokens', estimate)
local ticket = redis.call('HGET', key, 'window') .. ':' .. id
redis.call('HSET', key, ticket, estimate)
return ticket
