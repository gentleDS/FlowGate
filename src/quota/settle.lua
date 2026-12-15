-- 已结算或跨窗口的迟到响应不会影响当前窗口。
local estimate = redis.call('HGET', KEYS[1], ARGV[1])
if not estimate then return 0 end
redis.call('HINCRBY', KEYS[1], 'tokens', tonumber(ARGV[2]) - tonumber(estimate))
redis.call('HDEL', KEYS[1], ARGV[1])
return 1
