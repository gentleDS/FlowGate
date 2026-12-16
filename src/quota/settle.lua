-- 名额独立于分钟窗口。即使预算已经过期也必须按原票据归还。
local ticket, actual, cap = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
if cap > 0 then
    redis.call('ZREM', KEYS[2], ticket)
end
local estimate = redis.call('HGET', KEYS[1], ticket)
if not estimate then return 0 end
-- 负值表示无法确定用量，保留预扣金额，只清理票据。
if actual >= 0 then
    redis.call('HINCRBY', KEYS[1], 'tokens', actual - tonumber(estimate))
end
redis.call('HDEL', KEYS[1], ticket)
return 1
