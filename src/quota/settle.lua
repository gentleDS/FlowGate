-- 每层窗口可以独立过期。只清理原票据，不把旧请求用量写入新窗口。
local ticket, actual = ARGV[1], tonumber(ARGV[2])
local settled = 0
for i = 1, #KEYS, 2 do
    redis.call('ZREM', KEYS[i+1], ticket)
    local estimate = redis.call('HGET', KEYS[i], ticket)
    if estimate then
        -- 负数表示无法确认实际用量，保留原预扣。
        if actual >= 0 then
            redis.call('HINCRBY', KEYS[i], 'tokens', actual - tonumber(estimate))
        end
        redis.call('HDEL', KEYS[i], ticket)
        settled = settled + 1
    end
end
return settled
