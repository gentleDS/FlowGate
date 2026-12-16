# v0.13.0 异步上游连接池与分阶段超时

- `src/http/relay.cpp` 的独立线程独占 libcurl Multi、easy handles 和连接缓存。提交时唤醒事件循环。总连接和空闲缓存数量以进程在途上限为界，闲置超过 60 秒的连接不再复用。活跃期间轮询最多等待 20 毫秒。
- `src/scheduling/dispatcher.cpp` 的名额从出队保留至完成回调结束，覆盖异步等待。业务线程负责准入和 Redis 结算。完成回调优先于新任务，即使所有在途名额均被占用也能释放资源。
- `src/http/downstream.cpp` 超过高水位时暂停对应的 easy handle，低水位后恢复。回调重投时只对实际接收的字节解析 usage，保护 SSE 顺序。流中断直接关连接。

| 环境变量 | 含义 |
|---|---|
| FG_WORKERS | 业务线程数，默认 4 |
| FG_MAX_INFLIGHT | 进程内总在途上限，默认与业务线程数相同，最大 4096。应用与批量并发以此为上界 |
| FG_CONNECT_TIMEOUT_MS | 建连超时，默认 2000 |
| FG_FIRST_BYTE_TIMEOUT_MS | 从开始上游转发至首段正文的时限，省略时仅受总时限约束 |
| FG_IDLE_TIMEOUT_MS | 正文相邻数据块的空闲时限，省略时仅受总时限约束。下游暂停期间单独限制慢读 |
| FG_REQUEST_TIMEOUT_MS | 包括排队的总时限，默认 30000 |

`tests/async_test.py` 使用一个业务线程、九个名额同时保持八条批量 SSE，检查额外批量请求排队超时、在线请求通过、取消释放名额、首段超时和流中断。Debug ASan/UBSan 构建六组通过。这是并发行为验证，不能用于推算吞吐。
