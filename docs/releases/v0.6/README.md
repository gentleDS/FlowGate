# v0.6.0 · 排队撤回和故障观测

旧版本要等工作线程取出任务才释放请求体。现在客户端断开时主动撤回等待任务，排队超时返回 504，队列满返回 429。运行中的请求仍由原工作线程负责，队列定时器无权写响应。断开客户端只能触发本地取消，不保证第三方服务立即停止计算。

| 配置 | 默认值 | 含义 |
|---|---:|---|
| FG_QUEUE_TIMEOUT_MS | 30000 | 从收完请求到开始执行的等待上限（毫秒），不超过总请求预算 |
| FG_REQUEST_TIMEOUT_MS | 30000 | 排队与请求上游共用的毫秒预算，入站收包另限 10 秒。连接建立、阻塞回调及下游清空也有独立超时 |
| FG_QUEUE_CAPACITY | 16 | 每队最多等待的条数，范围 1 至 1024，增大时需核算正文内存 |
| FG_METRICS_KEY | 未设置 | 设置独立密钥后可用 Bearer 鉴权访问 GET /metrics，禁止复用应用密钥 |

### 交接与不变量

- src/scheduling/dispatcher.cpp 用同一把锁保护取出与撤回。上限明确的短队列按票据线性查找，无需维护另一套迭代器索引。释放捕获对象时不持有队列锁。
- src/gateway/main.cpp 由连接所属的事件循环管理收包、排队定时器及断开。src/gateway/config.cpp 在启动前校验配置。src/gateway/metrics.cpp 只导出单进程计数，不带正文和用户标识。
- 同一快照满足 accepted_total = waiting + active + finished_total + queue_expired_total + queue_cancelled_total。finished_total 包括错误返回，不能作为成功率。rejected_total 是入队前的拒绝数，Redis 配额拒绝在出队后处理。

### 复现

按根 README 运行完整集成测试。另在开发镜像中执行以下命令做内存和未定义行为检测。

```sh
BUILD_TYPE=Debug JOBS=2 sh scripts/check.sh \
  -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer -fno-pie -Werror" \
  -DCMAKE_EXE_LINKER_FLAGS=-no-pie
ctest --test-dir /tmp/flowgate-build -R 'scheduling|lifecycle' --repeat until-fail:4 --output-on-failure
```

Release 7 组及 Debug ASan/UBSan 5 组通过，后者额外重复调度与生命周期测试 4 次。每次 1000 条任务竞争撤回与出队。网络用例将批处理名额占满，再验证拒绝、断连、过期、恢复和实际到达上游的次数。测试范围不包括生产流量或长期泄漏证明。
