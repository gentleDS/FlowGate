# v0.20.0 按供应商可用额度重选模型端点

## 适用场景

一条共享模型路由可连接两个或更多已授权的供应商。若第一家分配给本集群的 RPM、TPM 或并发额度耗尽，网关可以在发送模型请求前改选另一家。只在已确认模型语义、数据范围和费用允许跨供应商时开启。

使用 [模型目录](../v0.14/README.md) 并启用 Redis。给每家供应商挂载各自的凭据文件。在网关中设置 `FG_PROVIDER_ATTEMPTS=2`，表示含首次选择在内最多访问两家供应商的本地配额策略。允许 1 到 3，默认 1 保持原行为。未设置模型目录时只接受 1。以下目录中只有 shared 可跨供应商选择。

```text
provider FIRST 100 90000 20
provider SECOND 50 40000 10
model shared 120 100000 25
model private 20 20000 5
endpoint FIRST 2 https://a.example.com/v1/chat/completions shared private
endpoint FIRST 1 https://a2.example.com/v1/chat/completions shared
endpoint SECOND 1 https://b.example.com/v1/chat/completions shared
```

## 准入和结算

- `src/gateway/admission.cpp` 在工作线程中解析一次模型请求。每轮从模型允许、当前路由启用且健康的端点中选择，复用原始截止时间。
- 只有 Lua 明确返回供应商层拒绝才允许继续。此时三层都没有扣账。释放原端点的在途名额并排除同供应商的全部副本。每增加一次尝试最多多一次 Redis 预扣操作。
- 应用或模型超额直接返回 429，供应商均不满足时返回供应商层 429。Redis 不可用或预扣结果不确定时返回 503。预算通过后只提交一次转发，原样处理上游的 429 或中断，避免重复执行 Agent 调用。只对成功取得的票据结算。
- `tests/provider_test.py` 使用三个网关进程、两个独立上游凭据与同一 Redis，检查长流占满并发、RPM 耗尽、默认策略、专属模型限制、上游返回 429、账本和实际调用次数。
