# v0.14.0 多模型选路与三层配额

启用 FLOWGATE_REDIS 和 FG_REDIS_PORT，设置 FG_MODELS_FILE 指向如下配置。保留旧应用鉴权方式。模型目录与 FG_UPSTREAM、FG_BACKUP 及其密钥互斥。

```text
# provider 或 model 后面依次为 ID、RPM、TPM、集群并发上限
provider CLOUD 100 90000 20
model fast 80 60000 16
model deep 40 50000 8
# endpoint 后面依次为供应商、权重、完整端点、支持的模型列表
endpoint CLOUD 2 https://a.example.com/v1/chat/completions fast deep
endpoint CLOUD 1 https://b.example.com/v1/chat/completions fast
```

- 先声明供应商及模型，再绑定端点。供应商 ID 使用大写字母、数字、下划线。通过 FG_PROVIDER_CLOUD_KEY_FILE 或 FG_PROVIDER_CLOUD_KEY 提供凭据。相同密钥只能归属同一供应商。
- 客户端 JSON 的 model 必须匹配已配置的模型名称，重复顶层字段拒绝。端点按声明顺序从 0 编号，权重之和最多 64。RPC 快照替换全局权重，选路仍限制在支持该模型的节点内。配置变更需同步所有网关的编号。
- src/quota/reserve.lua 先检查应用、模型、供应商三层预算，再统一扣账。任何一层拒绝时均不扣其他层额度。只支持单个 Redis 实例，不能直接用于跨槽分片。预扣采用输入字节数和输出限制估算，收到 usage 时逐层对账。
- 上游 429 或 503 携带有效 Retry-After 时透传秒数，当前网关暂停选择该端点，最长 1 小时。不会自动重放已发出的请求。供应商预算不足时直接拒绝当前请求。

完整集成 9 组通过。两个网关、两个应用和两个模型共享供应商上限，验证命中正确节点、用量对账以及拒绝时无额外扣款。
