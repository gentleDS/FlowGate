# v0.9.0 应用级并发隔离与共享配额

多个应用可以共享上游 API Key。各客户端只拿自己的网关密钥，不能通过请求正文选择优先级、队列和计费身份。原有 `FG_CHAT_KEY` 和 `FG_BATCH_KEY` 双应用配置继续可用。

## 三个应用的配置示例

将下面的文本保存为 `apps.conf`，不要在文件中填写密钥。

```text
# ID       类型    最大并发  等待上限  RPM  TPM
SEARCH     chat    2         6         80   80000
SUPPORT    chat    2         6         40   40000
INDEX      batch   1         4         20   30000
```

使用已启用 Redis 的构建，启动前准备各应用的独立密钥文件和共享上游凭据文件。以下路径为示例。上游地址指定完整的 Chat Completions 端点。

```sh
FG_APPS_FILE=./apps.conf FG_REDIS_PORT=6379 \
FG_APP_SEARCH_KEY_FILE=/run/secrets/search \
FG_APP_SUPPORT_KEY_FILE=/run/secrets/support \
FG_APP_INDEX_KEY_FILE=/run/secrets/index \
FG_UPSTREAM_KEY_FILE=/run/secrets/provider \
FG_UPSTREAM=https://model.example.com/v1/chat/completions \
/tmp/flowgate-build/flowgate
```

- 应用 ID 限 1 至 48 个大写字母、数字或下划线，最多 256 个应用。使用 `FG_APP_<ID>_KEY` 或对应文件。重复 ID、重复凭据、缺失密钥或超出进程上限时拒绝启动。变更后重启生效。
- 应用表与旧双密钥配置、全局 RPM/TPM、FIFO 对照模式互斥。未启用 Redis 时各行最后两列必须填 0。启用后两列必须为正数，所有网关须使用一致的应用 ID 和预算。
- 客户端仍使用 `POST /v1/chat/completions` 和 `Authorization: Bearer <应用密钥>`。启用预算时必须指定 `max_tokens` 或 `max_completion_tokens`。多候选输出上限乘以 `n`，默认 1，范围 1 至 1000。

## 资源归属

1. `src/gateway/config.cpp` 启动时将凭据映射到应用下标。只有稳定 ID 参与 Redis 键名，轮换应用密钥不会重置同一窗口。
2. `src/scheduling/dispatcher.cpp` 同时检查组和应用的等待上限。在线与批量按权重选组，同组跳过并发已满的应用，其余优先选择最近最少获得执行机会的应用，同一应用按 FIFO 执行。队列满时返回 429，排队超时返回 504。并发与排队上限按网关进程独立计算，未提供集群全局并发上限。
3. `src/quota` 在工作线程用 Redis Lua 按应用共享 60 秒固定窗口。请求字节数加输出上限是预留估算。成功观测到 usage 后校正，缺失用量、断流和未知结果保留预留至窗口结束。Redis 失联时拒绝需要配额的请求，返回 503。

验证入口为 `./scripts/integration.ps1`。调度用例覆盖同级公平、跳过满载应用、撤回后释放等待名额。配额用例启动两个使用同一应用表的网关与独立 Redis，检查在线应用间额度隔离、同一应用跨实例共享限额和多候选预留。

本版 Release 7 组通过。未启用可选服务的 Debug 构建使用 `-Werror`、ASan 与 UBSan，通过基础用例，调度和生命周期各追加 4 次重复验证。
