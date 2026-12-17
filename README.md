# FlowGate · 分布式大模型 API 网关与请求调度系统

面向在线对话、Agent 和离线批处理的 C++20 网关。多个应用使用独立密钥共享模型上游，按应用控制并发、排队和请求预算，支持 HTTP/1.1 与 SSE。

**当前版本 v0.23.0** · [集群负载选路、任务取消与配额治理](docs/releases/v0.23/README.md) · 已编译，待功能验收

| 入口 | 工作内容 |
|---|---|
| flowgate | Muduo 接入 → 应用凭据 → 有界队列 → 可选 Redis 配额 → libcurl Multi 异步连接池 → SSE 分块转发 |
| flow-controller | Krpc 状态上报与版本化路由下发，支持双向 TLS、ZooKeeper 发现、多控制端连接和热更新 |
| flowbench | 真实 HTTP 请求回放，比较在线与批量任务的首事件等待 |

项目在单机多进程和独立容器网络下验证，默认使用可控模拟上游。生产容量与真实模型首字延迟尚未测定。

- [开发计划和各版本验收标准](docs/PLAN.md)
- [应用和密钥热更新](docs/releases/v0.18/README.md) · [多模型配置](docs/releases/v0.14/README.md) · [供应商额度重选](docs/releases/v0.20/README.md)
- [远程 RPC 双向 TLS](docs/releases/v0.19/README.md) · [混合调度实验](docs/releases/v0.17/README.md) · [流式慢读对照](docs/releases/v0.21/README.md)

<details>
<summary>逐版变更与验收记录</summary>

- [v0.1.0 单机网关、调度器和测试记录](docs/releases/v0.1/README.md)
- [v0.2.0 Krpc 控制链路与路由快照](docs/releases/v0.2/README.md)
- [v0.3.0 双网关与 ZooKeeper 集成测试](docs/releases/v0.3/README.md)
- [v0.4.0 Redis Lua 跨网关请求与 Token 配额](docs/releases/v0.4/README.md)
- [v0.5.0 本地混合负载实验](docs/releases/v0.5/README.md)
- [v0.6.0 并发撤回和 Prometheus 格式计数器](docs/releases/v0.6/README.md)
- [v0.7.0 双向连接复用与流式背压](docs/releases/v0.7/README.md)
- [v0.8.0 RPC 路由热更新与故障恢复](docs/releases/v0.8/README.md)
- [v0.9.0 应用级并发隔离与共享配额](docs/releases/v0.9/README.md)
- [v0.10.0 跨网关并发限制与名额回收](docs/releases/v0.10/README.md)
- [v0.11.0 多控制端同步与跨容器服务发现](docs/releases/v0.11/README.md)
- [v0.12.0 慢客户端背压与低水位恢复](docs/releases/v0.12/README.md)
- [v0.13.0 异步上游连接池与分阶段超时](docs/releases/v0.13/README.md)
- [v0.14.0 多模型选路与三层配额](docs/releases/v0.14/README.md)
- [v0.15.0 服务变更通知、快照恢复与主动探测](docs/releases/v0.15/README.md)
- [v0.16.0 请求追踪、优雅停机和容器部署](docs/releases/v0.16/README.md)
- [v0.17.0 混合负载与流式 CPU 采样](docs/releases/v0.17/README.md)
- [v0.18.0 应用密钥与调度策略热更新](docs/releases/v0.18/README.md)
- [v0.19.0 跨主机 RPC 双向 TLS](docs/releases/v0.19/README.md)
- [v0.20.0 按供应商可用额度重选模型端点](docs/releases/v0.20/README.md)
- [v0.21.0 SSE 背压恢复与下游分块写入](docs/releases/v0.21/README.md)
- [v0.22.0 网关 CPU 采样与火焰图复现](docs/releases/v0.22/README.md)
- [v0.23.0 集群负载选路、任务取消与配额治理](docs/releases/v0.23/README.md)

</details>

[源码复用记录](NOTICE.md)

## 从源码验证

在仓库根目录使用 Docker Desktop 的 Linux 引擎。v0.19 起需要 OpenSSL 3，已有开发和集成镜像请按顺序重新构建。测试环境不需要真实模型、密钥或 GPU。

```powershell
docker build -t flowgate-dev:local -f deploy/Dockerfile.dev .
docker run --rm --network none -v "${PWD}:/src:ro" flowgate-dev:local sh scripts/check.sh
```

完整集成验证在上述基础上执行以下命令。双网关、控制端、模拟模型、Redis 和 ZooKeeper 全部只使用临时容器中的回环网络。

```powershell
docker build -t flowgate-integration:local -f deploy/Dockerfile.integration .
./scripts/integration.ps1
```

跨容器控制端切换与远程 Redis 验证可运行 `python tests/network_test.py`。非回环 RPC 必须同时配置 [双向 TLS](docs/releases/v0.19/README.md) 和 [网络端点名单](docs/releases/v0.11/README.md)。

## 容器运行

准备密钥和完整模型端点后运行 `docker compose up -d --build`。详见 [运行镜像、健康检查和停机](docs/releases/v0.16/README.md)。

## 手动试用

在同一 Linux 环境中运行。容器内可执行 `sh scripts/check.sh` 生成下方可执行文件。默认监听 127.0.0.1:8080，固定上游为 127.0.0.1:9001。下面的字符串仅用于模拟服务。

```sh
python3 tests/mock_server.py &
FG_CHAT_KEY=chat FG_BATCH_KEY=batch FG_UPSTREAM_KEY=mock-upstream /tmp/flowgate-build/flowgate &
curl -N http://127.0.0.1:8080/v1/chat/completions -H 'Authorization: Bearer chat' \
  -H 'Content-Type: application/json' -d '{"stream":true}'
```

服务仅透传同协议请求，`FG_UPSTREAM` 指定完整 HTTP(S) 端点，`FG_UPSTREAM_KEY` 由服务端注入。默认模式的两个应用密钥必须非空且不同。更多应用可配置 [FG_APPS_FILE](docs/releases/v0.9/README.md)。请勿在仓库、日志或命令历史中放置生产凭据。
