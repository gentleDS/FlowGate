# v0.16.0 请求追踪、优雅停机和容器部署

## 启动

按仓库首页构建 flowgate-dev:local 和 flowgate-integration:local。将三个独立的凭据分别放入仓库根目录下已忽略的 secrets/chat、secrets/batch、secrets/upstream。容器内 UID 65532 需要有读取权限。不要把真实凭据提交到仓库。

```sh
export FG_UPSTREAM=https://model.example.com/v1/chat/completions
docker compose up -d --build
curl -fsS http://127.0.0.1:8080/readyz
docker compose down
```

将示例 URL 改为你的 Chat Completions 端点。默认仅发布宿主机回环端口，FG_HOST_PORT 可修改端口。示例使用两个应用密钥和一个上游，未默认启动 Redis 或 ZooKeeper。运行镜像启用了二者的构建选项，部署多实例时另按前两版配置所需网络和挂载。

## 运行行为

- GET /healthz 返回进程存活状态，GET /readyz 在排空或无可用路由时返回 503。就绪探针不代表模型、Redis 或凭据已完成真实调用验证。
- 每个完整的 Chat Completions 请求由网关生成 X-Request-ID，转发给上游并回传给客户端。FG_ACCESS_LOG=1 打开有界异步 JSON 访问日志。满 4096 条后丢弃新日志。elapsed_us 从收到完整请求算起，complete 表示响应转发完成或本地返回错误，不表示客户端已读完。日志不包含凭据和正文。
- SIGINT 或 SIGTERM 触发排空。停止接收新业务，保留已受理任务，FG_DRAIN_SECONDS 默认 30。超时关闭连接，另留两秒回收，仍未完成时进程以 1 退出。容器停止宽限需覆盖两段时间。

## 验证

集成验证 10 组通过。tests/drain_test.py 发送 SIGTERM 后检查就绪状态、新请求 503、SSE 正常终止及访问日志。构建镜像后可用 python tests/compose_test.py 通过临时凭据验证容器密钥、宿主机入口、健康检查与追踪。本次使用模拟服务，不访问外部模型。
