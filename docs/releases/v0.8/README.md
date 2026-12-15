# v0.8.0 RPC 路由热更新与故障恢复

网关使用 `FG_UPSTREAM` 与 `FG_BACKUP` 定义两个同协议的模型副本，分别编号 0 和 1。控制端不接收模型凭据，不改变上游 URL。旧版命令行方式继续可用。

## 更新路由

在同一 Linux 网络命名空间中执行，网关配置 `FG_CONTROL_PORT=9100`，也可按 [v0.3](../v0.3/README.md) 启用 ZooKeeper。

```sh
printf '1 0 0 1\n' > routes.txt
/tmp/flowgate-build/flow-controller 9100 --routes routes.txt &
controller=$!
# 待控制端启动并收到节点上报后，切到第二个副本
printf '2 1\n' > routes.next && mv routes.next routes.txt
kill -HUP "$controller"
```

文件首项是递增版本号，其余为 1 至 64 个副本编号。文件上限 1024 字节。信号处理器只置位，控制端在主循环内解析并替换整份配置。首次加载失败会拒绝启动，运行期无效更新保持旧快照。网关约每秒同步一次，上报 `applied_revision` 表示本节点实际已应用的版本。回退策略需使用更高版本号重新发布。

## 选路和释放

- `src/control/routes.h` 以单个网关进程内的在途数除以快照中的出现次数，选择比值最低的副本。相同时按快照顺序轮转。未收到控制端快照时仅启用主端点。
- `src/gateway/main.cpp` 取得 RAII 租约后执行配额和转发。提前返回、异常和取消都释放在途数。已在转发的请求不会因路由更新而迁移或重放。
- 传输故障或上游 5xx 后暂停选择该端点。冷却从 5 秒逐次翻倍，最长 60 秒。到期后每个网关仅放行一个实际请求探测。旧一轮响应不能覆盖新一轮状态。全部不可用时返回 503。

`./scripts/integration.ps1` 的 7 组验证通过，包括双网关热切换、无效更新、控制端重启、ZooKeeper 重新发现、在途负载与单次探测。控制端与服务发现仍限本地回环，未验证跨主机运行。
