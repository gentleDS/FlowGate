# v0.3.0 · 双网关与 ZooKeeper 动态发现

## 本地验收

先按仓库首页构建 flowgate-dev:local。然后在根目录 PowerShell 中运行：

```powershell
docker build -t flowgate-integration:local -f deploy/Dockerfile.integration .
./scripts/integration.ps1
```

脚本临时启动 ZooKeeper 3.9.3，测试容器共用它的隔离网络，结束后清理，不发布端口。Release 下 5 组 CTest 通过。其中 control 和 discovery 都启动两个网关、两个模拟上游，验证双实例状态上报、缓存路由、控制端切换。discovery 在不指定控制端口的情况下更换控制端口，验证重新发现。

## 维护入口

- 开启 CMake 选项 FLOWGATE_ZK 后，网关和控制端可设置 FG_ZOOKEEPER=127.0.0.1:2181。网关同时配置时优先使用注册中心。FG_PORT 可调整 HTTP 监听端口，FG_NODE 区分实例。
- src/control/registry.cpp 从 Krpc 注册代码改造，控制端注册临时端口节点。每 500 毫秒由独立线程刷新目录，挑选最小可用端口。注册中心异常时保留最近结果，空目录时断开控制连接。网关主循环通过 queueInLoop 切换 Link，旧回调通过弱引用失效。
- src/control/link.cpp 继续复用上次路由，替换控制端时需要更高的路由版本。控制端实例应维护一致的路由编号和版本。
- 仅在隔离的本地测试网络使用。当前端点限制为回环端口，沿用示例的开放 ACL，没有配置跨机器访问控制。动态发现针对控制服务，模型上游仍由网关本地配置。
- 下一步验证跨两个网关的应用 RPM 与 Token 预算。
