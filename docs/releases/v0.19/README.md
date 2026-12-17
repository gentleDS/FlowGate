# v0.19.0 跨主机 RPC 双向 TLS

## 升级

两端使用 OpenSSL 3，按根 README 重建开发、集成和运行镜像。沿用 [端点与来源名单](../v0.11/README.md)。控制端绑定地址或网关名单中任一控制端地址不是 `127.0.0.1` 时，相关进程必须配置下列三个文件。所有链路使用同一个进程级策略。纯回环且三个变量均未设置时兼容本地明文。文件缺失、私钥和证书不匹配时进程拒绝启动。握手失败不会切换为明文。

| 环境变量 | PEM 内容 |
|---|---|
| FG_RPC_CA_FILE | 用于验证对端的专用信任根集合 |
| FG_RPC_CERT_FILE | 本端证书及中间证书链，叶证书在前 |
| FG_RPC_KEY_FILE | 本端对应私钥，进程只读，不支持交互式密码 |

示例使用两台主机各自的只读挂载。证书 IP SAN 必须覆盖对端实际看到的本机 IPv4 地址。网关使用 clientAuth，控制端使用 serverAuth。避免 NAT 造成证书地址不匹配。将私钥文件限制为服务账号可读，禁止将生产凭据放入项目目录。

```sh
# 两端分别设置路径，每台机器挂载自己的证书和密钥
export FG_RPC_CA_FILE=/run/flowgate/trust.pem
export FG_RPC_CERT_FILE=/run/flowgate/chain.pem
export FG_RPC_KEY_FILE=/run/flowgate/identity.key

# 控制端主机
FG_CONTROL_BIND=10.0.1.21 FG_GATEWAY_IPS=10.0.1.11 flow-controller 9100 1 0

# 网关主机，应用和模型凭据沿用已有配置
FG_CONTROL_PEERS=10.0.1.21:9100 flowgate
```

旧版跨机实例无法直接加入 TLS 链路。先保留可用的旧控制端，再部署独立 TLS 端口，逐台迁移网关并确认版本回报，最后移除旧端口。证书在进程启动时加载，轮换时先让双方信任新旧 CA，滚动替换证书后移除旧 CA。此处只保护控制 RPC，ZooKeeper、Redis 和网关 HTTP 入口仍需独立的网络与访问控制。ZooKeeper 当前使用开放 ACL。节点名是业务上报字段，不作为证书身份。

## 实现与验证

`src/rpc/transport.cpp` 由每条 Muduo 连接独占，内存 BIO 驱动 TLS 1.3，解密后复用已有半帧解码器。握手限时 3 秒，积压密文、解密缓冲和待发送缓冲分别限制在 256 KiB。连接关闭后 Link 在 1 到 16 秒之间指数退避，匹配到有效响应 ID 后重置。TCP 建连失败沿用 Muduo Connector 的重试。失联时保留已有路由快照。

- `tests/tls_test.py` 验证真实网关与控制端同步、跨记录半帧和连续多帧，覆盖未受信任证书、双方 IP 不匹配、缺少证书、私钥不匹配和明文拒绝。
- `python tests/network_test.py` 在七个临时容器中验证远端发现、双向 TLS、来源限制和路由切换。仅交换临时公钥证书。测试自签身份不可用于部署。
- `FG_BUILD_IMAGE` 可选指定本地集成镜像，供集成脚本、跨容器验证和 Compose 构建使用。
