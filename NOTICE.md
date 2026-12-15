# 源码与依赖记录

## Krpc

项目基于工作区中的 Krpc 源码快照改造 RPC 部分。来源目录为 `Krpc-main`，原目录没有 Git 提交记录。保留其 [GNU GPL v3 许可文本](src/rpc/COPYING)。改动日期和内容见各改造文件的注释。本仓库未放入原项目的目标文件、配置文件或旧版生成代码。

| 源文件 | 当前文件 | 复用与修改 |
|---|---|---|
| src/Krpcheader.proto | src/rpc/Krpcheader.proto | 保留包名和原有字段，新增请求关联、协议版本和方向 |
| src/Krpcchannel.cc、src/Krpcprovider.cc | src/rpc/frame.cpp | 复用长度前缀、网络字节序与序列化顺序，增加字段边界检查，统一响应帧 |
| src/zookeeperutil.cc | src/control/registry.cpp | 沿用临时节点和子节点枚举，改用专用线程定期刷新并处理会话失效 |

与旧式无请求 ID 的响应不互通。没有复制其他工作区项目的凭据、第三方构建产物或完整源代码树。

## 构建依赖

Muduo v2.0.2 通过开发镜像获取。Boost、libcurl、Protobuf 等由 Debian 提供。依赖的许可证保留在各自源代码或系统软件包中。
