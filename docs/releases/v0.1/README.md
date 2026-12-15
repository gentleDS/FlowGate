# v0.1.0 · 单机网关和可重复的并发测试

## 怎么运行

检出 `v0.1.0`，在仓库根目录的 PowerShell 执行以下命令。首次构建需要网络，测试只通过容器内回环地址通信。

```powershell
docker build -t flowgate-dev:local -f deploy/Dockerfile.dev .
docker run --rm --network none -v "${PWD}:/src:ro" flowgate-dev:local sh scripts/check.sh
```

## 交接

| 入口 | 职责与约束 | 出错时先检查 |
|---|---|---|
| `src/gateway/main.cpp` | Muduo 负责两个 I/O 线程，Beast 增量解析 HTTP，应用凭据映射到交互或批处理 | 下游只接受 POST /v1/chat/completions。请求头 16 KiB，正文 1 MiB，收包限时 10 秒 |
| `src/scheduling/dispatcher.*` | 4 个独立工作线程，批处理并发最多 3。每队最多等 16 个任务。同时可调度时交互与批任务按 3 比 1 出队 | 429 代表队列满或上游拒绝。队列锁仅保护选择和记账。退出前等待已接收工作完成 |
| `src/http/relay.*` | 每个工作线程持有独立 curl handle，跨请求复用上游连接，保留 JSON 与 SSE 正文字节 | 上游提交前检查剩余时间。已开始输出的流遇错断开，不能补成功结束块 |
| `src/http/downstream.*` | 发送在所属 I/O 线程执行。积压包含待投递与 socket 写缓冲，256 KiB 暂停、排空到 64 KiB 以下恢复 | 超过 3 秒仍未恢复则中止。客户端断开通知工作线程，未运行的取消任务轮到时跳过 |
| `tests/` | dispatcher_test 用同步屏障控制并发；integration.py 启动真实网关和 mock_server.py | 测试键和模拟内容仅在本地进程使用。用 ctest --output-on-failure 查看失败断言 |

## 验证记录和限制

Linux amd64、GCC 12.2、Muduo v2.0.2、libcurl 7.88.1，Release 下单元和集成测试均通过，并用 CTest 连续重复 5 次。覆盖队列容量、执行顺序、批处理并发上限、认证、传输断流、首段即时送达、上游长连接、下游取消、正文限制。尚未做吞吐、慢读内存或长期稳定性结论。

本版只监听回环地址。每个下游连接一条请求，上游连接可复用。流式转发按字节传递，不做模型协议转换。工作线程采用阻塞 curl，最大上游并发受工作线程数限制。尚无集群配额、RPC 或持久化。下一版补 RPC 帧校验与控制链路。
