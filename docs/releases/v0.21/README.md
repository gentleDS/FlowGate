# v0.21.0 SSE 背压恢复与下游分块写入

## 改动

`src/http/downstream.cpp` 在 Muduo 的 I/O 线程统计应用暂存和套接字待发字节数。积压达到 256 KiB 附近时，拒收整个 HTTP 块并暂停该流。当积压从 64 KiB 以上降至该值或以下，且流仍处于暂停状态时，释放锁再通知 `Relay::wake()`。快速客户端无需额外唤醒。

`src/http/relay.cpp` 使用 `curl_multi_wakeup` 打断等待。仅 curl 线程调用 `curl_easy_pause` 恢复上游。原来的超时和低水位复查仍保留。分块长度、正文、结尾在同一次加锁中写入下游暂存区，省去每块中间字符串。暂停时不保存 curl 的临时指针，恢复重放时完整写入一次。额外验证 204、304、空 200 和下一条 JSON 响应共用一条连接时的报文边界。

## 对照结果

本机 Linux Docker 容器，断网，两个 Release 构建使用相同工具链。单客户端在连接前将接收缓冲请求值设为 32 KiB。模拟上游持续发送 512 个 16 KiB 事件和 DONE。客户端先暂停，等指标确认网关已触发背压后再开始计时，逐块核对全部字节，读到响应结束停止计时。共 8 轮，交替运行顺序，每次启动先预热一条，再采 5 条，每格 40 条，最近秩计算分位数。

| 对照 | 版本 | P50 ms | P95 ms | 最大 ms |
|---|---|---:|---:|---:|
| [版本比较](recovery.csv) | v0.20.0 | 545.125 | 625.808 | 645.804 |
| 同上 | v0.21.0 | 3.446 | 5.408 | 45.149 |
| [单独验证唤醒](wake.csv) | v0.21.0 关闭低水位唤醒 | 564.668 | 625.449 | 645.095 |
| 同上 | v0.21.0 开启低水位唤醒 | 3.359 | 5.322 | 5.615 |

旧版每条流多次暂停，空闲事件循环单次最多等待 20 ms。保留新分块写入但关闭唤醒后，延迟又回到旧版附近，说明主动唤醒是这组负载的主要收益。测试刻意放大了单条大流反复暂停的等待成本。真实并发时其他网络活动也能唤醒循环。数据仅表示恢复读取到读完的时长，不能用于推算模型首字延迟、普遍吞吐或线上容量。

## 复现

在同一 Linux 环境分别构建两个版本。下例假设当前目录是 v0.21 源码，旧版已从标签解包到临时目录。两版都使用默认关闭 Redis 和 ZooKeeper 的构建。

```sh
cmake -G Ninja -S /tmp/before -B /tmp/old -DBUILD_TESTING=OFF -DCMAKE_BUILD_TYPE=Release
cmake -G Ninja -S . -B /tmp/new -DBUILD_TESTING=OFF -DCMAKE_BUILD_TYPE=Release
cmake --build /tmp/old -j4 --target flowgate
cmake --build /tmp/new -j4 --target flowgate
python3 tests/stream_recovery.py /tmp/old/flowgate /tmp/new/flowgate /tmp/recovery.csv
```

第二组在独立临时源码副本里将 `Downstream::onProgress` 的 `if (wake)` 改为 `if (wake && false)`，以同样参数构建后替代第一项二进制。两份 CSV 的 before 和 after 顺序与各组表格一致。
