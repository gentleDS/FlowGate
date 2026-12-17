# v0.18.0 应用密钥与调度策略热更新

网关收到 SIGHUP 后，后台线程重新读取 FG_APPS_FILE 和应用密钥文件。支持增删应用、调整队列和并发上限、更新 RPM 与 TPM、轮换密钥。默认双应用模式同样支持重新读取密钥文件。环境变量固定在进程启动时。上游目录、全局线程数、监控密钥等变更仍需重启。

1. 将新文件写入同一文件系统的临时路径，校验后原子替换原文件。不要在半写入状态发送更新信号。
2. 对网关进程执行 `kill -HUP "$gateway_pid"`。Docker Compose 实例可用 `docker compose kill -s SIGHUP gateway`。若使用单文件挂载，宿主机的原子替换可能不会更新容器内旧挂载，建议挂载父目录并核对容器内文件。
3. 检查 stderr 的 application update applied 或 application update rejected。读取失败、密钥重复等错误保留之前全部配置。对多个网关逐个更新，期间各自使用本机已加载的版本。

`src/gateway/config.cpp` 先在锁外解析，发布时和鉴权入队互斥。`src/scheduling/dispatcher.cpp` 按应用 ID 复用槽位，重排行不会重置计数。旧任务持有入队时的预算，调低并发不会取消在途任务，等待任务按新并发上限出队。删除应用只阻止新准入。已有等待任务时禁止给该应用切换优先级组。

11 组集成测试通过。tests/reload_test.py 在 SSE 期间轮换密钥、调整上限、增删和重排应用，并验证错误更新不影响当前配置。
