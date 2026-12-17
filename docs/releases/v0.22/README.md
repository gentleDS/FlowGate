# v0.22.0 网关 CPU 采样与火焰图复现

[火焰图](results/cpu.svg) · [折叠栈](results/cpu.folded) · [采样工具记录](results/profiler.txt)

## 如何复现

先构建根 README 中的开发镜像。在项目根目录使用 PowerShell 执行下方命令，结果保存在忽略提交的 out 目录。运行脚本只访问模拟模型，不读取生产密钥。

```powershell
docker build -t flowgate-profile:local -f deploy/Dockerfile.profile .
New-Item -ItemType Directory -Force ./out
docker run --rm --network none -v "${PWD}:/src:ro" -v "${PWD}/out:/results" flowgate-profile:local sh -ec 'cmake -S . -B /tmp/p -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DCMAKE_CXX_FLAGS=-fno-omit-frame-pointer && cmake --build /tmp/p -j4 --target flowgate && sh scripts/profile.sh /tmp/p/flowgate /results'
```

`scripts/profile.sh` 负责能力检查、生成折叠栈和 SVG。`tests/cpu_profile.py` 管理进程生命周期并生成 12 并发、192 条 8 MiB SSE 的合成负载。仅采样本次网关进程，原始采样数据保存在容器临时目录。可通过 docker run 的 `-e FG_PROFILER=...` 选择工具。

| 模式 | 行为 |
|---|---|
| auto | 默认。先检查用户态 cpu-clock 事件，无法使用时选择 gperftools |
| perf | 强制 perf record 以 499 Hz 和帧指针方式采集网关调用栈，权限检查失败直接退出 |
| gperftools | 以 500 Hz 采样网关进程，使用 google-pprof 生成折叠栈 |

正式采样或解析失败时脚本返回错误。只有预检查阶段可以自动切换工具。复用结果目录时应检查退出码，防止误读先前成功运行的文件。

## 本次结果

本机容器禁止 cpu-clock:u，已验证强制 perf 模式的失败路径以及自动选择 gperftools 的端到端过程。尚未在具备 perf 事件权限的 Linux 环境验证原生采样成功路径。本次折叠栈共 255 个样本，平坦样本中 write 占 36.5%，recv 占 18.0%，poll 占 12.2%。部分库符号缺失，样本仅供定位。低水位唤醒的时延收益使用 [v0.21 对照实验](../v0.21/README.md) 单独判断。
