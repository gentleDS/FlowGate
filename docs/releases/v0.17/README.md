# v0.17.0 可复现实验

[原始 CSV](results/mixed.csv) · [火焰图](results/cpu.svg) · [折叠栈](results/cpu.folded)

Linux 6.6.114.1 WSL2，Docker 无外网，24 个可见逻辑 CPU。Release 下每组 12 轮，每轮同时发 10 条批量请求，30 ms 后每隔 10 ms 发一条在线请求共 6 条。轮换组顺序。模拟模型分别延迟 150 和 15 ms，网关固定四个在途名额和四个业务线程。每组 192/192 成功。以实际发起到首条完整 SSE 内容计时，按最近秩统计。

| 模式 | 在线 P95 ms | 批量 P95 ms |
|---|---:|---:|
| 直连，无网关并发限制 |15.699|152.227|
| FIFO |441.421|535.344|
| 加权 3 比 1 |205.615|649.331|
| 加权并预留一个在线名额 |149.674|693.687|

相对 FIFO，在线降低 66.09%，批量增加 29.58%。这是特定合成突发的取舍，不代表真实模型首 Token 延迟或生产容量。每组只有 72 个在线样本。

另用 12 个并发客户端请求 192 条 8 MiB SSE。当前容器禁止 perf 的 task-clock，改用 gperftools 500 Hz 采样网关，获得 249 个样本。write 占平坦样本 34.9%，recv 占 17.3%。样本有限，系统库部分符号缺失，仅作为后续分析线索。

在仓库根目录挂载为 /src，结果目录可写。开发镜像执行第一组，基于 deploy/Dockerfile.profile 的镜像执行第二组。

```sh
cmake -S . -B /tmp/b -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF
cmake --build /tmp/b -j4
python3 tests/benchmark.py /tmp/b /results/mixed.csv

cmake -S . -B /tmp/p -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DCMAKE_CXX_FLAGS=-fno-omit-frame-pointer
cmake --build /tmp/p -j4 --target flowgate
sh scripts/profile.sh /tmp/p/flowgate /results
```
