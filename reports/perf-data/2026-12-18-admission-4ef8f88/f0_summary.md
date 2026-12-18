# RexDB 共享服务器去噪基准测试报告（B4 / dual-media）

> 试验进度：6/6 完成。

## 1. 实验配置与隔离参数

- **Suite / Mode**: `b4` / `dual-media`（交错顺序 `shm -> disk` × 3 轮）
- **CPU 核绑定**: Server=`unpinned`, Client=`unpinned`（宿主机总核数 `16`）
- **客户端模式**: `client_mode=process`（b4 mixed：process=每 worker 独立进程，thread=单进程 GIL 共享，用于量化客户端放大）
- **调度提权**: `boost_server=False`
- **负载门控 / 脏样本阈值**: `load1 <= 0.9 * ncpu`, `wa_max <= 15.0%`, `load_delta <= 0.5 * ncpu`
- **内存预算 / 预热**: `--max-memory-mb 256`, `warmup=5s`

## 2. 逐轮明细与噪声判定

| 轮次 | 组别 | 写吞吐 (pts/s) | 写 P99 (ms) | 读 QPS | 读 P99 (ms) | 读LAST P99 (ms) | 读AGG P99 (ms) | 窗口 | 数据时间倍率 | 窗口右端 max (ms) | wa_max (%) | load1 (前→后) | VmHWM (MiB) | 状态 |
|---:|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---|---:|---|
| 1 | `shm` | 1,088,270.2 | 3.37 | 7,286.5 | 2.06 | 0.36 | 2.27 | sliding | 4,579.6 | 1,765,952,820,000 | 0.0 | 0.11→3.03 | 114.06 | CLEAN |
| 1 | `disk` | 759,502.7 | 5.05 | 9,904.6 | 1.57 | 0.33 | 1.77 | sliding | 3,167.4 | 1,765,910,140,000 | 3.0 | 3.03→4.43 | 102.2 | CLEAN |
| 2 | `shm` | 1,071,208.6 | 3.25 | 7,089.1 | 2.11 | 0.38 | 2.31 | sliding | 4,480.0 | 1,765,949,800,000 | 0.0 | 4.43→5.54 | 113.75 | CLEAN |
| 2 | `disk` | 738,515.1 | 5.16 | 9,681.1 | 1.49 | 0.37 | 1.67 | sliding | 3,083.5 | 1,765,907,610,000 | 3.0 | 5.54→5.87 | 107.39 | CLEAN |
| 3 | `shm` | 1,048,074.3 | 3.65 | 7,157.3 | 2.21 | 0.37 | 2.45 | sliding | 4,383.7 | 1,765,946,870,000 | 0.0 | 5.87→6.16 | 104.66 | DIRTY (integrity(errors=4,rejected=0)) |
| 3 | `disk` | 710,962.0 | 5.43 | 9,312.4 | 1.64 | 0.39 | 1.83 | sliding | 2,969.1 | 1,765,904,160,000 | 2.0 | 5.75→5.82 | 99.3 | CLEAN |

## 3. CLEAN 样本中位数（Median）与四分位距（IQR）汇总

| 指标 | `shm` Median (IQR) | `disk` Median (IQR) | 差值 (`disk - shm`) |
|---|---:|---:|---:|
| `write_pts_per_sec` | 1,079,739.400 (8,530.800) | 738,515.100 (24,270.350) | -341,224.300 |
| `write_p50_ms` | 1.807 (0.030) | 2.762 (0.096) | +0.955 |
| `write_p95_ms` | 2.823 (0.011) | 4.220 (0.185) | +1.397 |
| `write_p99_ms` | 3.309 (0.057) | 5.160 (0.187) | +1.851 |
| `read_qps` | 7,187.800 (98.700) | 9,681.100 (296.100) | +2,493.300 |
| `read_p50_ms` | 0.254 (0.009) | 0.222 (0.014) | -0.032 |
| `read_p99_ms` | 2.085 (0.028) | 1.572 (0.075) | -0.513 |
| `read_last_qps` | 3,593.900 (49.300) | 4,840.600 (148.050) | +1,246.700 |
| `read_last_p50_ms` | 0.151 (0.002) | 0.149 (0.004) | -0.002 |
| `read_last_p99_ms` | 0.369 (0.007) | 0.369 (0.032) | +0.000 |
| `read_agg_qps` | 3,593.850 (49.350) | 4,840.600 (148.050) | +1,246.750 |
| `read_agg_p50_ms` | 0.870 (0.008) | 0.593 (0.017) | -0.277 |
| `read_agg_p99_ms` | 2.289 (0.022) | 1.775 (0.079) | -0.514 |
| `data_time_rate_x` | 4,529.810 (49.810) | 3,083.510 (99.145) | -1,446.300 |

> CLEAN 样本数：`shm` = 2/3，`disk` = 3/3。
> **双介质归因解读**：`shm` 反映纯引擎 + HTTP 协议栈开销，`disk - shm` 量化共享物理盘 `fsync`/I/O 噪声贡献。

## 4. 服务端 CPU 采样口径（仅记录归因用，不参与 CLEAN/DIRTY 判定）

- `noise.server_cpu.proc.avg/p95/max_pct`：服务端进程总占用，由 `/proc/<pid>/stat` 的 utime+stime 逐秒差分除以采样间隔得出，**一个核 = 100%**（多线程可超过 100%）；`busy_cores_avg/max` 为换算成忙碌核数的值（= pct/100）。
- `noise.server_cpu.cores.<N>.avg/max_pct`：所绑各核（`--server-cpus`，支持 `1,5,6,7`、`0-7`、`0-2,6`）的忙碌率，由 `/proc/stat` 的 `cpu<N>` 行逐秒差分得出；busy = user+nice+system+irq+softirq+steal（**不含 idle 与 iowait**），分母为同 8 个字段的差分之和。
- `noise.server_cpu.thread_last_cpu_avg_share`（可选）：服务端各线程按 `/proc/<pid>/task/<tid>/stat` 第 39 字段（processor）**最后一次运行所在核**的近似占比——采样时刻快照，非逐线程利用率。
- 每秒原始样本保存在 `summary.json` 各试验的 `noise.server_cpu.samples`（含 `ts_epoch_ms`）。归因口径（E5）：服务端 CPU 接近所绑核数 × 100% → CPU 饱和；CPU 明显未打满但读延迟仍高 → 引擎内竞争。
- `noise.active_files`：试验窗口内每秒请求一次 `GET /api/v1/metrics` 取 `active_files`（与 CPU 采样同一节拍，仅记录）。字段：`sample_count` / `sample_errors`（请求失败只计数，不影响试验与 CLEAN/DIRTY）／`first` / `last` / `min` / `max`；逐秒原始序列在 `noise.active_files.series`（含 `ts_epoch_ms`）。
- `noise.server_cpu.threads`：服务端按线程采样（每秒读 `/proc/<pid>/task/<tid>/stat` 的 utime+stime 差分 + `comm`，一个核 = 100%）。有名线程按 `comm` 归组（内核截断 15 字符：`rexdb-wal-committer`→`rexdb-wal-commit`、`rexdb-http-worker-N`→`rexdb-http-work`）；`comm` 等于进程名的线程归为 unnamed——**基线版本里周期 Compaction 的维护线程与 accept 循环线程没有命名，无法按名与主线程区分**；某个无名线程占用高时，结合它是否只在 Compaction 周期出现来判断（这是推测，不是实测）。`by_name[name].avg/max_pct` 为该组线程的合计占用，`count` 为组内最大并发线程数；`unnamed` 逐线程列出（tid、是否主线程、avg/max）。逐秒原始样本在 `noise.server_cpu.samples[*].threads`。
- `noise.client_cpu`：压测客户端进程树（驱动父进程 + 全部子进程，进程模式下即每个写/读 worker）每秒的合计 CPU（一个核 = 100%）。字段：`proc_count`（树内最大进程数）/ `total_pct.avg/p95/max` / `busy_cores_avg` / `samples`（逐秒原始值）；根进程不可读只计 `sample_errors`。**E5 用法：服务端总占用接近所绑核数 × 100% → CPU 饱和；`rexdb-flusher` 或无名线程（维护）接近 100% → 主要是刷盘或 Compaction 在占 CPU；客户端 CPU 接近其核数 × 100% 说明客户端自己成了瓶颈，读延迟数字不可信。**以上采样均只记录，不参与 CLEAN/DIRTY 判定。

| 轮次 | 组别 | 线程样本数 | 有名组 avg/max (%) | unnamed 线程 avg/max (%) |
|---:|---|---:|---|---|
| 1 | `shm` | 29 | rexdb-flusher:6.91/13.96(x1); rexdb-http-work:626.76/661.19(x64); rexdb-wal-commi:5.84/7.96(x1) | 4149(main):0/0; 4152:17.73/100.68; 4217:0/0 |
| 1 | `disk` | 29 | rexdb-flusher:4.06/12.96(x1); rexdb-http-work:457.37/539.24(x64); rexdb-wal-commi:10.45/11.97(x1) | 4272(main):0/0; 4275:17.73/100.68; 4340:0/0 |
| 2 | `shm` | 29 | rexdb-flusher:7.15/13.95(x1); rexdb-http-work:628.27/664.62(x64); rexdb-wal-commi:5.88/6.98(x1) | 4409(main):0/0; 4412:17.81/100.72; 4477:0/0 |
| 2 | `disk` | 29 | rexdb-flusher:4.16/11.96(x1); rexdb-http-work:455.76/521.58(x64); rexdb-wal-commi:10.78/11.96(x1) | 4534(main):0/0; 4537:17.74/100.68; 4607:0/0 |
| 3 | `shm` | 29 | rexdb-flusher:6.63/13.96(x1); rexdb-http-work:628.62/665.37(x64); rexdb-wal-commi:5.74/6.98(x1) | 4677(main):0.03/1; 4680:17.8/100.67; 4745:0/0 |
| 3 | `disk` | 29 | rexdb-flusher:3.78/10.96(x1); rexdb-http-work:456.45/526.05(x64); rexdb-wal-commi:10.88/11.96(x1) | 4801(main):0/0; 4804:17.87/100.63; 4883:0.03/1 |

| 轮次 | 组别 | af 样本数 | af 采样错误 | af min/max | af first/last |
|---:|---|---:|---:|---|---|
| 1 | `shm` | 0 | 30 | None/None | None/None |
| 1 | `disk` | 0 | 30 | None/None | None/None |
| 2 | `shm` | 0 | 30 | None/None | None/None |
| 2 | `disk` | 0 | 30 | None/None | None/None |
| 3 | `shm` | 0 | 30 | None/None | None/None |
| 3 | `disk` | 0 | 30 | None/None | None/None |

| 轮次 | 组别 | 样本数 | 进程 avg (%) | 进程 p95 (%) | 进程 max (%) | 忙碌核 avg/max | 各核 avg/max (%) |
|---:|---|---:|---:|---:|---:|---|---|
| 1 | `shm` | 29 | 658.93 | 765.8 | 771.42 | 6.589/7.714 | - |
| 1 | `disk` | 29 | 491.32 | 628.53 | 647.87 | 4.913/6.479 | - |
| 2 | `shm` | 29 | 660.47 | 766.52 | 782.19 | 6.605/7.822 | - |
| 2 | `disk` | 29 | 489.98 | 617.82 | 631.28 | 4.9/6.313 | - |
| 3 | `shm` | 29 | 660.57 | 761.4 | 781.9 | 6.606/7.819 | - |
| 3 | `disk` | 29 | 490.82 | 626.16 | 637.66 | 4.908/6.377 | - |
