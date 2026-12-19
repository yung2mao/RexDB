# RexDB 共享服务器去噪基准测试报告（B4 / shm-only）

> 试验进度：6/6 完成。

## 1. 实验配置与隔离参数

- **Suite / Mode**: `b4` / `shm-only`（交错顺序 `shm-thread -> shm-process` × 3 轮）
- **CPU 核绑定**: Server=`0,1,2,3`, Client=`4,5,6,7`（宿主机总核数 `16`）
- **客户端模式**: `client_mode=process`（b4 mixed：process=每 worker 独立进程，thread=单进程 GIL 共享，用于量化客户端放大）
- **调度提权**: `boost_server=False`
- **负载门控 / 脏样本阈值**: `load1 <= 0.25 * ncpu`, `wa_max <= 15.0%`, `load_delta <= 0.25 * ncpu`
- **内存预算 / 预热**: `--max-memory-mb 256`, `warmup=5s`

## 2. 逐轮明细与噪声判定

| 轮次 | 组别 | 写吞吐 (pts/s) | 写 P99 (ms) | 读 QPS | 读 P99 (ms) | 读LAST P99 (ms) | 读AGG P99 (ms) | 窗口 | 数据时间倍率 | 窗口右端 max (ms) | wa_max (%) | load1 (前→后) | VmHWM (MiB) | 状态 |
|---:|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---|---:|---|
| 1 | `shm-thread` | 755,874.7 | 11.21 | 643.9 | 20.16 | 10.30 | 22.87 | sliding | 2,111.8 | 1,766,067,880,000 | 0.0 | 3.94→5.81 | 120.32 | CLEAN |
| 1 | `shm-process` | 1,070,113.9 | 11.90 | 569.9 | 44.66 | 10.46 | 50.92 | sliding | 3,004.2 | 1,766,175,600,000 | 0.0 | 3.83→9.03 | 148.55 | DIRTY (load_spike=+5.2>4.0) |
| 2 | `shm-thread` | 799,794.8 | 10.61 | 682.0 | 18.79 | 9.67 | 21.58 | sliding | 2,229.9 | 1,766,082,040,000 | 0.0 | 3.92→5.61 | 131.0 | CLEAN |
| 2 | `shm-process` | 1,124,029.2 | 11.98 | 635.8 | 36.99 | 9.43 | 42.03 | sliding | 3,185.5 | 1,766,197,360,000 | 0.0 | 3.7→8.66 | 155.43 | DIRTY (load_spike=+4.96>4.0) |
| 3 | `shm-thread` | 714,586.7 | 12.19 | 607.5 | 23.02 | 10.90 | 26.03 | sliding | 2,003.8 | 1,766,054,960,000 | 0.0 | 3.76→4.86 | 122.88 | CLEAN |
| 3 | `shm-process` | 1,143,050.6 | 12.20 | 572.7 | 39.73 | 9.95 | 46.16 | sliding | 3,222.7 | 1,766,201,850,000 | 0.0 | 3.85→9.39 | 162.46 | DIRTY (load_spike=+5.54>4.0) |

## 3. CLEAN 样本中位数（Median）与四分位距（IQR）汇总

| 指标 | `shm-thread` Median (IQR) | `shm-process` Median (IQR) | 差值 (`shm-process - shm-thread`) |
|---|---:|---:|---:|
| `write_pts_per_sec` | 755,874.700 (42,604.050) | 0.000 (0.000) | -755,874.700 |
| `write_p50_ms` | 4.002 (0.228) | 0.000 (0.000) | -4.002 |
| `write_p95_ms` | 8.378 (0.564) | 0.000 (0.000) | -8.378 |
| `write_p99_ms` | 11.209 (0.789) | 0.000 (0.000) | -11.209 |
| `read_qps` | 643.900 (37.250) | 0.000 (0.000) | -643.900 |
| `read_p50_ms` | 5.259 (0.200) | 0.000 (0.000) | -5.259 |
| `read_p99_ms` | 20.160 (2.116) | 0.000 (0.000) | -20.160 |
| `read_last_qps` | 321.900 (18.650) | 0.000 (0.000) | -321.900 |
| `read_last_p50_ms` | 3.142 (0.116) | 0.000 (0.000) | -3.142 |
| `read_last_p99_ms` | 10.305 (0.615) | 0.000 (0.000) | -10.305 |
| `read_agg_qps` | 321.900 (18.650) | 0.000 (0.000) | -321.900 |
| `read_agg_p50_ms` | 8.259 (0.421) | 0.000 (0.000) | -8.259 |
| `read_agg_p99_ms` | 22.866 (2.224) | 0.000 (0.000) | -22.866 |
| `data_time_rate_x` | 2,111.800 (113.070) | 0.000 (0.000) | -2,111.800 |

> CLEAN 样本数：`shm-thread` = 3/3，`shm-process` = 0/3。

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
| 1 | `shm-thread` | 118 | rexdb-flusher:4.27/11.96(x1); rexdb-http-work:208.17/285.96(x64); rexdb-wal-commi:2.96/4.98(x1) | 5236(main):0.01/1; 5239:19.86/100.63; 5310:0/0 |
| 1 | `shm-process` | 118 | rexdb-flusher:6.82/12.96(x1); rexdb-http-work:340.41/384.77(x64); rexdb-wal-commi:2.3/3.99(x1) | 7129(main):0.01/1; 7132:31.09/100.68; 7200:0/0 |
| 2 | `shm-thread` | 118 | rexdb-flusher:4.37/10.96(x1); rexdb-http-work:201.55/289(x64); rexdb-wal-commi:3.04/4.98(x1) | 11883(main):0.01/1; 11886:20.4/101.67; 11955:0/0 |
| 2 | `shm-process` | 118 | rexdb-flusher:6.92/12.96(x1); rexdb-http-work:340.31/383.7(x64); rexdb-wal-commi:2.38/3.99(x1) | 13721(main):0.01/1; 13724:30.17/100.66; 13792:0/0 |
| 3 | `shm-thread` | 118 | rexdb-flusher:4.26/11.96(x1); rexdb-http-work:212.5/298.96(x64); rexdb-wal-commi:2.91/4.98(x1) | 18064(main):0.01/1; 18067:25.44/100.66; 18136:0/0 |
| 3 | `shm-process` | 118 | rexdb-flusher:7.32/13.95(x1); rexdb-http-work:338.41/380.8(x64); rexdb-wal-commi:2.37/3.99(x1) | 19762(main):0.01/1; 19765:30.92/99.69; 19833:0/0 |

| 轮次 | 组别 | af 样本数 | af 采样错误 | af min/max | af first/last |
|---:|---|---:|---:|---|---|
| 1 | `shm-thread` | 0 | 120 | None/None | None/None |
| 1 | `shm-process` | 0 | 120 | None/None | None/None |
| 2 | `shm-thread` | 0 | 120 | None/None | None/None |
| 2 | `shm-process` | 0 | 120 | None/None | None/None |
| 3 | `shm-thread` | 0 | 120 | None/None | None/None |
| 3 | `shm-process` | 0 | 120 | None/None | None/None |

| 轮次 | 组别 | 样本数 | 进程 avg (%) | 进程 p95 (%) | 进程 max (%) | 忙碌核 avg/max | 各核 avg/max (%) |
|---:|---|---:|---:|---:|---:|---|---|
| 1 | `shm-thread` | 118 | 235.75 | 353.71 | 359.73 | 2.358/3.597 | 0:58.88/100; 1:57.02/100; 2:58.71/100; 3:57.97/99.01 |
| 1 | `shm-process` | 118 | 381.1 | 389.92 | 392.47 | 3.811/3.925 | 0:95.69/100; 1:94.67/100; 2:95.75/100; 3:94.41/100 |
| 2 | `shm-thread` | 118 | 229.82 | 341.23 | 363.83 | 2.298/3.638 | 0:56.1/100; 1:58.39/100; 2:56.22/100; 3:55.64/100 |
| 2 | `shm-process` | 118 | 380.22 | 389.48 | 390.6 | 3.802/3.906 | 0:95.31/100; 1:95.14/100; 2:94.55/100; 3:94.52/100 |
| 3 | `shm-thread` | 118 | 245.54 | 360.95 | 368.71 | 2.455/3.687 | 0:62.47/100; 1:60.51/100; 2:58.88/99; 3:60.53/100 |
| 3 | `shm-process` | 118 | 379.49 | 388.67 | 389.81 | 3.795/3.898 | 0:94.01/100; 1:95.05/100; 2:94.3/99.02; 3:95.51/100 |
