# RexDB 共享服务器去噪基准测试报告（B4 / shm-only）

> 试验进度：3/3 完成。

## 1. 实验配置与隔离参数

- **Suite / Mode**: `b4` / `shm-only`（交错顺序 `shm-process -> shm-process` × 3 轮）
- **CPU 核绑定**: Server=`0,7,9,12`, Client=`5,8,10,11`（宿主机总核数 `16`）
- **客户端模式**: `client_mode=process`（b4 mixed：process=每 worker 独立进程，thread=单进程 GIL 共享，用于量化客户端放大）
- **调度提权**: `boost_server=False`
- **负载门控 / 脏样本阈值**: `load1 <= 0.25 * ncpu`, `wa_max <= 15.0%`, `load_delta <= 0.25 * ncpu`
- **内存预算 / 预热**: `--max-memory-mb 256`, `warmup=5s`

## 2. 逐轮明细与噪声判定

| 轮次 | 组别 | 写吞吐 (pts/s) | 写 P99 (ms) | 读 QPS | 读 P99 (ms) | 读LAST P99 (ms) | 读AGG P99 (ms) | 窗口 | 数据时间倍率 | 窗口右端 max (ms) | wa_max (%) | load1 (前→后) | VmHWM (MiB) | 状态 |
|---:|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---|---:|---|
| 1 | `shm-process` | 1,847,278.7 | 1.63 | 0.0 | 0.00 | 0.00 | 0.00 | sliding | 7,775.0 | 0 | 0.0 | 2.95→2.82 | 61.13 | CLEAN |
| 2 | `shm-process` | 1,820,339.8 | 1.78 | 0.0 | 0.00 | 0.00 | 0.00 | sliding | 7,660.6 | 0 | 0.0 | 3.08→2.61 | 63.45 | CLEAN |
| 3 | `shm-process` | 1,685,247.6 | 1.92 | 0.0 | 0.00 | 0.00 | 0.00 | sliding | 7,055.6 | 0 | 0.0 | 3.0→2.62 | 61.8 | CLEAN |

## 3. CLEAN 样本中位数（Median）与四分位距（IQR）汇总

| 指标 | `shm-process` Median (IQR) | `shm-process` Median (IQR) | 差值 (`shm-process - shm-process`) |
|---|---:|---:|---:|
| `write_pts_per_sec` | 1,820,339.800 (81,015.550) | 1,820,339.800 (81,015.550) | +0.000 |
| `write_p50_ms` | 0.852 (0.048) | 0.852 (0.048) | +0.000 |
| `write_p95_ms` | 1.465 (0.107) | 1.465 (0.107) | +0.000 |
| `write_p99_ms` | 1.778 (0.145) | 1.778 (0.145) | +0.000 |
| `read_qps` | 0.000 (0.000) | 0.000 (0.000) | +0.000 |
| `read_p50_ms` | 0.000 (0.000) | 0.000 (0.000) | +0.000 |
| `read_p99_ms` | 0.000 (0.000) | 0.000 (0.000) | +0.000 |
| `read_last_qps` | 0.000 (0.000) | 0.000 (0.000) | +0.000 |
| `read_last_p50_ms` | 0.000 (0.000) | 0.000 (0.000) | +0.000 |
| `read_last_p99_ms` | 0.000 (0.000) | 0.000 (0.000) | +0.000 |
| `read_agg_qps` | 0.000 (0.000) | 0.000 (0.000) | +0.000 |
| `read_agg_p50_ms` | 0.000 (0.000) | 0.000 (0.000) | +0.000 |
| `read_agg_p99_ms` | 0.000 (0.000) | 0.000 (0.000) | +0.000 |
| `data_time_rate_x` | 7,660.640 (359.680) | 7,660.640 (359.680) | +0.000 |

> CLEAN 样本数：`shm-process` = 3/3，`shm-process` = 3/3。

## 4. 服务端 CPU 采样口径（仅记录归因用，不参与 CLEAN/DIRTY 判定）

- `noise.server_cpu.proc.avg/p95/max_pct`：服务端进程总占用，由 `/proc/<pid>/stat` 的 utime+stime 逐秒差分除以采样间隔得出，**一个核 = 100%**（多线程可超过 100%）；`busy_cores_avg/max` 为换算成忙碌核数的值（= pct/100）。
- `noise.server_cpu.cores.<N>.avg/max_pct`：所绑各核（`--server-cpus`，支持 `1,5,6,7`、`0-7`、`0-2,6`）的忙碌率，由 `/proc/stat` 的 `cpu<N>` 行逐秒差分得出；busy = user+nice+system+irq+softirq+steal（**不含 idle 与 iowait**），分母为同 8 个字段的差分之和。
- `noise.server_cpu.thread_last_cpu_avg_share`（可选）：服务端各线程按 `/proc/<pid>/task/<tid>/stat` 第 39 字段（processor）**最后一次运行所在核**的近似占比——采样时刻快照，非逐线程利用率。
- 每秒原始样本保存在 `summary.json` 各试验的 `noise.server_cpu.samples`（含 `ts_epoch_ms`）。归因口径（E5）：服务端 CPU 接近所绑核数 × 100% → CPU 饱和；CPU 明显未打满但读延迟仍高 → 引擎内竞争。
- `noise.active_files`：试验窗口内每秒请求一次 `GET /health` 取 `active_files`（与 CPU 采样同一节拍，仅记录）。字段：`sample_count` / `sample_errors`（请求失败只计数，不影响试验与 CLEAN/DIRTY）／`first` / `last` / `min` / `max`；逐秒原始序列在 `noise.active_files.series`（含 `ts_epoch_ms`）。
- `noise.server_cpu.threads`：服务端按线程采样（每秒读 `/proc/<pid>/task/<tid>/stat` 的 utime+stime 差分 + `comm`，一个核 = 100%）。有名线程按 `comm` 归组（内核截断 15 字符：`rexdb-wal-committer`→`rexdb-wal-commit`、`rexdb-http-worker-N`→`rexdb-http-work`）；`comm` 等于进程名的线程归为 unnamed——**基线版本里周期 Compaction 的维护线程与 accept 循环线程没有命名，无法按名与主线程区分**；某个无名线程占用高时，结合它是否只在 Compaction 周期出现来判断（这是推测，不是实测）。`by_name[name].avg/max_pct` 为该组线程的合计占用，`count` 为组内最大并发线程数；`unnamed` 逐线程列出（tid、是否主线程、avg/max）。逐秒原始样本在 `noise.server_cpu.samples[*].threads`。
- `noise.client_cpu`：压测客户端进程树（驱动父进程 + 全部子进程，进程模式下即每个写/读 worker）每秒的合计 CPU（一个核 = 100%）。字段：`proc_count`（树内最大进程数）/ `total_pct.avg/p95/max` / `busy_cores_avg` / `samples`（逐秒原始值）；根进程不可读只计 `sample_errors`。**E5 用法：服务端总占用接近所绑核数 × 100% → CPU 饱和；`rexdb-flusher` 或无名线程（维护）接近 100% → 主要是刷盘或 Compaction 在占 CPU；客户端 CPU 接近其核数 × 100% 说明客户端自己成了瓶颈，读延迟数字不可信。**以上采样均只记录，不参与 CLEAN/DIRTY 判定。

| 轮次 | 组别 | 线程样本数 | 有名组 avg/max (%) | unnamed 线程 avg/max (%) |
|---:|---|---:|---|---|
| 1 | `shm-process` | 3 | rexdb-flusher:7.93/7.97(x1); rexdb-http-work:205.27/207.27(x64); rexdb-wal-commi:6.94/6.98(x1) | 17158(main):0/0; 17231:0/0 |
| 2 | `shm-process` | 3 | rexdb-flusher:10.61/14.9(x1); rexdb-http-work:201.03/208.18(x64); rexdb-wal-commi:6.97/7.97(x1) | 17636(main):0/0; 17708:0/0 |
| 3 | `shm-process` | 3 | rexdb-flusher:8.96/9.94(x1); rexdb-http-work:215.74/222.19(x64); rexdb-wal-commi:6.97/6.98(x1) | 18018(main):0/0; 18090:0/0 |

| 轮次 | 组别 | af 样本数 | af 采样错误 | af min/max | af first/last |
|---:|---|---:|---:|---|---|
| 1 | `shm-process` | 4 | 0 | 4/10 | 4/10 |
| 2 | `shm-process` | 4 | 0 | 0/10 | 0/10 |
| 3 | `shm-process` | 4 | 0 | 4/10 | 4/10 |

| 轮次 | 组别 | 样本数 | 进程 avg (%) | 进程 p95 (%) | 进程 max (%) | 忙碌核 avg/max | 各核 avg/max (%) |
|---:|---|---:|---:|---:|---:|---|---|
| 1 | `shm-process` | 3 | 225.08 | 226.09 | 226.2 | 2.251/2.262 | 0:62.36/64.36; 7:53.45/56.12; 9:45.62/46.08; 12:59.19/62.75 |
| 2 | `shm-process` | 3 | 222.91 | 230.88 | 231.41 | 2.229/2.314 | 0:51.67/57; 7:56.83/60.61; 9:53.4/58.76; 12:56.26/63.73 |
| 3 | `shm-process` | 3 | 235.33 | 238.63 | 239.13 | 2.353/2.391 | 0:59.18/61; 7:59.99/63.64; 9:56.42/58.59; 12:54.85/59 |
