# S1 压测工具加固与中期报告更正 — 执行报告 — 2026-12-18

执行者：TESTER 执行 worker（Orca task `task_18e20d5e87f6`）。规格出处：`docs/specs/2026-12-18-minimal-production-validation.md` §3 S1。
本文严格区分 **实测事实**（本机或测试机上实际执行并留有原始输出的项）与 **推测 / 未验证**。

## 1. Commit 与改动文件清单

仓库无远端，全部为本地提交，分支 `test/clean-machine-harness`（基于 master @ `0d5f0be`）。

| Commit | 主题 | 内容 |
|---|---|---|
| `74da291` | `docs(test): correct interim host200 denoised perf report` | 中期报告三处更正 + 更正记录小节（详见 §2） |
| （本报告与下列文件同属第二个 commit，`test(bench): harden perf harness, add remote_exec and env survey`；完整 hash 以 `git log` 为准，已随 worker_done 报告给 TESTER） | | 改动：`scripts/perf_http_bench.py`、`scripts/perf_shared_host_runner.py`、`scripts/remote_exec.py`（新增）、`scripts/selfcheck_perf_tools.py`（新增）、`reports/2026-12-18-clean-test-machine-env-survey.md`（新增）、本报告 |

未改动：`crates/`、`Cargo.toml`、`deploy/`、`README.md`、`docs/`（`git diff 0d5f0be --stat` 可核）。
原始数据归档（gitignored，仅本地）：`reports/perf-data/2026-12-18-clean-machine-env/`（17 项探测输出 + `run_survey.sh` 驱动脚本 + `selfcheck_output.txt` + smoke 脚本），提交前逐个检查过：无密码、无 `user:pass@host` 形式的带凭据代理地址（`GOPROXY=https://goproxy.cn,direct` 无凭据，原样保留）。

## 2. 中期报告三处更正 — worker 复核结论

worker 独立对照原始数据复核，**三处全部同意 TESTER 结论**，已按数据改正并在报告文末追加「更正记录」小节：

| # | 结论 | 依据（worker 复核所用原始文件） |
|---|---|---|
| (a) | 5 个 CLEAN disk 样本 = r1/r01、r1/r02、r2/r02、r2/r03、r2/r04；范围 写 245,408~336,224 pts/s / 写 P99 76.60~152.29 ms / 读 QPS 3,056.0~4,009.7 / 读 P99 5.13~7.18 ms；中位 写 311,664 / 写 P99 90.43 / 读 QPS 3,274.9 / 读 P99 6.48。110.8 ms 来自 DIRTY 的 r1/r04（wa 21%+load_spike），4,371 与 4.5 来自 DIRTY 的 r1/r03（wa 16%），r2/r03 被漏掉——全部属实。连带句已改（76.6~152.3ms，3/5 超 80ms：101.4、152.3、90.4），shm 定性结论未动 | `2026-12-18-host200-b4-dual/summary.json`（逐 trial dirty 标志）、`…-b4-dual-r2/r01~r04_disk.json`、`b4_dual_r2_runner.log`（Result [CLEAN/DIRTY] 行） |
| (b) | 378K / 194 ms 确为 **Round 1**（B2-a 中位），Round 2 = 549K / 142 ms；原「6 倍 / 25 倍」= 本轮 B2 **shm** 中位 2,258K / 7.86 ms 对 Round 1 **磁盘** 组（2258/378≈6.0，194/7.86≈24.7）——属实。同介质对比：disk CLEAN 中位 768,319 / 78.86 ms 对 Round 1 → 2.03 倍、P99 −59.4%。Round 5 = 1,583K / 30.15 ms（同为 .200、磁盘、无绑核）；其归档 `B2R5.log` 确实未写数据目录，且无绑核痕迹——属实 | `reports/2026-12-17-perf-benchmark-report.md` §1.2、`reports/2026-12-17-perf-retest-round2-report.md`、`reports/2026-12-17-perf-retest-round5-report.md`、`perf-data/2026-12-17-hostA-r5/B2R5.log` |
| (c) | r2/r01/shm：`read.latency.count` = 166,506（成功）+ `read.errors` = 3 → 3/166,509 ≈ 0.0018%，runner log 该轮 load 1.74→6.2——属实。首轮 r04/shm 在 `…-b4-dual/summary.json` 只有 `errors: 3.0`，逐轮 JSON 未归档（目录只有 summary.json/summary.md）——属实。「170,155」在全部归档数据中 grep 无结果——属实，已删 | `…-b4-dual-r2/r01_shm.json`、`b4_dual_r2_runner.log`、`…-b4-dual/summary.json` |

**发现但未改的其它不一致**（按任务要求只列不改，交 TESTER 裁决）：

1. **§4 双介质归因表 B4 列的差值无法从归档数据复算**：
   - 「读 QPS **+1,756**，读 P99 **−9.9ms**」：任何样本组合都凑不出。CLEAN 中位差 = 3,274.9 − 1,447.2 = **+1,827.7**；全部 9 个 disk 样本的中位差 = 3,425.6 − 1,453.2 = +1,972.4。读 P99 中位差（CLEAN）= 6.48 − 17.30 = **−10.82 ms**。方向一致但数值对不上。
   - 「写吞吐 **−683K** pts/s，写 P99 **+80ms**」：CLEAN 中位差 = 991,780 − 311,664 = **−680,116**（−680K）；写 P99 差 = 9.22 − 90.43 = **+81.21**。同为「接近但不可复算」。
   - 依据文件同上；推测是撰写时用了未归档的中间口径。B2 列的差值（−1,489,948 / +71.0 ms）可精确复算，无问题。
2. §1 表格「唯二的 3 次读请求失败」措辞含混（指两次、每次 3 个失败），数字本身与 §6 一致，未动。

## 3. 改动内容摘要（口径说明）

### 3.1 `scripts/perf_http_bench.py` — 失败请求逐条记录

- 每个最终失败的请求记一条（传输错误在既有「15s 超时 × 1 次自动重试」耗尽后、HTTP 非 200、响应体校验失败三类都记），字段：`ts_epoch_ms`（**epoch 毫秒**，UTC）、`op`（read|write）、`category`（`timeout`/`conn_reset`/`conn_refused`/`http_4xx`/`http_5xx`/`other`，其中 `conn_reset` 覆盖 ConnectionResetError/RemoteDisconnected/BrokenPipeError 等连接类异常）、`http_status`（无则 null）、`exception`（异常类名，无则 null）、`detail`（响应体前 **200 字节** 去控制字符；传输错误则取异常消息）。
- 数组上限 **100 条**；`failures_total` = 真实总数，`failures_truncated` = `failures_total > len(failures)`。结果内 `failures` 按 `ts_epoch_ms` 排序输出；`--multiprocess` 下保留的是先归并进来的分片（非全局最早 100 条），已在 docstring 写明。
- 汇总按类别计数、读写分开：`mixed` → `write.failure_counts` + `read.failure_counts`；单侧模式 → 顶层 `failure_counts`（ingest/soak-http 为写侧、query 为读侧且**按 benchmark 分开**）。六个类别**恒出现**（0 计数也在），各类别之和恒等于该侧 `errors`。
- 语义不变：`errors` 仍为全部失败请求数；`verified_written_rows`/`rejected_items` 算法未动；重试行为未动；CLEAN/DIRTY 相关提取（`extract_key_metrics`）未动。
- 线程/进程安全：`FailureRecorder` 内部加锁；multiprocess 下 worker 各自收集、父进程 `merge_info` 归并后再截断。

### 3.2 `scripts/perf_shared_host_runner.py` — 中断不丢 + 服务端 CPU 采样 + 绑核参数

**(a) 增量落盘与中断处理**
- 每完成一个试验即原子重写 `summary.json` / `summary.md`（临时文件 + fsync + `os.replace`）；首个试验开始前也写一份占位 summary。summary 恒含 `"complete": true/false` 与 `"trials_done"` / `"trials_planned"`。
- SIGINT/SIGTERM：信号处理器抛 `Interrupted` → 干净停掉压测客户端（SIGTERM→SIGKILL）与服务端（finally 分支），被中断轮保留 `rNN_<label>.partial.json`（含轮次、组别、`started_at`、`phase`（gate_wait/setup/server_start/warmup/bench）、中断原因、已采噪声样本与 CPU 样本），最终 summary 记 `"interrupted": {round, label, phase, reason, partial_json, last_completed, trials_done}`，退出码 **130**（SIGINT）/ 143（SIGTERM）。
- gate wait 期间可被中断（信号从 sleep 中打断）；试验间（between_trials）与收尾阶段（after_last_trial）被中断也会写 marker。
- 非中断类异常（如压测客户端崩溃）也会先写带 `"error"` 标记的 summary 再抛出，退出码 1。

**(b) 服务端 CPU 采样（`noise.server_cpu`，仅记录，不参与 CLEAN/DIRTY）**
- 每秒采样一次（bench 窗口内，与噪声监视器同窗）：
  1. 进程总占用：`/proc/<pid>/stat` utime+stime 逐秒差分 ÷ (CLK_TCK × 间隔) × 100 → **一个核 = 100%**，多线程可超 100%；`proc.busy_cores_avg/max` = pct/100（忙碌核数）。
  2. 所绑各核忙碌率：`/proc/stat` `cpu<N>` 行差分；busy = user+nice+system+irq+softirq+steal（**不含 idle 与 iowait**），分母 = 同 8 字段差分和；只统计 `--server-cpus` 列出的核（解析支持 `1,5,6,7`、`0-7`、`0-2,6`）。
  3. 加分项：`thread_last_cpu_counts` / `thread_last_cpu_avg_share` — 服务端各线程按 `/proc/<pid>/task/<tid>/stat` 第 39 字段（processor）**最后一次运行所在核**的近似占比（采样快照，非逐线程利用率），字段说明里已写清。
- 聚合：每轮 `sample_count`、进程 avg/p95/max、每核 avg/max；每秒原始样本保留在 `summary.json` 对应 trial 的 `noise.server_cpu.samples`（含 `ts_epoch_ms`）。任一数据源不可读（如服务端中途死掉）即重新取基线，不产出跨断档的伪速率。
- 数值口径已写入 `summary.md`（§4 服务端 CPU 采样口径）与脚本 docstring；归因用法（E5：接近核数×100% → CPU 饱和；未打满但读延迟高 → 引擎内竞争）也写明。
- **CLEAN/DIRTY 规则零改动**：`wa_max` / `load_delta` / integrity（errors/rejected）阈值与判定原样保留。

**(c) 服务端绑核数参数**
- 既有 `--server-cpus`（`taskset -c` 前缀）实测确认范围：argparse 接受 `'0-7'`/`'1,5,6,7'`/`'0-2,6'`（`--help` + 自检脚本对 parse 断言）；`wrap_cmd` 原样透传给 `taskset -c`（代码路径未改动）；CPU 采样用同一解析函数。**`taskset` 在真实 Linux 上的整条链路未在本机验证（本机无 taskset），留到测试机 S3-E0 首轮验证**（见 §6 未验证项）。
- 新增小参数：`--auto-pin-server-cpus`（默认 4）与 `--auto-pin-client-cpus`（默认 4），用于 `--auto-pin` 时指定两侧核数——归因实验 E5 的「增加核数」分支需要它。不加参数时行为与原来完全一致（4+4）。
- 用法示例：`--server-cpus '0-7' --client-cpus '8-11'`（显式绑核）；`--auto-pin --auto-pin-server-cpus 6 --auto-pin-client-cpus 4`（自动选核但服务端 6 核）。

### 3.3 `scripts/remote_exec.py`（新增）

- paramiko（本机已装 5.0.0，未加仓库依赖）密码登录；连接信息只从 `--conn-file`（默认主工作区 `tmp/test-service.txt`）读取，解析容忍 `:`/`=`、空格、BOM、CRLF；用户名默认 `root`、端口默认 `22`，首次登录失败即报错退出（exit 2），不猜其它用户名/端口。
- 子命令：`run [--timeout SEC] CMD...`（stdout/stderr 实时透传，远端退出码即本进程退出码，超时 exit 124）、`put [--recursive] LOCAL REMOTE`、`get [--recursive] REMOTE LOCAL`。
- 任何输出/异常/日志不含密码（异常消息不含密码内容，打印的是 `user@host:port`）；host key 用内存 AutoAdd（不写 known_hosts），docstring 注明这是**测试机专用取舍**，勿用于生产。
- Windows Git Bash 下直接 `python scripts/remote_exec.py ...` 可用（实测，见 §5）。

### 3.4 `scripts/selfcheck_perf_tools.py`（新增自检脚本）

在 Windows 上用伪造 `/proc` 数据与 monkeypatch 对以下内容自检（64 项断言，全 PASS，输出附 §5）：
`parse_cpu_list` 三种写法 + 非法输入；`ServerCpuSampler` 对伪造 `/proc/<pid>/stat` + `/proc/stat` 快照的进程百分比/忙碌核数/各核忙碌率/线程归核计算，以及数据源断档后的重新取基线；`FailureRecorder` 的类别映射、100 条上限、`failures_total`/`failures_truncated`、「各类别之和 == errors」不变量、multiprocess 归并；runner 增量落盘 + 模拟 Ctrl-C 后 `summary.json` 仍写出且含 `interrupted` 标记、`rNN.partial.json` 落盘、完整跑完后 `complete: true`。

## 4. 测试环境与工具链

- 本机：Windows 11 Home China（10.0.26300），Git Bash，Python **3.9.21**（`python`）+ paramiko 5.0.0；cargo/rustc 1.100.1（`CARGO_HOME=/d/software/cargo`，`RUSTUP_HOME=/d/software/rustup`）。
- 测试机：`192.168.20.108`（`bert.localdomain`，CentOS 7，16 vCPU EPYC 7543，详见 `reports/2026-12-18-clean-test-machine-env-survey.md`），仅用于只读探测（root@22 登录成功）。
- 所有 Python 代码在 3.9 上验证（`py_compile` + 实跑），未用 3.10+ 语法。

## 5. 验收命令与原始关键输出

**实测事实**（全部在本 worktree 执行，原始输出已摘录于此）：

1. `cargo check --workspace --all-targets` → **PASS**
   ```
   Finished `dev` profile [unoptimized + debuginfo] target(s) in 15.45s
   ```
   （exit 0，无 error、无 warning 输出）
2. `cargo test --workspace` → **PASS，60/60**
   ```
   rexdb_common 2 passed / rexdb_encoding 8 / rexdb_file 2 / rexdb_query 4 / rexdb_schema 4
   / rexdb_server unittests 10 / chaos_recovery 4 passed / systematic_suite 13 passed
   / rexdb_storage 13 passed —— 0 failed（合计 60）
   ```
3. `python -m py_compile scripts/perf_http_bench.py scripts/perf_shared_host_runner.py scripts/remote_exec.py`（+ selfcheck 脚本）→ exit 0；三个脚本 `--help` 均正常输出。
4. 本机短跑（release 构建 `target/release/rexdb-server.exe`，数据目录在 `$LOCALAPPDATA/Temp/rexdb_s1_smoke`，跑完已清理并确认无残留进程）：
   - **Run A（正常 mixed 12s）**：`failures: []`、`failures_total: 0`、`failures_truncated: false`、write/read 两侧行 `failure_counts` 全 0 且六类别齐全 → PASS
   - **Run B（mixed 15s，第 6 秒 taskkill 服务端）**：write errors=6 / read errors=6，逐条记录 12 条（样例：`{"ts_epoch_ms": 1797575065603, "op": "read", "category": "conn_refused", "http_status": null, "exception": "ConnectionRefusedError", "detail": "[WinError 10061] …"}`），`Σ(write.failure_counts) == 6 == write.errors`、`Σ(read.failure_counts) == 6 == read.errors`、`failures_total == 12` → PASS
   - **Run D（ingest `--multiprocess`，服务端不在，20 clients × 6 batches）**：`errors=120`、`failures` len=100、`failures_truncated: true`、`failures_total: 120`、`failure_counts={"conn_refused": 120, 其余 0}`，`verified_written_rows=0` 与 `rejected_items=6000` 与旧算法一致 → PASS（同时验证 multiprocess 归并 + 截断）
   - **Run 3b（mixed，服务端不在）**：读写两侧均有记录、按 ts 排序、计数和 == errors → PASS
   - **query / soak-http 模式**（服务端不在）：query 6 个 benchmark 各自 `failures/failure_counts/failures_total/failures_truncated` 齐全且 Σcounts == errors（共 24）；soak 顶层字段齐全（6=6）→ PASS
   - （Run C 初次未达 100 条上限，随即用 Run D 补足；本机 Windows 对关闭端口的 connect 拒绝延迟约 2.1s，属平台行为，已用原始 socket 探测确认，不影响 Linux 测试机。）
5. runner 端到端（Windows，1 轮 b4 双介质 × 8s）：exit 0，`summary.json` `complete: true`、`trials_done 2/2`、两轮 CLEAN、`errors=0`，`noise.server_cpu` 字段存在（Windows 无 /proc → `samples=0`，优雅降级），`summary.md` 含进度行与 CPU 口径节 → PASS（Windows 上跑不了 taskset 绑核路径，见未验证项）
6. `python scripts/selfcheck_perf_tools.py` → **64/64 PASS**（输出要点见 §3.4，完整输出随原始归档 `selfcheck_output.txt`）
7. 测试机只读探测：`remote_exec.py run` 16 项全部成功（见环境调查报告），登录 root@22 首次即成功。

## 6. 未验证项清单（如实列出）

1. **`taskset` 真实绑核链路**：`--server-cpus`/`--client-cpus` 从参数到 `taskset -c` 的实际执行未在 Linux 上验证（本机无 taskset；测试机探测期间不做任何执行类操作）。留到 S3-E0：准入跑跑 `--auto-pin` 即天然覆盖。
2. **runner 的 SIGINT/SIGTERM 真实信号路径**：Windows 无法对后台进程发送真实 SIGINT/SIGTERM；自检用「直接抛 `Interrupted` 异常」模拟了 `run_single_trial` 之后的全部路径（partial 落盘、summary marker、trials_done）。真实按键 Ctrl-C 的信号传递留到测试机 S3/S4 首轮（届时每轮之间可安全 Ctrl-C 验证一次）。
3. **runner 在 Linux 上的完整流程**（含 vmstat 采样、`os.getloadavg`、`/proc` CPU 采样的真实数值）：未验证；Windows 端到端只证明流程与降级路径。
4. **`remote_exec.py` 的 `put`/`get`**：代码路径完整，但按「探测只读、不写任何文件」红线未做远端实测（无本地 SSH 服务可测）；S3-E0 上传源码时即首次真实验证。`run` 子命令已实测（16 项探测）。
5. **100 条上限在 mixed 线程模式下的截断**：Run D 用 ingest multiprocess 验证了上限逻辑（同一套 `FailureRecorder`）；mixed 下失败率受 Windows 连接拒绝延迟限制未凑满 100（机制相同，无独立代码路径）。
6. 测试机上的 musl 构建、Docker 拉取（Hub 直连不可达，只能走 mirror）等属 S3 内容，本次未做。

## 7. 风险与建议（对 S3/S4）

- 环境调查已单独成文：`reports/2026-12-18-clean-test-machine-env-survey.md`（含对 S3/S4 的逐项含义）。
- 关键缺口：musl target 未装、Docker Hub 直连不通（mirror 未实测）、SELinux Enforcing、THP `always`、xfs 与 .200 的 ext4 不可直接横向对比。
- `--max-load-delta-ratio`：16 核下默认阈值 8.0 可能仍把 B4 自身稳态判脏，建议 E2 沿用 0.9（推测，待实测）。

## 8. 追加要求（客户端进程化 / 按查询类型统计 / active_files 采样）— 2026-12-18

pm 依据 DEV 的 S2 中间发现给 S1 追加第 4 条「客户端与统计口径」。本节记录第二批追加的实现与验证。可改范围、红线、环境同第一批。

### 8.1 Commit

| Commit | 主题 | 内容 |
|---|---|---|
| `263ae60` | `docs(test): fix interim report S4 B4 column to merged CLEAN medians` | 第 4 处更正（见 8.2） |
| `bb44da8` | `docs(test): commit clean-machine env survey raw archive` | 环境原始输出强制入库（见 8.3） |
| `ab442ac` | `test(bench): process-mode mixed client, per-query-type read latency, active_files sampling` | 客户端进程化 + 按查询类型统计 + active_files 采样（见 8.4） |
| `aa515cc` | `Merge branch 'master' into test/clean-machine-harness` | 合并 master |

**合并说明（实测）**：任务下发时 master 头为 `65fe8c1`，合并时 master 已前进到 **`ad66e4e`**（`docs(spec): finalize attribution matrix, harness additions and hardening H9/H10`），按指示合当时前头。master 侧合入 4 个 commit：`914035d`（README/deploy 对齐 + 新增 `.gitattributes`）、`8eb8e98`（rexdb.conf.example 注释）、`65fe8c1`（production hardening round 1 spec）、`ad66e4e`。合并无冲突；`.gitattributes`（`*.py`/`*.sh` 等强制 `eol=lf`）合入后 `git status` 与 `git status --porcelain`（0 行）均显示干净，**没有任何文件因行尾被标记为已修改**，无行尾变化需要拒绝提交。

合并后 `git log --oneline -5`：

```
aa515cc Merge branch 'master' into test/clean-machine-harness
ab442ac test(bench): process-mode mixed client, per-query-type read latency, active_files sampling
263ae60 docs(test): fix interim report S4 B4 column to merged CLEAN medians
bb44da8 docs(test): commit clean-machine env survey raw archive
ad66e4e docs(spec): finalize attribution matrix, harness additions and hardening H9/H10
```

### 8.2 第 4 处更正（§4 B4 列差值口径）

TESTER 裁决：原句（读 QPS +1,756 / 读 P99 −9.9 ms / 写 −683K / 写 P99 +80 ms）取自**首轮** `2026-12-18-host200-b4-dual/summary.md` 第 3 节 CLEAN 汇总（`disk - shm`：+1,755.85 / −9.878 / −684,567.65 / +79.684，当时 shm n=1、disk n=2），而同表上一行用合并 3 个 shm 干净样本的中位——同表两行口径不一致。worker 已打开该文件核实四个数逐一吻合。改为合并 CLEAN 中位（shm n=3 / disk n=5）：写吞吐 **−680,116 pts/s（−68.6%）**、写 P99 **+81.2 ms**、读 QPS **+1,827.7**、读 P99 **−10.82 ms**，并在更正记录加第 4 条。§1「唯二的 3 次读请求失败」改为「读请求失败只出现在两个样本里，各 3 次」。

### 8.3 环境原始输出入库

`reports/perf-data/2026-12-18-clean-machine-env/`（17 项探测输出 + run_survey.sh + selfcheck_output.txt + smoke_runB.sh，20 个文件）经两道扫描后 `git add -f` 入库：模式扫描（password/passwd/user:pass@/secret/token 等模式，排除良性命中）无结果；再把连接文件中的密码值逐文件做**程序化包含测试**（脚本运行时读取密码，只输出命中数，不打印密码值）：20 个文件 0 命中；主机 IP 仅出现在 `17_identity.txt`（允许）。既有目录 `2026-12-18-host200/`、`2026-12-17-hostA*` 未动（不在本 worktree）。S1 本机短跑 JSON 当时按验收要求已删除，无可入库项。提交后 `git ls-files reports/perf-data` 共 20 行（全部为 `2026-12-18-clean-machine-env/` 下文件，见 8.1 的 commit `bb44da8` 文件清单）。

### 8.4 改动说明与新字段口径

**perf_http_bench.py（mixed）**

- `--client-mode process|thread`，**默认 `process`**。process：每个写/读 worker 一个 OS 进程（模块顶层可 pickle 的 `_mixed_writer_worker` / `_mixed_reader_worker`，Windows spawn 兼容，`if __name__ == "__main__"` 保护已存在且实测不递归拉起子进程）；每个 worker 按自己收到 duration 算截止时间自行停止；父进程 join 带超时（duration + 35s 余量，覆盖最坏 15s×2 超时的收尾请求），超时则 terminate 并把数量记进 `client_worker_terminated`（不给缺失 worker 补 0）；预热仍在父进程；子进程延迟数组/计数/失败记录经队列带回父进程统一合并、重新截断 100 条。结果 JSON 结构两种模式**完全一致**，带 `client_mode` 字段。thread 模式保留原语义，只用于量化客户端放大。
- 读延迟按查询类型分：`read.last`（`SELECT LAST(power_kw)…`）与 `read.agg`（`SELECT AVG … GROUP BY TIME(15m)`）各含 `count`、`qps`、`errors`、`latency`（与 `summarize_latencies` 同一套字段）、六类别 `failure_counts`；`read.qps` / `read.errors` / `read.latency` / `read.failure_counts` 保留为**合计**，count 与 errors 严格等于两部分之和（实测断言通过）。合计 failure_counts 与两类 failure_counts 之和也一致（每条失败在 recorder 与 per-type 计数各记一次，同一 `classify_failure`）。
- 计数语义不变：`verified_written_rows` / `total_points` / `errors` / `rejected_items` 算法未动；S1 的 failures 机制与读写分开计数在新模式下照常。
- 实现：`FailureRecorder.record` 现在返回类别名（供 per-type 计数共用同一分类）；进程模式父进程起**收集线程**与 join 并发排空队列，避免大结果（数十万浮点）把子进程阻塞在管道缓冲上造成假超时。

**perf_shared_host_runner.py**

- 新增 `--client-mode process|thread`（默认 process，与驱动一致），只传给 b4 的 mixed 驱动调用；进 summary `config` 与 `summary.md` 配置段（新增「客户端模式」行）。
- `extract_key_metrics`（b4）新增 `read_last_qps`、`read_last_p50_ms`、`read_last_p99_ms`、`read_agg_qps`、`read_agg_p50_ms`、`read_agg_p99_ms`（合计三键原样保留），进逐轮 metrics、§2 逐轮表（新增 读LAST P99 / 读AGG P99 两列）与 §3 中位数表（keys 全表）。脏样本规则零改动。
- 新增 `ActiveFilesSampler`：试验窗口内每秒（与 CPU 采样同节拍）`GET /api/v1/metrics` 取 `active_files`，写进该轮噪声记录 `noise.active_files`：`{sample_count, sample_errors, interval_sec, first, last, min, max, series}`，`series` 为逐秒 `{ts_epoch_ms, active_files}` 原始序列（保留在 summary.json 对应 trial 内）。采样失败（连接失败/非 200/解析失败）只 `sample_errors += 1`，不影响试验成败、不影响 CLEAN/DIRTY；`metrics_after` 取法不变。中断时 partial JSON 增加 `active_files_partial`。summary.md §4 增加 af 汇总表与口径说明。

### 8.5 验收（合并后分支头 `aa515cc` 上执行）

1. `cargo check --workspace --all-targets` → 0 errors / 0 warnings（`Finished dev profile in 0.34s`，exit 0）。
2. `cargo test --workspace` → **60 passed / 0 failed**（汇总行 `total passed: 60 failed: 0`）。
3. `python -m py_compile scripts/perf_http_bench.py scripts/perf_shared_host_runner.py scripts/remote_exec.py` → exit 0；三脚本 `--help` 正常，`--client-mode` 出现在 bench 与 runner 的帮助里（`[--client-mode {process,thread}]`）。
4. `python scripts/selfcheck_perf_tools.py` → **6 组全 PASS**（新增第 5 组：打桩 `ActiveFilesSampler`——6 个样本的 first/last/min/max/series 与 sample_errors 路径；第 6 组：`_aggregate_mixed_results` 合成结果的不变量——count/errors 合计=两部分和、per-type counts、`client_worker_terminated` 透传）。
5. 本机短跑（release `rexdb-server.exe`，数据目录在 `$LOCALAPPDATA/Temp/rexdb_s1b_smoke`，跑完已清理、无残留进程；两次运行的完整 JSON 归档在 `reports/perf-data/2026-12-18-clean-machine-env/s1b-smoke/`）：
   - 进程模式（默认）mixed 20 s：`client_mode: "process"`、`client_worker_terminated: 0`、`read.last` / `read.agg` 齐全，count 12,784 / 12,783，合计 count = 25,567 = 两部分和 ✓，读写两侧 errors=0、`failures=[]`、全零类别齐全 ✓。
   - 线程模式同负载 20 s：结构一致，`client_mode: "thread"` ✓。
   - **并排对比（证据性质声明）**：本机 Windows 不是基准环境，且两种模式写吞吐差异巨大（GIL 释放后写快 2.4 倍，读压到的负载也不同），下表只证明「两种模式都能跑、字段都在、invariant 成立」，**不能当作客户端放大比例的结论**（A 组在测试机上的对照数据才作数）：

     | 指标 | process | thread |
     |---|---:|---:|
     | write.pts/s | 1,025,377 | 425,844 |
     | write.P99 (ms) | 6.16 | 17.93 |
     | read.P50 合计 (ms) | 0.78 | 6.19 |
     | read.P99 合计 (ms) | 28.71 | 17.49 |
     | read.last QPS / P50 / P99 | 590 / 0.57 / 3.10 | 300 / 5.05 / 14.33 |
     | read.agg QPS / P50 / P99 | 590 / 2.99 / 35.95 | 300 / 7.26 / 18.94 |

### 8.6 未在真实 Linux 上验证的项（追加部分）

1. 进程模式 worker 在 Linux 上的 spawn/fork 行为与 `multiprocessing.Value` 等未实测（Windows spawn 已实测；Linux 上 `multiprocessing` 默认 fork，代码路径同一套，属推测兼容）。
2. runner 的 `--client-mode` 真实传参链路未在 Linux 上跑过（代码路径与 config 记录已自检覆盖）。
3. `ActiveFilesSampler` 对真实服务端 `/api/v1/metrics` 的每秒轮询未实测（Windows 端到端跑过 runner，但 `/api/v1/metrics` 采样在 Windows 上同样工作过一次——见第一批的端到端试验；Linux 下留 S3 预演验证）。
