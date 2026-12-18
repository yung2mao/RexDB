# 阶段小结：压测工具加固（S1，TESTER 执行 worker）— 2026-12-18

阶段范围：`docs/specs/2026-12-18-minimal-production-validation.md` §3 S1 + 三批追加（客户端进程化/按查询类型统计/active_files 采样、滑动查询窗口/线程级 CPU 采样/强杀恢复脚本/原始数据入库）。**本阶段到「压测工具加固」为止；干净机 S3、S4 留到下一阶段，本批未开跑。** 分支 `test/clean-machine-harness` 已是 SHIPPER 可直接接手的状态（工作树干净、master 已合入）。

本文严格区分 **实测事实** 与 **推测**。测试机在本阶段未做任何写操作（只做过 S1 的只读环境探测；第三批未登录）。

## 1. 全部 commit（完整 hash）

本分支工作（基于 master @ `0d5f0be`）：

| Commit | 内容 |
|---|---|
| `74da291` `74da2918a796046925fc1cffe8d4c21be6f62b15` | docs(test): 中期报告三处更正（disk CLEAN 范围、对比基线轮次标注、3/170,155 口径）+ 更正记录小节 |
| `c9b29ed` `c9b29ed1b7adb723e6a43534787898eef0cb1e88` | test(bench): failures 逐条记录、runner 增量落盘+中断处理+服务端 CPU 采样、remote_exec.py、selfcheck_perf_tools.py、环境调查报告 |
| `bb44da8` `bb44da8c8e8b71f55c7290a98e15b7e6eee7f230` | docs(test): 环境调查原始输出（20 文件）add -f 入库 |
| `263ae60` `263ae6087715e191f3c9d89d2684db43c47337cf` | docs(test): 第 4 处更正（§4 B4 列改合并 CLEAN 中位）+ §1 措辞 |
| `ab442ac` `ab442ac193ddd3401060117e0071505208e04e53` | test(bench): mixed 进程模式客户端（默认）、read.last/read.agg 按类型统计、runner --client-mode、ActiveFilesSampler |
| `aa515cc` `aa515cc91e247175537ecbb82d640157b36c5cdd` | Merge branch 'master'（合入 `914035d`/`8eb8e98`/`65fe8c1`/`ad66e4e`，无冲突，无行尾 churn） |
| `8365b37` `8365b3722ed1c40d2726d006236729fd4e81cc21` | docs(test): 第二批验收证据 + 报告第 8 节 + 两模式 smoke JSON |
| `3eedd08` `3eedd08572884172a1475d18f2ac98ccd2ea03fa` | test(bench): 滑动查询窗口（跟随写推进沿）+ runner 窗口字段 + 只读阶段不预热 |
| `596543a` `596543ade22b15b799b6a26faa7054f8989ef9f1` | test(bench): 服务端按线程 CPU 采样 + 客户端进程树 CPU 采样 |
| `08438ff` `08438ff115ae31dc7cc9759fc1b74e1fa64e2d66` | test(bench): 强杀恢复脚本 kill9_recovery_check.py（WIP，见 §5）+ KeepAliveClient.last_retried |
| `7b2db6c` `7b2db6c68ce28153fb4359f666024232f9610d12` | docs(test): 原始数据入库（host200/hostA 四目录 114 文件 + 第三批本机证据） |

**分支头 = `7b2db6c`。** master 合入时的头是 `ad66e4e`（任务下发时为 `65fe8c1`，master 其间前进，按指示合当时前头）。`git diff 0d5f0be..HEAD --stat -- crates/ Cargo.toml` 为空：产品代码零改动，S3/S4 被测版本等同 master `ad66e4e`（含 `65fe8c1` 的全部内容）。

## 2. 三批追加的验收证据（命令与输出摘要）

详细证据在 `reports/2026-12-18-clean-machine-harness-report.md`（第一/二批 §1~§8）与本节。

**第一批（`74da291`+`c9b29ed`+`bb44da8`）**
- `cargo check --workspace --all-targets` 0 errors / 0 warnings；`cargo test --workspace` **60/60**（systematic_suite 13、chaos_recovery 4）。
- failures 机制本机短跑 4 组：正常跑 `failures=[]` 全零类别；杀服后读写两侧逐条记录且 Σcounts==errors；multiprocess 120 条失败→len 100 + truncated + failures_total=120；query/soak 同机制。
- runner 中断自测（selfcheck）：增量 summary + 模拟 Ctrl-C → partial.json + interrupted 标记。
- `remote_exec.py` 对测试机 17 项只读探测全部成功（root@22 首次登录成功）；环境调查报告 + 原始输出入库（密码值程序化逐文件测试 0 命中）。

**第二批（`263ae60`+`ab442ac`+`aa515cc`+`8365b37`）**
- 第 4 处更正：原句来源（首轮 summary.md §3 CLEAN 汇总 shm n=1/disk n=2）打开核实，四个数逐一吻合（−684,567.65/+79.684/+1,755.850/−9.878）。
- 合并 master：无冲突；`.gitattributes` 合入后 `git status --porcelain` 0 行，无行尾 churn。
- 进程/线程两种模式本机各 20s：invariant 全断言通过（count/errors 合计=两部分和、六类别恒出现）；`client_mode`/`client_worker_terminated` 字段齐全。并排数字见 §3(a)。
- `ActiveFilesSampler` 打桩自检 + mixed 聚合不变量自检（selfcheck 新增 2 组）。

**第三批（`3eedd08`+`596543a`+`08438ff`+`7b2db6c`）**
- 滑动窗口自测（本机 30s 进程模式 ×2）：见 §4。
- 线程级/客户端 CPU 采样：selfcheck 伪造 /proc 数据验证（by_name/unnamed 聚合、is_main、树总占用、根进程失联只计 sample_errors）。
- 强杀恢复脚本：见 §5/§6。
- 原始数据入库：host200 + hostA×3 共 114 文件（无 .rxf/.wal 二进制、无 >200KB 文件）+ 第三批证据；逐文件密码值与带凭据代理地址扫描 0 命中；`git ls-files reports/perf-data | wc -l` = **154**。

## 3. 对 DEV 两条发现的核实结论

**(a) 客户端线程模式放大读延迟 — 属实（结构性事实 + 方向性数字）**
- 代码事实（`git show ab442ac` 前的 `cmd_mixed`）：原实现是 `threading.Thread` 起在同一进程的 `writer_fn`/`reader_fn`，6 写 + 4 读共用 GIL；写线程每批重新 `build_ilp_batch`（100 行 × 6 列字符串拼接，重 CPU 纯 Python 工作）；`KeepAliveClient.request` 的延迟从 `perf_counter()` 到 `resp.read()`，含等 GIL 时间。`mixed` 原无 `--multiprocess`（ingest/query 有）。
- 现状：`--client-mode process|thread`（默认 process），每 worker 独立进程；线程模式保留用于量化放大。
- 本机并排数字（**Windows 本机不是基准环境，只证明方向，不作结论**；且进程模式写吞吐高 2.4 倍，读侧承受的写压不同，数字不可直接横比）：

  | 指标 | process | thread |
  |---|---:|---:|
  | write pts/s | 1,025,377 | 425,844 |
  | read P50 / P99 合计 (ms) | 0.78 / 28.71 | 6.19 / 17.49 |
  | read.last QPS / P50 / P99 | 590 / 0.57 / 3.10 | 300 / 5.05 / 14.33 |
  | read.agg QPS / P50 / P99 | 590 / 2.99 / 35.95 | 300 / 7.26 / 18.94 |

  线程模式 read P50 6.19 ms 是进程模式 0.78 ms 的 **7.9 倍**，方向与 DEV 的「2.5~3.5 倍」一致；A 组（线程对进程对照）要在测试机上跑才算数。

**(b) LAST 与聚合混统计 — 属实（代码事实），现已分开**
- 代码事实：原 `reader_fn` 按 `i % 2` 交替发 `SELECT LAST(power_kw)` 与 `SELECT AVG … GROUP BY TIME(15m)`，两类延迟追加进同一个 `local_lats`，无类型标记。
- 现状：`read.last` 与 `read.agg` 各含 `count/qps/errors/latency/failure_counts`；合计字段保留且严格等于两部分之和（selfcheck + 短跑断言）。

## 4. 查询窗口：改法与前后对比

**改法**（`3eedd08`，TESTER 决定 + 理由已写入报告）：写侧完全不动（时间戳公式、批量、设备轮转、verified_written_rows/errors/rejected 算法、failures 机制、client_mode 全部照旧）；聚合查询窗口跟随**已确认写入推进沿**——每个写 worker 在一批返回成功后把整批右端（`ts + batch_rows×step_ms`）发布到单调不减的共享 frontier（线程模式带锁整数；进程模式 `multiprocessing.Value` int64，写加锁读不加锁）。`end = --query-end-ts（若钉住）否则 frontier`；`start = max(base_ts, end − query_window_ms)`。`LAST` 无窗口不变；`fixed` 模式保留原行为作对照；`--writers 0` 不再预热写入 + 显式 `--no-warmup`（只读阶段不能写）。
理由：放慢数据时间推进会改变每个时间桶的点数（查询成本）和写负载；跟随窗口保持「96 × 15 分钟桶、100 ms 步长」的查询形状与写吞吐口径不变，读永远落在正在写入的分区上。

**本机对比数字（各 30 s 进程模式，证据 `b3-smoke/mixed_{sliding,fixed}_30s.json`）**：

| 指标 | sliding（新默认） | fixed（旧行为） |
|---|---|---|
| `data_time_rate_x` | **2300×** | 2259.5× |
| `read.query_window.end_ts_first` | 1,765,815,070,000 | 1,765,900,800,000（= base+24h，恒定） |
| `read.query_window.end_ts_last` | 1,765,886,530,000 | 同上（恒定） |
| `end_ts_last − end_ts_first` | **71,460,000 ms ≈ 30s × 2300×（−0.9%）** | 0 |
| `exhausted_after_sec` | （不存在，仅 fixed 有） | **38.24 s**（= 86400s ÷ 2259.5×） |
| 读 last/agg P50 | （本机数字仅供字段证据） | 同左 |

交叉验证：exhausted_after_sec 公式在 `.200` 内存盘速率（~2750×）下给出 **31.4 s**，与 DEV 观察到的「开跑约 31 秒后新写入落到旧窗口外」吻合。
**因此：`.200` 的 B4 读延迟数字与新口径不可比**——旧口径前 ~31 秒读热区、后 ~90 秒读没有新数据的冷区（压实后），是两段混合；新口径全程读正在写入的区间。`.200` 的历史数字不能用于与新口径的横向比较。

## 5. 「查询负载下服务端崩溃」调查（限时 ~40 min，到点停止）

**结论先行：服务端没有崩溃、从未退出。现象是强杀恢复脚本自己的验证阶段在 Windows 上被本机 loopback 大规模拒绝连接（ConnectionRefused 10061），且该拒绝只发生在脚本主进程内——同一时刻同一服务端，独立进程的同一连发 100% 成功。根因未查清（见剩余假设）；已排除服务端崩溃与端口复用两类假设。对数据正确性无影响（被拒的查询未到达服务端），脚本把无法完成的校验如实判 FAIL，未做任何放宽。**

**实测事实（全部在本机 Windows 11，服务端二进制 = 分支 `596543a` 工作树构建的 `target/release/rexdb-server.exe`，产品代码与 master `65fe8c1`/`ad66e4e` 完全一致（`git diff 0d5f0be..HEAD --stat -- crates/ Cargo.toml` 为空），构建时 git status 干净）**：

1. **脚本复现稳定**：kill9 脚本（`--write-sec 8 --writers 2 --devices 20`）共运行 **6 次**，其中 5 次走到验证阶段、5/5 复现 ConnectionRefused；1 次因我临时实验补丁的 bug（重启后健康检查仍探旧端口）未走到验证（该次无效，已修正）。复现命令：
   ```
   python scripts/kill9_recovery_check.py --server-bin ./target/release/rexdb-server.exe \
     --data-dir "$TEMP/rexdb_kill9/data" --out-dir "$TEMP/rexdb_kill9" --write-sec 8 --writers 2 --devices 20 --keep-data
   ```
2. **服务端未死**（关键证据）：在拒绝发生的瞬间——`proc.poll() == None`（进程存活）；`netstat -ano` 显示该端口仍处 `LISTENING` 且归属服务端 pid（例：`TCP 127.0.0.1:58878 LISTENING 65468`）；失败后立即探测 `/health` 返回 200（多次）。服务端日志（stdout+stderr 合并捕获）只有启动行 `RexDB server listening on …`，**无 panic、无任何错误输出**；Windows 事件查看器应用日志（`Get-WinEvent`，Level 1/2，近 3 小时）**无 rexdb 相关条目**。
3. **决定性对照（同一服务端、同一时刻）**：把与验证器完全相同形状的连发（8 线程、每查询新连接、`SELECT COUNT … WHERE time … GROUP BY TIME(1m)`，2000 条）放到**独立 python 子进程**里对脚本启动的服务端执行 → **2000/2000 全部 200，0.7s，0 拒绝**；紧随其后的脚本**进程内**同形状连发 → 大规模持续拒绝（诊断轮 8 分钟未跑完，即成百上千次拒绝；脚本先前的 fail-fast 版本则每次都在第一个异常处失败）。
4. **手工独立 shell 复现全部为阴性**（服务端不是脚本子进程，独立 bash 启动）：
   - kill-9 恢复出的数据目录 + 手工服务端 + 同连发：2000/2000 全 200；
   - 手工完整序列（同端口：起 A → 写入查询 → `taskkill /F` 杀 A → **立即同端口重启 B** → health → 同连发）：2000/2000 全 200；
   - 退出码/事件日志：手工服务端从未退出，无应用错误事件。
5. **GROUP BY 对照**：`SELECT COUNT(col) … WHERE … GROUP BY TIME(1m)` 是唯一可用的聚合形态——**不带 GROUP BY 的 `COUNT` 本就不被服务端支持**（HTTP 400：`Rollup SELECT requires GROUP BY TIME(...)`，实测确认），粒度只支持 `1m/5m/15m/1h`；因此「GROUP BY vs 不带 GROUP BY」的对照在服务端语法层面不存在，该问题以「两种形态都不触发崩溃（一种报参数错）」作答。
6. **并发 1 对照**：未单独跑（时间到点）；已排除并发本身是必要条件——独立进程 8 线程同形状 0 拒绝，说明「8 线程并发」不充分；脚本进程内 1 线程是否复现属未测项。

**已排除的假设**：服务端崩溃/panic（进程存活 + 无日志 + 无事件）；端口复用残留（手工同端口杀后重启不复现）；kill-9 恢复目录的数据形态（手工在同一目录上不复现）；查询并发 8 本身（独立进程同并发不复现）；GROUP BY 语法差异（语法层面无对照物）。
**剩余假设（未查清）**：拒绝只发生在持有 multiprocessing 全套机器的脚本主进程内（spawn 的 writer 子进程、Queue、resource_tracker），推测方向是其 Windows loopback 套接字/句柄本地状态（句柄继承残留、动态端口或 backlog 的进程内状态），**属推测**。未验证项：并发 1、拒绝的时间分布（首 N 条 vs 随机）、Linux 上是否根本不存在此现象（S3 首跑即可回答）。
**处置**：kill9 脚本按「不放宽」原则——验证阶段查询失败 → 记 `unverified_batches` → 判 FAIL（数据未证明）；现象与已知问题写入脚本 docstring（`08438ff`）。**下一阶段建议**：验证阶段改从独立子进程发起连发（与本实验一致即可绕开脚本进程本地现象——这是恢复独立性的工程修正而非绕过数据判据），或在测试机/Linux 上直接复跑确认现象是否为 Windows 专属。

## 6. 强杀恢复脚本与 E5 三组工具现状

**kill9_recovery_check.py（`08438ff`，WIP）已实现**：服务端启动/健康等待；全新目录预热（与压测同构造，复用 bench 函数）；N 个写进程持续写入 + **每确认批一条 fsync JSONL 日志**（设备、seq、时间窗、行数、精确 power sum/min/max、是否经历客户端重试）；写入仍在进行时杀服务端（Linux `os.kill SIGKILL` / Windows TerminateProcess，等价「立即死、无刷盘机会」——**实测**：Windows 路径工作正常）；在途批次（开始于杀前、响应未达）统计 + 被杀前最后一秒写吞吐；同目录同端口重启 + 健康等待 + 重启耗时；逐批 COUNT/SUM/MIN/MAX（一条 GROUP BY TIME(1m) curve 同时取 COUNT 与 SUM：count=Σpoint.count、sum=Σavg×count；重复 ts 由引擎去重，预热与 batch 0 的时间戳重叠不会虚增计数——BTreeMap insert 语义 + 短跑确认）、逐设备多余行数 ≤ 在途×行数、逐设备 LAST 精确或在途解释；结果 JSON（二进制 SHA256、参数、杀时信息、确认/在途计数、重启耗时、逐设备结果、判定与理由）；`--keep-data`/`--server-cpus`（taskset）。
**自测状态**：写/杀/确认日志/在途统计/重启全链路在 Windows 实测通过（~4000 确认批）；验证阶段因 §5 现象未完成过一次完整 PASS——脚本如实 FAIL。Linux SIGKILL、taskset 路径未验证（S3）。

**E5 三组工具：全部未做（按 pm 指令停止开工）**：
- A 组（线程对进程）：**无需新工具**——`--client-mode thread|process` 已具备（batch-2），但 runner 的 `--mode shm-only` 单介质入口未实现，A 组命令行尚不可跑。
- B 组（写入并发 6/3/0 + 复用数据目录只读）：`--post-write-read-sec`、只读阶段编排（`--writers 0 --query-end-ts <frontier>`）、`postread_*` summary 键——未实现。驱动侧已具备全部原语（`--writers 0` 不预热、`--query-end-ts`、`write.frontier_ts_ms`）。
- C 组（关 Compaction 堆文件、按档位停、手工 compact）：`--mode shm-only`、`--files-target`/`--files-max-sec`/`--files-read-sec`、四阶段编排、`--server-extra-args` 透传——未实现。已确认的前提事实：`POST /api/v1/admin/compact` 存在且同步返回统计（server.rs:456），`--compact-interval-secs 0` 关周期 Compaction 需经 `--server-extra-args`（runner 尚无此参数）。
- 第 6 部分的用法文档（`reports/2026-12-18-clean-machine-harness-usage.md`）：未做。

## 7. 下一阶段开跑前还缺什么

1. **测试机侧（S3 前置）**：`rustup target add x86_64-unknown-linux-musl`（环境调查确认未装；static.rust-lang.org 可达）；Docker 基础镜像拉取走国内 mirror 的可用性未实测（Docker Hub 直连 rc=7 不通）；SELinux Enforcing 与 THP `always` 的影响评估。
2. **工具链在 Linux 未验证的项**：taskset 绑核全链路、SIGKILL、`/proc` 采样真实数值（线程级/客户端/核心）、真实 Ctrl-C 中断、remote_exec 的 put/get、进程模式在 fork 下的行为、kill9 脚本完整流程。
3. **kill9 验证阶段**：§5 的 Windows 现象——建议改为从独立子进程发起验证连发（恢复独立性），并在 Linux 上确认现象是否不存在；unverified→FAIL 的口径保留。
4. **E5 工具缺口**：`--mode shm-only`、B 组只读阶段编排、C 组四阶段编排与 `--server-extra-args`、A 组直接可跑（依赖 shm-only）；用法文档。
5. **观测缺口（属 crates/，不在本阶段改动）**：维护线程与 accept 线程在基线版本未命名（15 字符 comm 归不了组，只能逐线程列出 + 结合 Compaction 周期判断——推测）；服务端没有脏桶数与查询耗时打点，「脏桶数」从外部观测不到——本轮用按查询类型延迟、active_files 序列、手工 compact 耗时、按线程 CPU 代替；建议后续给维护线程命名、加服务端指标。
6. **口径提示**：`.200` 的 B4 读延迟与新的滑动窗口口径不可比（§4）；`.200` 磁盘组是 ext4，干净机是 xfs，fsync 行为不可直接横比。

## 8. 未在真实 Linux 上验证的全部项

taskset 绑核链路；SIGKILL；`/proc` 采样真实数值（进程/每核/每线程/进程树/active_files 对真实服务端）；真实 Ctrl-C（SIGINT/SIGTERM）中断路径；remote_exec put/get；mixed 进程模式在 Linux fork 下的行为；kill9 完整流程（含 SIGKILL + taskset）；runner `--client-mode` 真实传参链路。

## 9. 最终验收输出（分支头 `7b2db6c`）

```
cargo check --workspace --all-targets
  Finished `dev` profile [unoptimized + debuginfo] target(s) in 0.55s   （0 errors / 0 warnings）
cargo test --workspace
  cargo-test total passed: 60 failed: 0
python -m py_compile scripts/perf_http_bench.py scripts/perf_shared_host_runner.py scripts/remote_exec.py scripts/selfcheck_perf_tools.py scripts/kill9_recovery_check.py
  py_compile: 5 scripts OK
--help：perf_http_bench / perf_shared_host_runner / remote_exec / kill9_recovery_check 全部正常；
  mixed 子命令含 --client-mode 与 --query-window-* / --no-warmup（grep 命中 7 行）
python scripts/selfcheck_perf_tools.py
  == done: 8 check groups, 0 failure(s) ==
清理确认：tasklist 无 rexdb-server 进程；本工作产生的 $TEMP 临时目录已删除
  （其余 rexdb_* 临时项属其他会话，未动）
```

## 10. git 状态

```
$ git log --oneline 0d5f0be..HEAD
7b2db6c docs(test): ingest raw perf-data archives and batch-3 evidence
08438ff test(bench): kill-9 recovery check script (WIP on Windows verify-phase refusals)
596543a test(bench): per-thread server CPU sampling and client process-tree CPU
3eedd08 test(bench): sliding aggregation query window follows the write frontier
8365b37 docs(test): batch-2 acceptance evidence and report section
aa515cc Merge branch 'master' into test/clean-machine-harness
ab442ac test(bench): process-mode mixed client, per-query-type read latency, active_files sampling
263ae60 docs(test): fix interim report S4 B4 column to merged CLEAN medians
bb44da8 docs(test): commit clean-machine env survey raw archive
c9b29ed test(bench): harden perf harness, add remote_exec and env survey
74da291 docs(test): correct interim host200 denoised perf report
（master 侧合入：ad66e4e、65fe8c1、8eb8e98、914035d）

$ git status --short
（空 —— 工作树干净）
```
