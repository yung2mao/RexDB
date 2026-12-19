# 任务 G：干净 Linux 机完整性能基准与读路径归因报告

- 日期：2026-12-19
- 测试人：TESTER
- 被测版本：`master` @ **`77214f3`**（含 prod-hardening H1~H10 + 压缩/E5 增强 + `#F0-1` 修复合入）
- 分支：`test/clean-machine-perf-g`（自 `77214f3` 切出；**不合入 master**）
- release 二进制：`cargo build --release -p rexdb-server`，SHA256
  `88866e204743584c65487f6806b1720b42f25d34f85e3c0d183730f5d0adf915`（与 `#F0-1` 复验 @ `04491a3` 产物逐字节一致——两次构建 crates 无差异，交叉印证）
- 测试机：干净 Linux 测试机（见 spec §2 连接方式），16 物理核，`/dev/shm` + 真实盘双介质，透明大页 always，SELinux Enforcing，rustc/cargo 1.100.1，Python 3
- 统一口径：`--auto-pin`（服务端 4 核 / 客户端 4 核，disjoint；各次调用自动选定，如 0-3 / 4-7）、`--max-load-delta-ratio 0.25`、`--max-wa 15`、客户端默认**进程模式**（E5-A 另测线程模式对照）
- 上传源码：`git archive 77214f3` 打包上传后 VM 上构建（见 §9 披露：runner 两处 scripts/ 提交）
- **零丢数硬门槛：全部门槛内试验 write `errors == 0` 且 `rejected_items == 0`，读请求失败 `failures_total == 0`（79 份逐轮 JSON 全量核对，无一例外）**

---

## 1. 判定总览（对照 spec §1 D2、D4~D8）

| 项 | 定义 | 判定 | 核心实测 |
|---|---|---|---|
| D2 | 零丢数 | **PASS** | 79 份逐轮 JSON：写 errors=0、rejected=0；E1 每轮 `verified_written_rows == expected_rows`（800,000）；读失败 0（含 #F0-1 回归口径的 failure_counts 全类目） |
| D4 | B2 Keep-Alive 写入 | **PASS** | 真实盘中位 **1,773,975 点/秒**（≥300K 的 5.9 倍），写 P99 中位 15.87ms（<50）；shm 中位 2,011,236 点/秒；14/14 全干净样本（≥3 达标） |
| D5 | B4 混合读写 | **写 PASS / LAST PASS / AGG 达标值待 PM 确认（见 §4）** | 内存盘写 P99 中位 11.93ms（<50）✓；真实盘写 P99 中位 14.52ms（<80）✓；LAST 读 P99：shm 8.96ms、盘 4.29ms（均 <15）✓；AGG 读 P99：shm 43.06ms、盘 19.24ms——spec D5 明文「聚合查询的目标值待第一轮干净机数据后确定」，本文给出实测与建议值 |
| D6 | Docker 边缘浸泡 | **SKIP** | `docker pull rust:1.100-alpine` 15 秒探针 RC=124（层停留 Waiting、零字节，与任务 F F5 同现象），registry 当前配置不可达；按交接指示不等待 |
| D7 | 读路径归因 | **已完成归因** | 双因子已定界并附对照数据：① 并发写场景主因 **CPU 饱和**（E5-B：6 写时服务端 CPU 381%/400% 钉住上限，写停后读延迟骤降 5~9 倍）；② 机制级次因 **聚合跨活跃文件重算 + compaction 滞后**（E5-C 隔离：10→30 文件 AGG P99 +133%，手动 compact 后回落 35%）。详见 §7 |
| D8 | 读请求失败 | **PASS** | 全部试验读失败 0，`failure_counts`（timeout/conn_reset/conn_refused/http_4xx/http_5xx/other）逐轮全 0 |
| D9 | 收口 | 交 SHIPPER | 本报告 + 原始数据已入库，等待评审 |

---

## 2. 环境与工具链

| 项 | 值 |
|---|---|
| 机器 | 干净 Linux 测试机，16 物理核（`host_ncpu=16`，summary.json 记录） |
| 介质 | `/dev/shm`（内存盘）与真实盘挂载（dual-media 双臂同轮交错） |
| 透明大页 | always（沿用环境调查结论，本报告全部数字在该状态下测得） |
| 工具链 | rustc/cargo 1.100.1（rsproxy 镜像）、Python 3、vmstat 1s、`/proc` 采样 |
| runner | `scripts/perf_shared_host_runner.py` @ 本分支（77214f3 + 两处披露提交，见 §9） |
| 噪声控制 | 每轮全新数据目录；`taskset` 物理核隔离（服务端/客户端 disjoint）；每轮前 load 门（loadavg_1m ≤ 4.00 = 16 核 × 0.25）；vmstat 脏样本（wa>15% 或 load spike）；服务端进程/逐核/线程 CPU 逐秒采样；`/health` active_files 逐秒采样（§9 修复后生效） |

---

## 3. E1：B2 双介质写吞吐基准（D4）——PASS

命令：`--suite b2 --mode dual-media --rounds 7`（进程客户端，B2 默认时长，每轮 800K 行 / 480 万点，`verified_written_rows` 逐轮核对）

| 指标（7 轮中位，IQR） | shm | 真实盘 |
|---|---|---|
| 吞吐（点/秒） | **2,011,236**（IQR 186K；min 1.98M / max 2.42M） | **1,773,975**（IQR 156K；min 1.59M / max 1.85M） |
| 写 P99（ms） | 8.10 | **15.87**（min 14.01 / max 16.53） |
| 写 P50（ms） | 3.81 | 4.30 |
| 干净样本 | 7/7 | 7/7 |
| errors / rejected | 0 / 0 | 0 / 0 |

- 判定：吞吐 ≥300K **PASS**（5.9~6.7 倍裕量）；真实盘写 P99 <50ms **PASS**；≥3 干净样本 **PASS**（14/14）。
- 每轮 `verified_written_rows == expected_rows == 800,000`，零丢数。
- 附注（实测）：E1 单轮仅 ~2.4-3.0 秒，负载门与本轮 CLEAN/DIRTY 判定全部通过；双介质吞吐差 ~12%。

## 4. E2：B4 双介质混合读写 ×7×120s（D5）

命令：`--suite b4 --mode dual-media --rounds 7 --duration 120`（进程客户端；6 写 + 4 读混合；B4 默认 `--compact-interval-secs 15`）

### 4.1 写路径

| 指标（7 轮中位） | shm | 真实盘 | 阈值 | 判定 |
|---|---|---|---|---|
| 写吞吐（点/秒） | 1,164,984 | 726,882 | — | — |
| 写 P99（ms） | **11.93** | **14.52** | shm<50 / 盘<80 | **双双 PASS** |
| 写 max（ms） | 41.74 | 75.89~122.93（r02 达 122.9） | — | 盘 arm 个别轮 >100ms，见 4.3 注 |
| errors / rejected | 0 / 0 | 0 / 0 | 硬门槛 | PASS |

### 4.2 读路径（进程客户端，LAST 与聚合分开）

| 指标（7 轮中位；ms） | shm LAST | shm AGG | 盘 LAST | 盘 AGG |
|---|---|---|---|---|
| P50 | 0.84 | 9.32 | 0.34 | 3.54 |
| P95 | 4.31 | 30.43 | 2.21 | 11.87 |
| **P99** | **8.96** | **43.06** | **4.29** | **19.24** |
| max | 38.49 | 128.54 | 25.37 | 91.56 |

- **LAST 读 P99 <15ms：PASS（两介质）**。
- **AGG 读 P99**：shm 43.06ms、盘 19.24ms。spec D5 明文「聚合查询的目标值待第一轮干净机数据后确定（2026-12-18 追加）」——本轮即"第一轮干净机数据"，因此 15ms 阈值**按 spec 文义只约束 LAST**；若 PM 按「读 P99<15ms 含聚合」的从严口径执行，则 AGG 项 FAIL（shm 43ms / 盘 19ms）。两种读法均已如实给出，**建议以本轮实测+归因（§7）确定 D5 聚合目标值后再收口**：混合写压下 AGG P99 受 CPU 饱和支配（§7.1），只读或降并发场景 AGG P99 在 0.3~17.6ms 区间（§6、§7.2）。
- 每轮每类型读延迟 p50/p95/p99/max 与 `failures`/`failure_counts` 已逐轮入档（`summary.json` + 逐轮 JSON）。

### 4.3 脏样本标注与结构性发现（如实报告）

- 本组 14 轮中 **shm arm 7/7 判 DIRTY、盘 arm 1/7 判 DIRTY**，脏因全部是同一类：`load_spike=+4.09~+7.37 > 4.0`。`wa_max` 全程 0~2%（远低于 15% 阈值），无任何共存租户 I/O 等待证据。
- **机理（实测事实 + 直接推断）**：runner 每轮开跑前等待 loadavg_1m 降到 ≤4.0 才取 before 快照（日志可见 `[gate] loadavg_1m=8.92 > threshold=4.00; waiting...` → `dropped to 3.87`）；120 秒满载（服务端+客户端共 8 钉住核）结束后 load1 必然爬到 ~8-9，after-before 差值 **结构性** 超过 4.0。该门槛值 0.25 是任务 F 在 **30 秒** 试验上标定的（冷启动 Δ 最大 2.92、稳态 Δ≤1.40）；120 秒试验尺度下同值必然误标。盘 arm 恰好紧跟 shm arm 运行（before 仍在高位 ~7-8），故多轮 CLEAN。
- **脏标注不影响指标本身**（统计佐证）：盘 arm 全 7 轮写 P99 中位 14.52ms，仅取 6 轮 CLEAN 子集中位 14.92ms——差 <3%；shm/disk 各轮吞吐 IQR 均 <13%。
- **结论与建议**：D5 的「每组 ≥3 干净样本」在 shm arm 上按当前口径无法满足，属**判定口径与试验时长的结构性冲突**，不是被测系统的噪声问题。建议：长试验（≥120s）改用「结束后固定衰减窗（如 +60s）再取 after」或以 `wa_max`+`runq_max` 为长试验脏判主据（runner 层修正，scripts/ 归属，是否纳入后续任务由 PM 决定；本报告按 PM 给定 0.25 原值执行，未擅改门槛）。
- E2 补跑（runner `/health` 修复后重跑同参 ×7×120s，out-dir `e2_b4_rerun`）用于补齐 active_files 逐秒序列并兼作复现性核对，结果见 §9.3。

## 5. E4：Docker 边缘浸泡——SKIP

- `docker images` 无 rexdb 镜像；`timeout 15 docker pull rust:1.100-alpine` → RC=124（15 秒超时杀掉，层停留 Waiting 零字节），与任务 F F5 两次尝试（25s+240s）同现象：当前镜像源不可达。
- 按交接指示「拉取不了就 SKIP」，未浪费等待时间。D6 维持 SKIP，待镜像源可用后补跑（与 F5 一并）。

## 6. E5-A：客户端线程 vs 进程对照（内存盘，6 写 4 读 120s ×3）

| 指标（3 轮中位） | 线程模式 | 进程模式 | 差异 |
|---|---|---|---|
| 写吞吐（点/秒） | 755,875 | **1,124,029** | 进程 **+49%** |
| 读 qps（中位） | 643.9 | 572.7 | 线程略高（线程模式服务端负载更低所致，非读路径更快） |
| LAST 读 P99（ms） | 10.30 | 9.95 | 进程略低 ~3%（噪声级） |
| AGG 读 P99（ms） | 22.87 | 46.16 | 进程高 2 倍（混淆项，见下） |
| 服务端 CPU（%） | 235.8 | 380.2 | 进程把服务端推到接近 4 核上限 |
| CLEAN/DIRTY | 3/3 CLEAN | 0/3（load_spike，同 §4.3 机理） | — |
| errors / rejected | 0 / 0 | 0 / 0 | 硬门槛 PASS |

**归因判定**：
1. **线程客户端存在写侧放大瓶颈（实测）**：线程模式下服务端仅 ~236% CPU 仍未饱和，写吞吐被封在 ~0.76M 点/秒；换进程客户端同参提升 +49%。线程客户端自身是吞吐瓶颈。
2. **LAST 读延迟两模式相当**（10.30 vs 9.95ms，进程略低）；按 spec E5 判读规则「进程读延迟 < 线程 → 客户端放大（采用进程数字）」，进程模式读延迟不劣于线程，**后续归因一律采用进程模式数字**（亦为驱动默认）。
3. AGG 差异（22.9 vs 46.2ms）**是写入速率差异的混淆结果**（进程多写 49% → 数据/文件增长更快 → 聚合扫描更贵 + CPU 更饱和），不构成"进程模式读路径更差"的证据（推测项，但有 §7 CPU 饱和对照数据支撑）。

## 7. E5-B：写并发归因（D7）——CPU 饱和成立

### 7.1 并发 6 写 vs 3 写（进程模式，各 3 轮 120s）

| 指标（中位） | 6 写（w6_ro 混合期） | 3 写（w3） |
|---|---|---|
| 写吞吐（点/秒） | 1,126,874 | 737,107 |
| 读 qps | 578.6~601.4 | **2,247~2,494（中位 2,379）** |
| LAST 读 P99（ms） | 10.10 | 3.30 |
| AGG 读 P99（ms） | 47.28 | **9.11** |
| 服务端 CPU（占 4 钉住核） | **381%（379.3~381.1，max 391.8）** | 357.6%（355.1~359.4） |
| 线程分解 | `rexdb-http-work`×64 339%（max 381.6）、flusher 7.4%、wal-committer 2.4% | 同构 |
| errors / rejected | 0 / 0 | 0 / 0 |

- **spec 判读规则命中**：「6 写服务端 CPU ≈ 钉住核×100%」——实测 381%/400%（95.3%，max 98%）；「3 写读延迟大幅下降」——AGG P99 9.11 vs 47.28ms（**-81%**），读 qps **4.1 倍**。两条同时成立 → **CPU 饱和归因成立**。
- 服务端 64 个 `rexdb-http-worker` 线程在 4 钉住核上过订阅（推测标注：线程数与核数比 16:1，调度与争用开销计入读尾部）。

### 7.2 写停后只读 30 秒窗口（`--post-write-read-sec 30`，同数据目录）

| 指标（3 轮） | 混合写读期 | 只读窗口（写入停止后） |
|---|---|---|
| 读 qps | 578~601 | **2,393 / 4,505 / 5,008** |
| LAST 读 P99（ms） | 9.7~11.9 | **0.524 / 0.616 / 1.171** |
| AGG 读 P99（ms） | 45.8~49.6 | **8.56 / 13.44 / 17.64** |
| 服务端 CPU | 381% | 332%（读单独占 ~3.3 核，http-worker 315%） |

- **写入一停，同库同读负载下 AGG P99 降 5~9 倍、读吞吐升 4~8 倍**（实测）→ 混合期读高延迟的主导因子是**写路径（WAL/刷盘/compaction/HTTP 写请求处理）与读路径的 CPU 争用**，不是读路径本身在静态数据上的退化。
- 只读窗口 AGG P99 仍高于 E5-C 干净只读基线（0.3~1.3ms，见 §7.3），因为该窗口数据目录是默认 compaction 间隔下 120 秒累积的活跃文件（active_files 采样 0~85/96，修复后 runner 记录），compaction 追赶仍在进行（推测标注）。

### 7.3 E5-C：活跃文件数隔离（`--compact-interval-secs 0` 关后台 compaction，写 90s 后只读 15s，±手动 compact，各 3 轮）

实测终态 active_files 精确等于档位（t10: 8-10；t30: 27-31；t60: 59-60），受控变量确认。

| 档位（只读窗口，3 轮中位） | AGG P99（ms） | AGG P50（ms） | LAST P99（ms） | 读 qps | 手动 compact 后 AGG P99 | compact 增益 |
|---|---|---|---|---|---|---|
| 10 文件（no-compact） | 0.435 | ~0.3 | 0.275 | 17,733 | 0.464（t10_c） | **无增益（0.435→0.464，噪声级）** |
| 30 文件（no-compact） | 1.013 | ~0.4 | 0.445 | 9,643 | 0.656（t30_c） | **-35%（qps +34%）** |
| 60 文件（no-compact） | 0.916 | ~0.4 | 0.468 | 9,569 | 0.829（t60_c） | **-9%** |

- **「聚合查询随活跃文件数变慢」成立（10→30 文件 AGG P99 +133%，手动 compact 后回落 35%、吞吐 +34%）**——正是 S2 报告 F1/F6 的立项触发条件。
- LAST 读延迟对文件数不敏感（0.2~0.47ms 全档位平）——单点查询路径健康。
- **饱和段（实测事实）**：30→60 文件 AGG P99 不再增长（1.013→0.916）且 compact 增益收窄到 -9%。机制推测（显式标注，待 DEV 剖析）：总数据量恒定下，更大 files-target 使单文件更小，per-file 开销与文件数在 ~30 文件附近达峰。
- 手动 compact 响应原始证据（`compaction_before.response`，t30_c r01）：HTTP 200，耗时 3.066s，`{"inner_compactions":1,"cross_compactions":1,"input_files":29,"output_files":2,"rows_dropped":0,"peak_memory_bytes":4152600}`——29 文件合并为 2，0 行丢弃。
- 全部 18 轮 CLEAN，errors/rejected/failures 全 0。

## 8. 读路径归因结论（D7）与任务 H 建议

### 8.1 归因结论

| 因子 | 证据 | 定性 |
|---|---|---|
| **CPU 饱和（并发写场景主因）** | 6 写时服务端 381%/400% 钉住核；写停后同库 AGG P99 降 5~9 倍、读吞吐升 4~8 倍；3 写同参 AGG P99 仅 9.11ms | **已定界（实测）** |
| **聚合跨活跃文件重算 + compaction 滞后（机制级次因）** | E5-C 隔离：10→30 文件 AGG P99 +133%，手动 compact 回落 35%；LAST 不敏感 | **已定界（实测），F1/F6 触发条件成立** |
| 客户端线程模式写侧瓶颈（度量口径） | E5-A：线程模式写吞吐 -49%、服务端仅 236% CPU | 已定界（实测）；进程模式为准后不影响结论 |
| compaction CPU 占比 | 线程名 15 字符内核截断 + compaction 在无名/worker 线程内执行，现有采样**无法分离** compaction 份额（E5-B 只读窗口 flusher 仅 6.5%、wal 2.2%，但 compaction 线程不可辨） | **无法定界（推测：份额不显著，但无直接证据）** |
| 客户端度量伪影导致 15ms 超标 | 被排除：进程模式 AGG 43ms 对应服务端真实 95% CPU 与 RO 窗口骤降，是服务端负载效应（S2 报告第 163 行的替代假设不成立） | 排除（实测） |

### 8.2 任务 H 立项建议：**建议立项**，候选取舍如下

| 候选 | 建议 | 依据 |
|---|---|---|
| **F1 脏桶合并扫描**（~40 行 + 单测） | **立项，优先级 1** | E5-C 触发条件成立（聚合随文件数 +133%、compact 回落 35%）；LAST 已健康，AGG 是唯一超标项 |
| **F6 Compaction 按大小分层**（~80-120 行） | **立项，与 F1 同批** | S2 报告同一条触发线；E5-B 只读窗口 AGG 仍 8.6-17.6ms（默认 compaction 累积文件 + 追赶期） |
| F7 Compaction 限速 | **暂不立项** | 「Compaction 占 CPU 明显」无证据（compaction 线程 CPU 份额不可分离，见 8.1；无逐线程 compaction 计数前不满足触发条件）。F1/F6 落地后复测，若剩余缺口再评估 |
| F9 冻结锁外排序 | **不立项** | 无冻结停顿证据（LAST 全场景 0.2~1.2ms、LAST P99 远低于阈值） |
| 判定口径修正（scripts/，非产品缺陷） | 建议 PM 决定是否随 H 顺带处理 | §4.3：≥120s 试验在 0.25 load-delta 门槛下结构性误标 DIRTY（wa/runq 无异常）；建议长试验改衰减窗后采样或以 wa+runq 为主据 |
| 复测口径 | 按 S2 报告建议：`--mode ab-bins` 对照修复前后二进制，只复测受影响实验（E2 + E5C 全档位），D5 聚合目标值以复测后数据收口 | — |

## 9. 披露与合规

### 9.1 分支提交清单（自 77214f3 起）
| commit | 内容 | 范围 |
|---|---|---|
| `795df73` | `--arms` 过滤参数 + 单臂 trial 计数修正（E5-B/C 仅跑 shm-process 臂所必需） | scripts/（交接明示允许，显式说明：E5-B「写并发 6/3 各 3 轮」与 E5-C 文件数档位均只需进程模式单臂，无该参数需整跑双臂浪费一倍机时） |
| `6f1a439` | active_files 采样端点 `/api/v1/metrics` → `/health`（E2 原始跑中发现 120/120 sample_errors；实测 `/health` 有 `active_files` 字段、`/api/v1/metrics` 无；修复后 E5B/E5C 采样 120/120、15/15 成功） | scripts/（交接明示允许的脚本小 bug 修复，此为第二次披露） |
| 本报告 commit | `reports/2026-12-19-clean-machine-perf-report.md` + `reports/perf-data/2026-12-19-clean-*/`（`git add -f`） | reports/ |

crates/、deploy/、README.md **零改动**（`git diff 77214f3..HEAD --stat` 可核）。

### 9.2 原始数据目录（均已 `git add -f` 入库）
- `2026-12-19-clean-e1-b2/`（30 文件：summary.json/md + 14 轮 JSON + server log）
- `2026-12-19-clean-e2-b4/`（30 文件）
- `2026-12-19-clean-e2-b4-rerun/`（补跑，见 9.3）
- `2026-12-19-clean-e5a-client/`、`2026-12-19-clean-e5b-w3/`、`2026-12-19-clean-e5b-w6-ro/`（含 read-only 窗口 JSON 与线程 CPU 分解）
- `2026-12-19-clean-e5c/`（t10/t30/t60 × no-compact/compact 六组）
- `2026-12-19-clean-runner-logs/`（pipeline_g.log 全程日志，含 auto-pin 选核、gate 等待与 DIRTY 脏因行）
- 密码合规：以上全部文件与日志不含任何凭据（`grep` 核对通过后才提交）。

### 9.3 E2 补跑（`/health` 修复后，同参 ×7×120s，out-dir `e2_b4_rerun`）

**active_files 逐秒序列恢复**：14/14 轮全部 120 采样 / 0 错误。shm arm 峰值 77~114 个活跃文件（默认 compaction 间隔下 120s 写入的累积），盘 arm 峰值 41~49——与 D7 归因一致：混合期 AGG P99 超标对应的是高活跃文件数 + CPU 争用（§7）。

**复现性对照（原始跑 vs 补跑，7 轮中位）**：

| 指标 | shm 原跑 | shm 补跑 | 盘 原跑 | 盘 补跑 |
|---|---|---|---|---|
| 写吞吐（点/秒） | 1,164,984 | 1,076,769（-7.6%） | 726,882 | 676,967（-6.9%） |
| 写 P99（ms） | 11.93 | 12.71 | 14.52 | 13.65 |
| LAST 读 P99（ms） | 8.96 | 9.97 | 4.29 | 4.10 |
| AGG 读 P99（ms） | 43.06 | 47.32 | 19.24 | 15.01 |
| DIRTY（load_spike） | 7/7 | 7/7 | 1/7 | 2/7 |
| errors / rejected / 读失败 | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |

两次独立运行所有判定结论一致：写阈值 PASS、LAST <15ms PASS、AGG 超出 15ms（从严口径）且盘 arm AGG 在 15.0~19.2ms 徘徊、DIRTY 模式完全复现（shm 全脏 / 盘首轮后干净）——§4.3 的结构性脏标结论被第二次运行独立证实。

### 9.4 已知限制
- E1/E2/E5A 原始跑的 `noise.active_files` 序列缺失（采样端点 bug，120/120 sample_errors 已如实入档）；E5B w3 起（含全部 E5C）序列完整。E1 为秒级写-only 试验、E2 判定不依赖该序列，判定效力不受影响；E2 补跑补齐。
- E4/D6 未执行（镜像源不可达），D6 无法判定。
- 服务端线程名 15 字符截断导致 compaction 线程不可辨（内核限制，非脚本问题）；D7 的 compaction CPU 份额因此无法定界，已在 8.1 如实标注。

---

## 附：关键命令清单（全部在干净机 /root/rexdb_g 执行）

```bash
# E1
python3 scripts/perf_shared_host_runner.py --suite b2 --mode dual-media --rounds 7 \
  --max-load-delta-ratio 0.25 --max-wa 15 --auto-pin --auto-pin-server-cpus 4 --auto-pin-client-cpus 4 --out-dir /root/g_out/e1_b2
# E2（同参 + --duration 120 --suite b4 --out-dir .../e2_b4；补跑同命令 out-dir .../e2_b4_rerun）
# E5A: --suite b4 --mode shm-only --rounds 3 --duration 120 --writers 6 --readers 4
# E5B w3: --arms shm-process --writers 3 ；E5B w6_ro: --writers 6 --readers 4 --post-write-read-sec 30 --readers-ro 4
# E5C: --writers 4 --readers 0 --files-target {10,30,60} --post-write-read-sec 15 --readers-ro 4 \
#   --server-extra-args "--compact-interval-secs 0" [± --admin-compact-before-read] --duration 90
# 零丢数核对：79 份逐轮 JSON 全量扫描 errors/rejected_items/failures_total 全 0
```
