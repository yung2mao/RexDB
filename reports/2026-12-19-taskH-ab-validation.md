# 任务 H：干净 Linux 机 A/B 复测报告 — 77214f3 基线（A）vs 87de9ef（F1+F6）（B）

- 日期：2026-12-19
- 执行人：TESTER（RexDB Orca 工作组）
- 任务来源：PM 消息 msg_d0da95cd8d63（「任务 H 干净 Linux 机 A/B 复测」）
- 结论：**E2/E5C 全部有效样本内 B 相对 A 取得 AGG P99 -49%/-51%、读 QPS +79%/+50%；写入吞吐 -15.8%/-17.9%（仅并发读写负载下）；LAST 双介质均 <10ms 达标；AGG P99 真实盘 9.45ms 达标（≤15ms），shm 21.79ms 未达标但较 A -49%。99/99 单测、优雅停机 3/3、零丢数、无 fd 泄漏、compact_full 真实数据验证通过。是否接受 -16~18% 写入代价换读路径收益，交 PM 决策。**

## 1. 测试对象与环境

| 项 | 值 |
|---|---|
| 臂 A（基线） | master @ `9fbeaf5`（crates/ 与 77214f3 零差异） |
| A 二进制 SHA256 | `88866e204743584c65487f6806b1720b42f25d34f85e3c0d183730f5d0adf915`（与 PM 交付哈希**逐字节一致**，构建可复现性再次确认） |
| 臂 B（优化） | feat/read-path-f1-f6 @ `87de9ef`（F1 脏桶合并扫描 + F6 分级压实 + rexdb-compact 线程命名） |
| B 二进制 SHA256 | `8a6328077e27b3321fae516c5d367e3420eba6c2f3471301c8a90484bd4ad893` |
| 测试机 | 干净 Linux VM，8 CPU / tmpfs 可用；本轮全程无共存租户（各 trial 前 load1_before ≤ 4.0，实测 2.66–4.00） |
| 工具链 | cargo（VM 热缓存）、`scripts/perf_http_bench.py`、`scripts/perf_shared_host_runner.py` @ 9fbeaf5（含 Task G 的 /health active_files 修复与 `--arms` 过滤） |
| 源码上传 | 一律 `git archive`；本报告与数据仅提交于 `test/clean-machine-task-h-ab` 分支，未改 `crates/`、`deploy/`、`README.md` |

## 2. 构建、静态检查与单测（实测）

| 检查 | 命令 | 结果 |
|---|---|---|
| cargo check（B 源码树） | `cargo check --workspace --all-targets` | CHECK_EXIT=0，0 errors / 0 warnings |
| 全量单测（B 源码树） | `cargo test --workspace` | **99 passed / 0 failed**（含 systematic_suite 13、chaos_recovery 4、确定性限频等；预期 99 = 96 + 3 Unix SIGTERM，一致） |
| 优雅停机 | `cargo test --release -p rexdb-server --test graceful_shutdown` | **3 passed / 0 failed** |

## 3. 有效样本口径（本轮执行结果）

- 口径：`wa ≤ 15%` 且无共存租户；120s 满载 trial 的 load1 自身后遗症（`load_spike` DIRTY）不判无效，原始 load1 照常记录。
- 实测：E2 全部 16 trial（2 介质 × 2 臂 × 4 轮）wa_avg 0.00–0.33%，load1_before 2.66–4.00 → **全部有效**。
- E5-C 全部 18 trial（3 档 × 2 臂 × 3 轮）dirty=False、wa=0.00 → **全部有效**。
- DIRTY 标记明细（仅自我后遗症，不影响有效性）：E2-shm A 3/4、B 3/4（load_spike +4.53～+6.73）；E2-disk A 1/4、B 1/4（+4.29/+4.59）。

## 4. E2 并发读写 A/B（4 轮 × 120s，server/client 各 4 核绑核；写入 4 + LAST/AGG 读各 4 并发）

### 4.1 shm（work-dir 在 /dev/shm；表中为中位数，括号 min–max）

| 指标 | A（9fbeaf5） | B（87de9ef） | B vs A |
|---|---|---|---|
| 写入吞吐 pts/s | 1,252,554（1,110,386–1,438,154） | 1,054,654（899,972–1,088,013） | **-15.8%** |
| 写入 P99 ms | 11.66（11.29–12.10） | 13.88（13.09–14.98） | — |
| LAST P50 ms | 0.81（0.76–0.95） | 0.77（0.74–0.98） | 中性 |
| LAST P99 ms | 9.12（8.24–10.05） | 9.77（8.99–12.02） | 中性 |
| **AGG P50 ms** | 9.91（9.09–10.67） | 5.00（4.94–5.30） | **-49.5%** |
| **AGG P95 ms** | 30.12（27.30–32.37） | 14.21（13.24–15.79） | **-52.8%** |
| **AGG P99 ms** | 42.93（38.23–46.89） | 21.79（20.19–24.64） | **-49.2%** |
| 读总 QPS（LAST+AGG） | 611（585–650） | 1,091（974–1,131） | **+78.6%** |
| 丢数（write err+rej + read err） | 0 | 0 | 硬门槛 PASS |
| active_files max（写读期） | 97（84–109） | 71（59–73） | -27% |
| wa_avg % | 0.00–0.06 | 0.00 | 有效 |
| load1_after（记录值） | 7.51–9.39 | 7.87–9.05 | 自身后遗症 |
| rexdb-compact 线程 CPU avg/max % | n/a（无此命名线程） | 26.6（25.8–27.3）/ 100.7 | 见 §6 |
| 服务端 RSS / HWM MB | 88–124 / 155–171 | 75–98 / 144–174 | 中性 |

### 4.2 真实盘（work-dir 在 /tmp）

| 指标 | A（9fbeaf5） | B（87de9ef） | B vs A |
|---|---|---|---|
| 写入吞吐 pts/s | 694,514（644,103–729,700） | 570,065（560,648–575,971） | **-17.9%** |
| 写入 P99 ms | 16.42（11.88–21.18） | 17.42（17.04–18.12） | — |
| LAST P50 ms | 0.35（0.31–0.40） | 0.38（0.36–0.39） | 中性 |
| LAST P99 ms | 4.53（4.15–4.85） | 4.85（4.67–4.91） | 中性 |
| **AGG P50 ms** | 3.48（3.24–4.14） | 2.51（2.47–2.58） | **-27.9%** |
| **AGG P95 ms** | 12.38（11.41–13.05） | 6.03（5.82–6.08） | **-51.3%** |
| **AGG P99 ms** | 19.37（18.02–20.88） | 9.45（9.14–9.54） | **-51.2%** |
| 读总 QPS（LAST+AGG） | 1,511（1,408–1,665） | 2,264（2,221–2,311） | **+49.8%** |
| 丢数（write err+rej + read err） | 0 | 0 | 硬门槛 PASS |
| active_files max（写读期） | 47（43–52） | 35（32–36） | -26% |
| wa_avg % | 0.14–0.23 | 0.23–0.33 | 有效 |
| load1_after（记录值） | 7.18–8.08 | 6.94–8.40 | 自身后遗症 |
| rexdb-compact 线程 CPU avg/max % | n/a | 19.0（18.8–19.7）/ 100.7 | 见 §6 |
| 服务端 RSS / HWM MB | 60–84 / 118–127 | 76–91 / 115–126 | 中性 |

## 5. E5-C 文件分层 A/B（`--compact-interval-secs 0`，4 writers × 90s 构建至 files_target 10/30/60，随后只读 AGG 15s）

| files_target | 臂 | 构建写 pts/s（中位） | 构建丢数 | active_files@read（min–max） | AGG P50 ms | AGG P95 ms | AGG P99 ms | AGG qps | 读失败 |
|---|---|---|---|---|---|---|---|---|---|
| 10 | A | 1,793,465 | 0 | 10（10–10） | 0.28 | 0.50 | 0.55 | 14,147 | 0 |
| 10 | B | 1,862,841 | 0 | 10（10–10） | 0.30 | 0.51 | 0.58 | 13,708 | 0 |
| 30 | A | 1,891,316 | 0 | 30（27–31） | 0.44 | 0.71 | 0.88 | 10,125 | 0 |
| 30 | B | 1,862,447 | 0 | 30（29–31） | 0.42 | 0.73 | 0.83 | 10,175 | 0 |
| 60 | A | 1,885,027 | 0 | 59（58–60） | 0.47 | 0.89 | 1.02 | 8,809 | 0 |
| 60 | B | 1,899,018 | 0 | 60（58–60） | 0.39 | 0.64 | 0.74 | 11,164 | 0 |

**解读（实测 + 标注推测）：**
- 实测：B/A 的 AGG P99 比值随文件档位单调下降：10 档 104.5% → 30 档 94.3% → 60 档 **72.8%**；AGG qps 同向（60 档 B +26.7%）。方向与 F1（脏桶合并扫描）随未合并文件数增多而获益的机制一致。
- 实测：本场景两臂 AGG 均为亚毫秒级（数据驻留内存、写后静止读），绝对差距小；**F1 的主要收益体现在 §4 的并发写读场景（AGG P99 -49%/-51%）**。
- 实测：构建期写入吞吐两臂持平（约 1.79–1.90M pts/s，中位差 <2%）——与 §4 中 B -15.8%/-17.9% 形成对照。
- 推测（有数据支撑，标注为推测）：§4 的写入回退主要来自 F6 压实线程与写/读在 4 核内抢 CPU（B 的 rexdb-compact 线程平均占 19–27% 单核、峰值 100.7%；E5-C 无并发读且 files_target 封顶时该线程无持续工作，写入即无回退）。

## 6. rexdb-compact 线程 CPU 占用（闭合任务 G 的 D7 归因缺口）

- 实测：B 的 `server_cpu.threads.by_name` 出现 `rexdb-compact` 命名线程（F 系列引入）；A 无此线程（其后台压实混在 unnamed 线程中，无法按名归因）。
- E2-shm B：avg 26.6%（25.8–27.3）/ max 100.7%（4 轮一致顶到单核满载）。
- E2-disk B：avg 19.0%（18.8–19.7）/ max 100.7%。
- E5-C（files_target 封顶、无周期压实）：未观察到持续占用（trial 内无 rexdb-compact 高占比记录，active_files 稳定在目标值）。
- 结论（实测）：F6 压实线程在满载并发负载下消耗约 0.2–0.27 个核，且存在短时单核打满的尖峰；这与 §4 写入回退幅度（-16~18%，对应 4 写核预算的 ~20%）量级吻合。（机制归因为推测，量级对应为实测。）

## 7. compact_full（`POST /api/v1/admin/compact`）真实数据验证（B）

前两次合成数据验证（v1/v2 脚本）因**测试脚本自身缺陷**空转（3000/1000 点未落盘成多文件 → input_files=0；单文件分区按设计被 planner 跳过），如实记录并在报告附录说明。最终采用 R6 遗留的**真实压测数据集**（B 臂 60s mixed bench，graceful 停机后 271 个 .rxf）完成验证：

| 步骤 | 实测结果 |
|---|---|
| 重启 server（`--compact-interval-secs 0`），恢复 `root.perf.*` 100 设备 schema | 健康 200；**graceful 重启后 schema 注册表完整恢复**（对比：任务 G E4 的注册表停滞仅出现在 kill -9 脏重启，本轮回归未复现该问题） |
| compact #1 | `inner=57, cross=1, input_files=128, output_files=58, rows_dropped=0, peak_memory_bytes=84,600`；文件数 **271 → 201** |
| compact #2（追加一遍） | `input_files=0`：剩余 201 个文件均为单文件分区，planner 按设计跳过（DEV 注释一致：合并只对多文件分区做） |
| 查询一致性（跨 compact #1 前后） | 3 设备 × 3 查询形态（COUNT 曲线 / LAST / AVG 曲线）**逐字节一致**（9/9；首轮脚本存在配对 bug 造成 6 例假差异，修正配对后确认，详见附录） |
| 总量交叉核对（100 设备全量 COUNT 求和 vs bench 写入记账） | 压实后 B 数据集 sum=13,830,980 vs `verified_written_rows`=13,830,500（+480）；**未压实的 A 数据集同样 +480**（13,842,280 vs 13,841,800）→ 差值源自压测脚本末波 in-flight 请求（4 writers × 120 rows = 480）的记账口径，**非压实丢数**；结合 rows_dropped=0 与逐字节快照一致，判定**压实无丢数** |

## 8. fd 泄漏硬门槛（60s mixed 4w4r，默认压实，运行中 + 停机后清点）

| 检查项 | A | B |
|---|---|---|
| 运行中 (deleted) fd / deleted .rxf fd | 0 / 0 | 0 / 0 |
| bench 零丢失（write errors/rejected + read failures） | 0 / PASS | 0 / PASS |
| `kill -TERM` 优雅停机退出码 | 0 | 0 |
| 停机后 .rxf 清点 | 213 个，全部为正常 `seq_*/unseq_*` 段文件 | 271 个，全部为正常 `seq_*/unseq_*` 段文件 |
| 判定 | **PASS** | **PASS**（首轮脚本的 MANUAL 提示系脚本正则漏配 `unseq_` 前缀，人工复核排除，见附录） |

## 9. D5 判定（读路径指标最终实测值）

| 指标 | 达标线 | A 实测（shm / 真实盘） | B 实测（shm / 真实盘） | 判定 |
|---|---|---|---|---|
| LAST P99 | （G 轮基准 ~10ms 量级内） | 9.12 / 4.53 ms | 9.77 / 4.85 ms | **PASS**（双介质、双版本均远低于 15ms；F1/F6 对 LAST 中性，无回退） |
| AGG P99 | ≤ 15ms（PM 本轮口径） | 42.93 / 19.37 ms | **21.79 / 9.45 ms** | 真实盘 **PASS**（9.45ms）；shm **未达标**（21.79ms）但较 A **-49.2%** |

- 说明：任务 G 期间 AGG 目标悬置（当时 AGG 与写路径混跑无法单独测量）；本轮为 A/B 双介质独立实测。AGG P95 在两介质均已 <15.3ms（B：14.21 / 6.03）。
- shm 场景 AGG P99 的剩余差距（21.79ms vs 15ms 线）：写实测 1.05M pts/s 满负载下 4 读核竞争 + 聚合计算本身为 CPU 密集（推测，量级依据：磁盘介质同负载下 B 已 9.45ms 达标，差异主要来自 shm 介质写吞吐更高→单位时间新脏数据更多）。

## 10. 结论与建议

1. **F1+F6 达成主要目标**：并发写读场景 AGG P99 双介质 -49%/-51%，读总 QPS +79%/+50%，active_files 峰值 -26~27%，LAST 中性，零丢数，无 fd 泄漏，内存中性，压实线程 CPU 占用可测可控（闭合任务 G 归因）。
2. **代价**：满载并发下写入吞吐 -15.8%（shm）/ -17.9%（真实盘）；写-only 场景无回退（E5-C 构建期两臂持平）。是否接受该写入代价属产品决策，**交 PM 决定**。
3. **遗留**：shm 介质并发写读下 AGG P99 = 21.79ms，仍高于 15ms 线（A 为 42.93ms）。如需达标，建议后续评估（仅建议，不属本任务）：进一步提高 shm 场景压实吞吐或在读路径对未密封尾部做增量聚合缓存（DEV 评估）。
4. 建议下一轮（如 PM 同意接受当前写入代价）：E4 注册表停滞问题在 graceful 重启下未复现，可安排 kill -9 脏重启专项复测以闭环任务 G 的 E4 SKIP。

## 附录 A：本轮执行命令与产物

- 流水线：`/root/pipeline_h.sh`（R1 构建/SHA → R2 check/test/GS → R3 E2 ab-bins shm+disk → R4 E5-C 三档 → R5 compact_full → R6 fd 泄漏），日志 `reports/perf-data/2026-12-19-taskH-ab/logs/pipeline_h.log`。
- E2：`perf_shared_host_runner.py --mode ab-bins --server-bin-a/-b --label-a A --label-b B --rounds 4 --duration 120 --max-load-delta-ratio 0.25 --max-wa 15 --auto-pin --auto-pin-server-cpus 4 --auto-pin-client-cpus 4`，work-dir 分别 `/dev/shm/rexdb_ab_e2` 与 `/tmp/rexdb_ab_e2`。
- E5-C：同上 + `--rounds 3 --duration 90 --writers 4 --readers 0 --files-target {10,30,60} --post-write-read-sec 15 --readers-ro 4 --server-extra-args "--compact-interval-secs 0"`，work-dir `/dev/shm/rexdb_ab_e5c`。
- 原始数据：`reports/perf-data/2026-12-19-taskH-ab/{e2_ab_shm,e2_ab_disk,e5c_ab_t10,e5c_ab_t30,e5c_ab_t60,logs}/`（含每轮 trial JSON、server 日志、summary.json）。

## 附录 B：测试脚本缺陷披露（均为本轮 harness 问题，非产品缺陷；结论均已用修正后方法复核）

1. `h_compact_full.sh`（v1）：合成 3000 点未密封成多文件 → input_files=0 空转；`grep "min":1.0` 与 API 整数化输出 `"min":1` 不匹配造成假阳性；「count=201/sum=401 异常」实为窗口边界内恰好 201 点、值和恰为 401（正确）。
2. `h_compact_full2.sh`（v2）：/admin/flush 后仅 1 个密封文件，planner 按设计跳过单文件分区 → 仍空转。改用真实压测数据集（附录正文 §7）完成验证。
3. `h_compact_real2.sh` 查询一致性首轮 6 例「差异」为脚本配对 bug（设备 × 查询形态交叉错位；对角线 3 例正确配对全部逐字节一致），修正配对后 9/9 一致。
4. `h_fdleak.sh` B 臂 MANUAL 提示：脚本文件名正则 `seq_[0-9]+\.rxf` 漏配 `unseq_` 前缀；实测 deleted_rxf_fds=0、停机后文件均为正常段文件，判定 PASS。
5. bench 记账 +480 差异：`verified_written_rows` 在计时窗口关闭时快照，末波 in-flight 请求（4×120=480 行）随后完成写盘；A/B 两数据集差值完全一致，排除压实丢数（§7）。
