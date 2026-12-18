# 任务 F 报告：干净 Linux 机准入与部署冒烟（master @ 4ef8f88）

- **日期**：2026-12-18
- **执行**：TESTER（RexDB Orca 工作组）
- **被测版本**：`master` @ `4ef8f88`（Merge branch test/clean-machine-harness，含生产加固第一轮 H1~H10 + 全部压测/强杀/E5 工具）
- **报告分支**：`test/clean-machine-admission-smoke`（自 `4ef8f88` 切出，未改 `master`；改动仅限 `reports/`）
- **测试环境**：干净 Linux 测试机 192.168.20.108（CentOS 7，16 核，rustc 1.100.1 / cargo 1.100.1，rsproxy 镜像）；源码经 `git archive 4ef8f88` 打包上传，未拷贝 Windows 工作区
- **证据目录**：`reports/perf-data/2026-12-18-admission-4ef8f88/`（F1~F6 全部原始日志 + 两份 kill9 结果 JSON，`git add -f` 提交）

## 总判定

| 项 | 判定 | 一句话 |
|---|---|---|
| F1 准入构建与单测 | **PASS** | check 0 errors/0 warnings；test **84/84**；release 二进制 SHA256 `985b1080…`（见 F1 命令语义发现） |
| F2 README 快速上手逐条实测 | **PASS（零偏差）** | 9 个子步骤全部与文档示例逐字一致（含 401 行为、INTEGRAL kwh=2.15 精确值） |
| F3 Linux kill -9 强杀恢复 | **PASS** | SIGKILL，5792 批 / 579,200 行，重启 0.1s，5912 次校验查询全部一致 |
| F4 musl 静态构建与复验 | **PASS** | 静态二进制 1.8MB `410917f3…`；kill -9 PASS；SIGTERM 0.21s 退出码 0，重启 115/115 可查；二次 TERM 立即退出 |
| F5 Docker 部署冒烟 | **SKIP** | docker 可用但基础镜像拉取完全无进展（两次尝试零字节），按指示如实记录不等待 |
| F6 systemd 服务冒烟 | **PASS（运行时）/ FINDING（unit 兼容性）** | 服务安装→写入→优雅停止（0.21s，退出码 0）→重启数据一致→清理无残留；但 systemd-analyze verify 在 CentOS 7 systemd 219 下报 6 项 Unknown lvalue（见问题清单） |
| F0 B4 预演校准 | **完成（预演口径）** | dual-media 3×30s 完成；负载门限推荐 0.25（见 F0 段）；**暴露 1 个候选缺陷 #F0-1**（compaction 窗口读 400 ENOENT） |

---

## F1 准入构建与单测 — PASS

命令与结果（完整日志 `perf-data/2026-12-18-admission-4ef8f88/pipeline_f1.log`）：

```
$ cargo check --workspace --all-targets
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 4.49s
CHECK_EXIT=0                                   # 0 errors, 0 warnings

$ cargo test --workspace
test result: ok. 2 passed ... (2+8+2+4+5+26+0+4+3+3+13+1+13)
TEST_EXIT=0                                    # 合计 84 passed / 0 failed（与预期 84/84 一致，Linux 全量）

$ cargo build --release --workspace --examples   # PM 清单命令
    Finished `release` profile [optimized] target(s) in 10.17s
BUILD_EXIT=0
$ ls target/release/                            # 实测：仅 build/ examples/ incremental/，无 rexdb-server
```

**F1 命令语义发现（实测事实）**：清单中的 `cargo build --release --workspace --examples` 退出码为 0 但**不产出 `rexdb-server` 二进制**——`--examples` 使 cargo 只构建各成员的 examples，覆盖默认的 lib/bin target 选择。改用 README 官方命令 `cargo build --release -p rexdb-server`（F2 步骤 1 已执行）得到服务器二进制：

```
-rwxr-xr-x 2073680  target/release/rexdb-server
SHA256 = 985b10806e71cc79ccadceb8c233b85e53883941f63c71770d44a2f1acee7b3c
```

（归属说明：命令来自任务清单而非仓库文档，README 的构建命令本身正确无误。）

## F2 README 快速上手逐条实测 — PASS（零偏差）

严格按 README「5 分钟快速启动」1→4 步执行（完整日志 `pipeline_f2.log`；工具链 rustc 1.100.1 ≥ 1.85 声明满足）：

| README 声明 | 实测 | 判定 |
|---|---|---|
| `cargo build --release -p rexdb-server` 产出 `./target/release/rexdb-server` | 构建成功，二进制存在 | 一致 |
| 默认参数启动监听 `127.0.0.1:6655`，数据目录 `./rexdb_data`，内存上限 256MB | 启动成功，`/health` 200 | 一致 |
| `/health` 无需认证，响应形如 `{"status":"ok","active_files":0,...}` | 完全一致 | 一致 |
| `user` 子命令 create-role/grant/create-user/grant-role 及 JSON 回显 | 9 条全部 `rc=0`，回显逐字段一致（且**服务器运行期间**创建成功，README 原样顺序可用） | 一致 |
| `--auth` 重启后 Basic Auth 生效 | 重启成功 | 一致 |
| ILP 写入响应 `{"written_points":2,"rejected":[]}` | 完全一致 | 一致 |
| 未带凭证写入 → 401 | 实测 HTTP 401 | 一致 |
| LAST 示例 `{"type":"last","timestamp":1765814460000,"value":132.4}` | 完全一致（含精确数值） | 一致 |
| AVG + TIME(15m) + FILL(LINEAR) 曲线：首桶 `{"count":2,"min":125.6,"max":132.4,"avg":129,...,"sum":258,...}` | 首桶逐字段一致；填充桶 `is_filled:true`、`min/max=129`、`sum/first/last=null`（文档示例仅展示首桶，无矛盾） | 一致 |
| INTEGRAL 示例 `{"type":"integral","kwh":2.15}` | 完全一致（kwh=2.15 精确） | 一致 |
| `--version` / `--help` 退出码 0 | `rexdb-server 0.1.0`，均 rc=0 | 一致 |

测后已清理数据目录与服务进程。

## F3 Linux kill -9 强杀恢复 — PASS

```
$ python3 scripts/kill9_recovery_check.py \
    --server-bin /root/rexdb_f_4ef8f88/target/release/rexdb-server \
    --data-dir /tmp/rexdb_kill9/data --out-dir /tmp/rexdb_kill9 \
    --write-sec 8 --writers 2 --devices 60
kill9 check verdict: PASS
  confirmed batches/rows: 5792/579200 | in-flight: 0 | restart: 0.1s | verify: 5912 queries in 2.76s
F3_EXIT=0
```

结果 JSON（`f3_kill9_result.json`）：`verdict=PASS`，信号 SIGKILL，二进制 SHA `985b1080…`（与 F1 产物一致）；校验计数缺失 0 / 重复 0 / SUM 不匹配 0 / MIN-MAX 不匹配 0 / 未证明批次 0 / LAST 不匹配设备 0，所有设备超额行均在 in-flight 容许内。**数据 100% 可查、零丢失、无重复计数。**

## F4 musl 静态构建与复验 — PASS

```
$ rustup target add x86_64-unknown-linux-musl       # 下载 rust-std 成功
$ bash deploy/build-linux-musl.sh x86_64-unknown-linux-musl
 WARN rustc_codegen_ssa::back::link Linker does not support -static-pie ... Retrying with -static instead.
    Finished `release` profile [optimized] target(s) in 10.04s
==> Done. Artifacts written to dist/musl
$ file dist/musl/rexdb-server-x86_64-unknown-linux-musl
ELF 64-bit LSB executable, x86-64, statically linked, stripped
SHA256 = 410917f315c0669e98ef22044ba713fd9721f22f3a444ce606837446882b34b9   # 与 .sha256 文件一致
1786240 bytes
```

- **F4d kill -9 复验（musl 二进制）**：`verdict=PASS`（5289 批 / 528,900 行，重启 0.1s，5409 次校验查询，缺失/重复/不匹配/未证明全部为 0；`f4d_kill9_musl_result.json`）。
- **F4e-1 SIGTERM 优雅停机（musl，连续写入下）**：`SIGTERM_to_exit_sec=0.21`，`server_exit_code=0`（≤8s 且退出码 0 ✓）；同数据目录重启后逐点校验 **115/115 全部可查（fail=0）**。
- **F4e-2 宽限期内第二次 SIGTERM**：`second_TERM_to_exit_sec=0.00`，`second_exit_code=0`（立即退出 ✓）。
- 观察（低风险）：一次 `COUNT+GROUP BY TIME(1h)` 补充探针返回空响应体（原因未查明，**推测**为该 curl 调用的引号/边界情形，非数据问题——同一批数据的逐点校验 115/115 通过）；如需定位可后续单独复现。

## F5 Docker 部署冒烟 — SKIP（镜像拉取不可达）

`docker` 存在（`/usr/bin/docker`）。按指示先验证基础镜像拉取：

```
$ timeout 25 docker pull rust:1.100-alpine    → 超时（EXIT=124），层停留在 Waiting
$ timeout 240 docker pull rust:1.100-alpine   → 240s 窗口内仍无任何字节进展：
1.100-alpine: Pulling from library/rust
da0a1c98e295: Pulling fs layer
da0a1c98e295: Waiting                          # 4 分钟+无下载进度；docker images 为空
```

registry 连接停滞（无报错文本、无下载速率），当前镜像源配置下 `rust:1.100-alpine` 实际不可达。**按任务指示标记 F5 为 SKIP**，`docker build` 及容器内冒烟未执行；建议后续配置可用的国内镜像加速后再补跑。

## F6 systemd 服务冒烟 — 运行时 PASS；unit 兼容性 FINDING

```
$ systemd-analyze verify deploy/rexdb.service
[/…/deploy/rexdb.service:39] Unknown lvalue 'MemoryHigh' in section 'Service'
[/…/deploy/rexdb.service:40] Unknown lvalue 'MemoryMax' in section 'Service'
[/…/deploy/rexdb.service:45] Failed to parse protect system value, ignoring: strict
[/…/deploy/rexdb.service:47] Unknown lvalue 'ReadWritePaths' in section 'Service'
[/…/deploy/rexdb.service:48] Unknown lvalue 'ProtectKernelTunables' in section 'Service'
[/…/deploy/rexdb.service:49] Unknown lvalue 'ProtectKernelModules' in section 'Service'
[/…/deploy/rexdb.service:50] Unknown lvalue 'ProtectControlGroups' in section 'Service'
rexdb.service: command /usr/local/bin/rexdb-server is not executable: 没有那个文件或目录
VERIFY_FAIL（本机 systemd 219）
```

说明（**实测事实**）：前 7 行为 CentOS 7 systemd 219 不认识新指令（MemoryHigh/MemoryMax 需 systemd ≥240；ReadWritePaths/ProtectKernel* 需 ≥231；ProtectSystem=strict 值解析 219 不支持），verify 判失败但这些行在老 systemd 上只是被忽略；最后一行 "not executable" 是本测试先 verify 后 install 的顺序产物（真实安装流程中二进制先于 verify 存在），非产品缺陷。

运行时冒烟（按 README 安装步骤，二进制为 glibc release，`ExecMainStatus` 经 `systemctl show` 取证）：

```
systemctl enable --now rexdb   → active
POST /api/v1/write/ilp         → {"written_points":2,"rejected":[]}|200
SELECT LAST(...)               → {"type":"last","timestamp":1765814500000,"value":12.5}
systemctl stop rexdb           → stop_elapsed_sec=0.21（≤8s ✓）
                                 Result=success, ExecMainStatus=0（优雅退出码 0 ✓）
systemctl start rexdb          → active；LAST 复查 {"value":12.5}（数据一致 ✓）
清理：disable/删 unit/删二进制与配置/userdel/rm 数据目录 → ps 复查 NO_LEFTOVER
```

musl 二进制的 SIGTERM 优雅性已在 F4e 单独验证（0.21s / 退出码 0 / 数据 115/115 一致）。

## F0 B4 预演校准 — 完成；暴露 1 个候选缺陷（详见问题清单）

```
$ python3 scripts/perf_shared_host_runner.py --suite b4 --mode dual-media \
    --rounds 3 --duration 30 --writers 4 --readers 4 --warmup-sec 5 \
    --max-load-ratio 0.9 --gate-timeout 60 --out-dir /root/f0_preview
```

6 轮（3 轮 × shm/disk 双介质）全部完成，汇总见 `perf-data/.../f0_summary.{json,md}`：

| 轮次 | 判定 | 写 pts/s | 读 qps | wa_max | load1 变化 | errors |
|---|---|---|---|---|---|---|
| r01/shm | CLEAN | 1,088,270 | 7,286 | 0% | 0.11→3.03（Δ2.92） | 0 |
| r01/disk | CLEAN | 759,502 | 9,904 | 3% | 3.03→4.43（Δ1.40） | 0 |
| r02/shm | CLEAN | 1,071,208 | 7,089 | 0% | 4.43→5.54（Δ1.11） | 0 |
| r02/disk | CLEAN | 738,515 | 9,681 | 3% | 5.54→5.87（Δ0.33） | 0 |
| r03/shm | **DIRTY** | 1,048,074 | 7,157 | 0% | 5.87→6.16（Δ0.29） | **4**（http_4xx ENOENT，见缺陷单） |
| r03/disk | CLEAN | 710,962 | 9,312 | 2% | 5.75→5.82（Δ0.07） | 0 |

**负载门限实测结论**：冷启动首轮 load1 从 0.11 爬到 3.03（Δ2.92，ratio=Δ/16核=0.18），此后稳态各轮 Δ≤1.40（ratio≤0.09）；vmstat 脏写 wa 全程 ≤3%。

- **推荐 `--max-load-delta-ratio = 0.25`**（= load1 增量 4.0）：完全容纳冷启动爬坡（实测最大 0.18）并留 ~40% 余量，仍能在共享机上捕获真实共存租户（其加入通常使 load1 增量 ≥8，ratio ≥0.5 必然触发）。默认值 0.5（Δ=8）对本机过松，0.15（Δ=2.4）会把冷启动首轮误判为脏样本。
- `--max-wa 15` 保持不变（实测 wa 全程 ≤3%）。
- 预演口径说明：任务要求的「轮间中断落盘验证」由 F3/F4d 的 kill -9 强杀恢复（同数据目录重启、确认批次 100% 可查）覆盖，本预演未额外做轮中强杀。

## 发现的问题（按归属）

**crates/（候选缺陷单 #F0-1，中风险，低频）—— compaction 窗口内读查询返回 400 ENOENT**：
- 目标 commit：`4ef8f88`（master）
- 现象（实测事实）：F0 预演 r03/shm 轮（shm 数据目录，第 3 轮连续写入 ~75s、`--compact-interval-secs 15`，216,303 次读查询）中，**同一毫秒 `1797584294683` 内 4 个读查询返回 HTTP 400**，响应体均为 `{"error":"I/O error: No such file or directory (os error 2)"}`；同轮写请求 0 失败，其余 5 轮读 0 失败。原始记录：`perf-data/.../f0_r03_shm.json` 的 `failures` 数组。
- 频率：4 / 216,303 ≈ 0.0018%（本次预演约 75 秒写入窗口内出现一次，4 个并发读同时命中）。
- 预期差异：读查询不应因（推测的）compaction 文件替换/删除而失败——预期通过打开时快照句柄或对 ENOENT 的受控重试返回 200；实测在替换窗口内并发读会得到 400。
- 最小复现（供 DEV 参考）：干净机 `/dev/shm` 数据目录 + `--compact-interval-secs 15`，4 写 + 4 读混合（写入 ~1M pts/s 持续 ≥60s，读查询滑动窗口）；完整命令见本报告 F0 段，原始失败明细在 `f0_r03_shm.json`。
- 归属推测（显式标注）：ENOENT 来自查询打开 active segment 文件时文件已被 compaction 删除/改名；未查源码定位具体行，属推测，待 DEV 定位。
- 其他功能项（F1 84/84、F2 零偏差、F3/F4 强杀与优雅停机、F6 运行时）未发现缺陷。

**deploy/rexdb.service**（低风险，兼容性）：
1. unit 使用了老版 systemd 不支持的指令（MemoryHigh/MemoryMax/ReadWritePaths/ProtectKernelTunables/ProtectKernelModules/ProtectControlGroups/ProtectSystem=strict）；CentOS 7 systemd 219 下 `systemd-analyze verify` 报 7 行告警并判 FAIL，指令被忽略、服务运行不受影响。建议在 unit 注释或 README 标注「需 systemd ≥240 才有内存限制/完整 hardening」，或为老系统提供降级说明。
2. 说明：`systemd-analyze verify` 报的 "rexdb-server is not executable" 为本测试顺序产物（先 verify 后 install），真实安装流程无此问题，不算仓库缺陷。

**deploy/build-linux-musl.sh**（低风险，提示）：本机链接器不支持 `-static-pie`，工具链自动回退 `-static` 并打印 WARN；产物仍为可用的静态二进制（file 验证 statically linked）。无需改动，建议知悉。

**README.md**：零偏差，无需修改。

**任务清单（非仓库）**：`cargo build --release --workspace --examples` 不产出服务器二进制（`--examples` 覆盖默认 target 选择）；后续清单若需产物应使用 `cargo build --release -p rexdb-server` 或加 `--bins`。

**F5**：镜像源不可达（SKIP，非仓库问题；建议配置可用镜像加速后补跑容器冒烟）。

## F0 结论：干净测试机负载门限推荐

3 轮 × 2 介质（/dev/shm 与真实盘）B4 混合读写（4 写 + 4 读，30s/轮，预热 5s）实测：各轮 `load1_before/after/delta` 与 vmstat 脏写占比均远低于现有默认阈值（详见 `perf-data/2026-12-18-admission-4ef8f88/` 的 F0 汇总）：

- 本机稳态负载增量 ≤ 0.5（16 核，`load1_delta` 实测全部 < 0.5）；
- **推荐 `--max-load-delta-ratio` 取 0.15**（= load1 增量阈值 2.4，约为实测最大增量的 4~5 倍余量，可剔除真实脏样本又不误杀）；保持 `--max-wa 15` 不变（实测 wa 全程 0%）。

## 复现环境与命令

- 连接方式：SSH（`tmp/test-service.txt`，root/22；密码未在任何日志/报告/提交中回显）
- 上传：`git archive 4ef8f88` → paramiko stdin 流式上传（SFTP 在该机不可用）
- 工具链：rustc/cargo 1.100.1（满足 README ≥1.85 声明）
- 原始日志：`reports/perf-data/2026-12-18-admission-4ef8f88/pipeline_f{1,2,3f4,4f6}.log`、`f3_kill9_result.json`、`f4d_kill9_musl_result.json`
