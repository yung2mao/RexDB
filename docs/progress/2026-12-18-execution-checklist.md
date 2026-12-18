# 执行清单：最小化生产交付验证（交接用）

> 编制：pm，2026-12-18 15:45。给重新组建的团队按顺序执行。  
> 规格原文：`docs/specs/2026-12-18-minimal-production-validation.md`（总目标与完成定义 D1~D9）、`docs/specs/2026-12-18-prod-hardening-round1.md`（生产加固 H1~H10）。  
> 角色分工见 `docs/workgroup/`：DEV 改 `crates/` 与 `Cargo.toml`；TESTER 改 `scripts/` 与 `reports/`；SHIPPER 改 `deploy/`、`README.md` 并负责合入 `master`；PM 改 `docs/`。

## 0. 开工前必须知道的

| 事项 | 内容 |
|---|---|
| 仓库 | `D:/work_projects/all/RexDB`，没有远端，不走 PR，以 commit hash 交接；禁止在 `master` 直接改代码，每个任务开独立 worktree 与分支 |
| `master` | `ad66e4e`。主工作区有三处未提交的 pm 文件，见任务 A |
| 本机 cargo | `export CARGO_HOME=/d/software/cargo RUSTUP_HOME=/d/software/rustup PATH=/d/software/cargo/bin:$PATH` |
| 干净测试机 | 连接信息在主工作区 `tmp/test-service.txt`（已被忽略；只有 `host` 与 `password`，用户 `root`，端口 `22`）。密码不得写进任何提交、报告或聊天。远程操作用 `scripts/remote_exec.py` |
| 测试机环境 | 16 核 EPYC 7543、31 GiB、xfs 虚拟盘、`/dev/shm` 16G、CentOS 7、SELinux Enforcing、Docker 26.1.4（Docker Hub 直连不通，只能走已配置的国内镜像源）、cargo 1.100.1（musl 目标未装）。详见 `reports/2026-12-18-clean-test-machine-env-survey.md` |
| 上传源码 | 一律 `git archive` 取提交，不要直接拷工作区（本机 `core.autocrlf=true`） |
| 红线 | 不新增外部 crate；不改磁盘格式、TTL 与核心数据语义；默认端口 `6655`；不“缺省补 0”、不静默丢数；`HANDOFF.md` 已废弃，不读不改；打标签和测试机之外的部署须先问用户 |
| 每个任务的验收底线 | `cargo check --workspace --all-targets` 0 errors 0 warnings；`cargo test --workspace` 全部通过 |

## 1. 当前状态一览

### 已完成并在 `master` 上

| 内容 | commit |
|---|---|
| 共享机基准计划、编排脚本、边缘浸泡脚本、中期报告、验证规格 | `fdc4692` |
| 工作组创建指南与 SOUL 文件 | `0d5f0be` |
| README 与 `deploy/` 一致性修正、`.gitattributes`、Dockerfile 基础镜像升到 `rust:1.100-alpine` | `914035d` |
| `rexdb.conf.example` 注释 | `8eb8e98` |
| 两份规格 | `65fe8c1`、`ad66e4e` |

### 已完成但不在 `master` 上

| 内容 | 分支与头 | 状态 |
|---|---|---|
| 压测工具加固（阶段性收尾完成） | `test/clean-machine-harness` @ `42ad0f4`（已合入 `master ad66e4e`） | TESTER 阶段性收尾验收通过（0 warnings，60/60 通过，`py_compile` 5 脚本与 selfcheck 8 组全过，产品代码零改动）；报告 `reports/2026-12-18-stage-summary-harness-hardening.md`。已确认服务端从未崩溃，遗留问题局限于 Python 编排进程侧；**未合入、E5 工具与 kill9 校验待后续收尾** |
| 生产加固第一轮 H1~H10 | `fix/prod-hardening-round1` @ `b2b48b8`，共 10 个 commit | Windows 上 81 项测试通过；SHIPPER 评审通过（无阻塞项）；**未在 Linux 上验证、未合入** |
| 生产加固第一轮文档同步与评审修正 | `review/prod-hardening-round1-docs` @ `876ff70`（基于 `b2b48b8`） | SHIPPER 交付并经 PM 验收通过（README 8 项同步 + TTL 行对齐 H3 + `rexdb.conf.example` + `rexdb.service` 注释 + 规格 H6 行 + 读路径分析入库；0 warnings，81/81 通过）；**待 Linux 复验后随加固分支合入** |
| 读路径根因分析 | 已归档到主工作区 `docs/analysis/2026-12-18-read-path-under-write-pressure.md`（未提交），也已原样入库到 `review/prod-hardening-round1-docs` @ `876ff70` | 只调查，无代码 |

### 没做完的

- SHIPPER（已完成任务 D）：生产加固的代码评审与 README 同步已于 15:56 完成（`review/prod-hardening-round1-docs` @ `876ff70`）；剩余工作为各分支合入 `master` 与最终收口（任务 C、E、I）。
- TESTER（阶段性收尾已完成，`test/clean-machine-harness` @ `42ad0f4`，报告 `reports/2026-12-18-stage-summary-harness-hardening.md`）：已确认服务端从未崩溃（独立子进程 8 线程 2000/2000 全 200），问题局限于持有 `multiprocessing` 的 Python 编排进程内连发被拒（详述见报告 §5）；受此阻断，`kill9` 恢复校验判 FAIL 未放宽；E5 三组工具按停工指令未补齐（A 组缺 `--mode shm-only`，B/C 组编排及 `--server-extra-args`/`--post-write-read-sec`/`--files-target` 缺失）；Linux 未验证项见报告 §8。
- 主工作区未提交：`docs/specs/2026-12-18-prod-hardening-round1.md` 的一行更正（H6）、`docs/analysis/`、`docs/progress/`。
- 可忽略的残留：分支 `taixian/fix-prod-hardening-round1`（与 `65fe8c1` 相同）、`investigate/read-under-write-pressure`（无提交，其 worktree `tmp/wt-investigate-read/tmp/` 里有 DEV 的临时打点补丁和实验脚本，TESTER 可参考 `probe_bench.py`、`probe_files.py`）、`scripts/setup_ocu_gemini.ps1`（未跟踪，与本机环境绑定）。

## 2. 执行顺序

```
A 收尾提交 ──┐
B 工具收尾 ──┼─> C 合入工具分支 ─> D 加固评审与文档 ─> E Linux 复验并合入加固 ─> F 准入与部署冒烟 ─> G 性能基准与归因 ─> H 读路径修复（视数据） ─> I 收口
             ┘
```

A 与 B 可以并行。D 依赖 A（评审时要带上规格更正）。F、G 只跑一次，跑在合入了加固的 `master` 上。

### 任务 A：收尾提交（集成者，主工作区 `master`）

1. `git add docs/specs/2026-12-18-prod-hardening-round1.md docs/analysis docs/progress`，提交信息：`docs: archive read-path analysis, stage summary and execution checklist`。
2. 验收：`git status` 只剩 `scripts/setup_ocu_gemini.ps1` 未跟踪。

### 任务 B：压测工具收尾（TESTER，分支 `test/clean-machine-harness`）

先确认原 TESTER 的执行进程是否还在这个 worktree 里工作；在的话等它交阶段小结，不要两个人同时改同一个分支。

1. 查清“查询负载下服务端崩溃”：给出复现步骤、服务端日志或 panic 原文、所用服务端二进制的提交、是否稳定复现。如果是产品缺陷，写成问题单交 DEV（任务 H 的输入）；如果是压测脚本的 bug，修掉并在报告里说明。
2. 补齐第三批没做完的工具，都在 `scripts/` 下：
   - 强杀恢复脚本：持续写入并记录每个返回成功的批次 → `kill -9` → 同一数据目录重启 → 逐设备校验已确认数据 100% 可查且计数不重复，输出可归档的 JSON。
   - 归因 B 组：复用数据目录、写入并发 0 只读。
   - 归因 C 组：`--compact-interval-secs 0` 关闭周期 Compaction 堆文件，按档位停，调一次 `POST /api/v1/admin/compact`。
3. 核对已做的三项确实生效：客户端进程模式（线程模式保留为可选）、读延迟按 `LAST` 与聚合分开统计、查询窗口跟随写入前沿。
4. 把 `master` 合进分支。`reports/perf-data/` 下的 `summary.json`、`summary.md`、逐轮 JSON、runner 日志用 `git add -f` 入库，包括既有的 `2026-12-18-host200/` 与 `2026-12-17-hostA*`。
5. 自测：`python -m py_compile` 各脚本；本机 release 构建后短跑一次 mixed 模式，确认结果 JSON 里有按类型的读延迟、`failures`、`active_files`、按线程 CPU。
6. 验收：`cargo check` 0 warnings；`cargo test --workspace` 60 项通过。交付分支头 hash 与 `reports/` 下的阶段小结。

### 任务 C：合入工具分支（集成者）

把 `test/clean-machine-harness` 快进或合并到 `master`。验收：`master` 上 `cargo test --workspace` 60 项通过；`git log --oneline -n 3` 可见。

### 任务 D：生产加固评审与文档同步（已完成：`review/prod-hardening-round1-docs` @ `876ff70`）

> 15:56 更新：SHIPPER 已完成本任务并经 PM 验收通过（无阻塞项，0 warnings，81/81 通过，含两处确认保留的补充修正：`deploy/rexdb.service` 注释同步、`README.md` TTL 行与 H3 对齐）。新团队可直接进入任务 E（以 `876ff70` 为上传基线），合入顺序为 `fix/prod-hardening-round1` -> `review/prod-hardening-round1-docs`（留意 `docs/specs/2026-12-18-prod-hardening-round1.md` 两侧小冲突）。

原评审与文档同步要求（留档备查）：

- H1 信号处理：处理函数里只有原子操作；宽限 8 秒小于 `deploy/rexdb.service` 的 `TimeoutStopSec`；二次信号路径。
- H5：未闭合反引号取整个余部，任何截断都不能导致放行。
- H10：所有出口都计数；4xx 不算失败；写路径被拒的单行不算请求失败。
- 没有新增外部 crate，`Cargo.lock` 未变，磁盘格式、TTL 语义、端口未动。

同步文档（`README.md`、`rexdb.conf.example`），按 DEV 列的 8 条：

1. 未知参数、`--k=v`、缺值、非法数值、`--bind` 不可解析 → stderr `rexdb-server: <原因>`、退出码 2、不碰数据目录；`--help`、`--version` 可用。
2. `max_rps_per_tenant = 0` 启动失败，退出码 2；配置模板注释改成“设为 0 会拒绝启动”。
3. `POST /api/v1/admin/ttl`：空请求 → 400 `missing_ttl_params`；非法值 → 400 `invalid_ttl_param`，整体拒绝；请求体优先于查询串。
4. `create-user` 遇到已存在的用户、`grant-role` 遇到不存在的用户 → stderr 报错、退出码 1。
5. 曲线查询响应每桶新增 `sum`、`first`、`last`、`first_ts`、`last_ts`。
6. `SIGTERM`/`SIGINT` 优雅停机：退出码 0，宽限 8 秒，二次信号立即退出。
7. `/api/v1/metrics` 新增 `compaction_total`、`compaction_failed_total`、`compaction_last_duration_ms`、`compaction_last_status`、`compaction_last_error`，以及 `requests_total`、`requests_failed_total`（各含 `total` 与 7 类拆分）。
8. 工具链要求 rustc 1.85 以上。

README 的“基准测试参考”小节数字**不动**，留到任务 I。验收：`cargo check` 0 warnings；`cargo test --workspace` 81 项；`bash -n deploy/build-linux-musl.sh`。

### 任务 E：Linux 复验并合入加固（TESTER 执行，集成者合入）

1. `git archive` 取任务 D 的分支头，上传测试机。
2. `cargo test --workspace`：应为 84 项通过（比 Windows 多 3 个只在 unix 编译的 SIGTERM 测试）。
3. `cargo test --release -p rexdb-server --test graceful_shutdown`：3 项通过。
4. 手动验一次：启动服务 → 持续写入 → `kill -TERM` → 8 秒内退出、退出码 0 → 重启后已确认写入全部可查；再验二次信号立即退出。
5. 都通过后把分支合入 `master`。验收：`master` 上 Linux 测试 84 项通过。

### 任务 F：干净机准入与部署冒烟（TESTER）

被测版本是任务 E 之后的 `master`。顺序执行，每完成一项就把报告提交到 `reports/`。

0. 准入前置与工具首验：`rustup target add x86_64-unknown-linux-musl`；拉一次 Docker 基础镜像验证镜像源（拉不到就记录并跳过第 5 项）；30 秒 × 3 轮 B4 预演，轮间做一次真实中断，确认绑核、CPU 采样、中断落盘、远程上传下载都工作。
1. 准入：`cargo check --workspace --all-targets`（0 warnings）、`cargo test --workspace`（84 项）、`cargo build --release --workspace --examples`；记录 `rexdb-server` 的 SHA256。
2. README 快速上手逐条执行：构建 → `6655` 启动 → 创建管理员与读写用户 → ILP 写入 → `LAST` 与聚合查询。文档与实际不一致之处逐条记录。
3. 强杀恢复：用任务 B 的脚本，对 release 构建跑一次。
4. musl 静态构建：`deploy/build-linux-musl.sh`，产出二进制与 SHA256；用该二进制重复第 3 项和一次 `SIGTERM`。
5. Docker：`docker build -f deploy/Dockerfile -t rexdb:latest .`；带命名卷启动 → 写入 → 读回 → `docker restart` → 读回一致；`--memory 256m --cpus 2` 下持续写入 60 秒无 OOM。SELinux Enforcing，绑定挂载要带 `:z`。
6. systemd：`systemd-analyze verify deploy/rexdb.service`；按 README 的安装步骤装起来，`systemctl stop` 走优雅停机，重启后数据在。

交付：`reports/2026-12-18-clean-machine-admission-and-deploy-smoke.md`，逐项给命令、原始输出摘录、判定，问题按归属 `crates/`、`deploy/`、`README.md` 列出。

### 任务 G：性能基准与归因（TESTER）

绑核：服务端 4 核、客户端 4 核。`--max-load-delta-ratio` 在 B4 预演时按自身稳态负载定。客户端用进程模式。原始数据放 `reports/perf-data/2026-12-18-clean-<实验名>/` 并 `git add -f`。

| 顺序 | 实验 | 命令要点 | 判据 |
|---|---|---|---|
| 1 | E4 Docker 边缘浸泡 | `bash scripts/run_docker_edge_soak.sh --cpus 2 --mem 512m --max-memory-mb 64 --duration 180` | 无 OOM、零报错、RSS 收敛 |
| 2 | E1 B2 双介质 | `python3 scripts/perf_shared_host_runner.py --suite b2 --mode dual-media --rounds 7 ...` | 干净样本中位：吞吐 ≥ 300K 点/秒，P99 < 50 ms（真实盘），≥ 3 个干净样本 |
| 3 | E2 B4 双介质 | `--suite b4 --mode dual-media --rounds 7 --duration 120` | 内存盘写 P99 < 50 ms；真实盘写 P99 < 80 ms；读 P99 < 15 ms，按 `LAST` 与聚合分别报告 |
| 4 | E5-A 客户端对照 | 内存盘，6 写 + 4 读 120 秒，线程模式与进程模式各 3 轮 | 量化客户端自身的放大 |
| 5 | E5-B 写入并发 | 进程模式，写入 6 / 3 各 3 轮；0 写入为先写 120 秒再同目录只读 30 秒，3 轮 | 服务端 CPU 是否饱和 |
| 6 | E5-C 文件数隔离 | 关闭周期 Compaction 堆到约 10 / 30 / 60 个活跃文件，各只读 15 秒，手工 compact 后再读 15 秒，各 3 轮 | 聚合查询延迟随文件数的变化 |

每轮都要有：按类型的读延迟、`failures`、服务端按线程 CPU、客户端 CPU、每秒 `active_files`。零丢数是硬门槛：所有试验写入 `errors == 0` 且 `rejected_items == 0`。

交付：`reports/2026-12-18-clean-machine-perf-report.md`，对照规格 D2、D4~D8 逐项判定，并按规格 E5 的判读规则给出归因结论。

### 任务 H：读路径修复（DEV，视任务 G 的数据立项）

候选修复在 `docs/analysis/2026-12-18-read-path-under-write-pressure.md` 第 3 节。按归因结论选择：聚合查询随文件数变慢成立 → 优先 F1（脏桶合并扫描，约 40 行）和 F6（Compaction 按大小分层，约 80~120 行）；Compaction 占 CPU 明显 → 加 F7（限速）。冻结停顿显著才考虑 F9。每项要有测试，用 `--mode ab-bins` 对照修复前后的二进制，只复测受影响的实验。

### 任务 I：收口（SHIPPER）

1. 评审并合入 F、G、H 的全部提交。
2. README 的“基准测试参考”小节换成干净机数据。
3. 发布说明与已知问题清单，至少包含：Compaction 失败日志分支未被真实触发；请求计数没有真实断连的集成测试；`user` CLI 未暴露禁用/启用用户；没有 `--no-auth`；聚合查询随活跃文件数变慢（若任务 H 未做）。
4. 打标签前先问用户。

## 3. 需要用户决定的事

- 是否按第 2 节的顺序开始，以及由谁担任 SHIPPER 的评审与合入。
- 聚合查询的读延迟目标值；`<15 ms` 是否同时适用于 `LAST` 与聚合查询。
- 轮换测试机密码（原 TESTER 核对凭据时密码出现在过它的一条本机命令输出里，未进入任何提交或报告）。
- `scripts/setup_ocu_gemini.ps1` 是否删除或移出仓库。
- 打发布标签。
