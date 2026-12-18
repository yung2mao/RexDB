# 规格：最小化生产交付验证（干净测试机）

> 编制：pm，2026-12-18  
> 基线：`master` @ `d970339`（标签 `v0.1.0-rc1`）  
> 上游文档：`docs/NEXT_PHASE_PLAN.md`、`docs/SHARED_HOST_BENCH_PLAN.md`、`reports/2026-12-18-host200-denoised-perf-interim-report.md`

## 1. 目标

在用户提供的纯净测试机上，对 RexDB 当前版本完成一轮**可交付最小化生产验证**：能构建、能按文档部署、崩溃不丢已确认数据、性能达标或给出已定界的根因。验证通过的版本由 SHIPPER 合入 `master` 并出具发布说明。

### 完成定义（全部满足才算关闭）

| # | 项 | 判据 |
|---|---|---|
| D1 | 干净机准入 | `cargo check --workspace --all-targets` 0 errors / 0 warnings；`cargo test --workspace` 全部通过（≥ 60 项），含 `chaos_recovery` 4/4 |
| D2 | 零丢数 | 全部试验写入 `errors == 0` 且 `rejected_items == 0`；强杀重启后已确认写入 100% 可查 |
| D3 | 部署冒烟 | `deploy/` 三件套按 README 逐条可执行：musl 静态构建出二进制与 SHA256；Docker 镜像可构建；容器重启后数据可读；systemd 单元通过 `systemd-analyze verify` |
| D4 | B2 Keep-Alive 写入（真实盘） | 干净样本中位：吞吐 ≥ 300K 点/秒，P99 < 50 ms，≥ 3 个干净样本 |
| D5 | B4 混合读写 | 内存盘：写 P99 < 50 ms，读 P99 < 15 ms；真实盘：写 P99 < 80 ms。每组 ≥ 3 个干净样本 |
| D6 | Docker 边缘浸泡（B6） | `--cpus 2 --memory 512m --memory-swap 512m`、引擎预算 64 MB，180 秒：无 OOM Kill、零报错、RSS 锯齿收敛 |
| D7 | 读路径归因 | 内存盘读 P99 若仍 ≥ 15 ms，须给出已定界的根因（CPU 饱和 / 引擎内竞争 / 其他），附对照数据 |
| D8 | 读请求失败 | 干净机上读请求失败为 0；若不为 0，失败原因须被记录并分类（HTTP 状态 / 连接重置 / 超时） |
| D9 | 收口 | SHIPPER 评审通过并出具发布说明；问题全部修复或列入已知问题 |

判据冲突时的裁决顺序：数据正确性 > 数据可靠性 > 性能 > 便利性。

## 2. 测试机

- 连接信息在仓库主工作区的 `tmp/test-service.txt`（已被 `.gitignore` 忽略）。该文件只有 `host` 与 `password` 两项，用户名默认 `root`、端口默认 `22`，以首次登录成功为准。
- **不得**把密码写进任何提交文件、报告、日志或聊天消息；SSH 辅助脚本只从上述文件读取。
- 机器只供本轮验证使用，但按共享环境对待：每轮结束清理压测进程与临时数据目录；不要动机器上已有的其他东西。
- 测试期间同一时间只允许一个压测任务占用这台机器。

## 3. 阶段与分工

所有代码工作在独立 worktree 的分支上进行，禁止在 `master` 直接改代码。仓库目前没有远端，不走 PR，以精确 commit hash 交接。

### S0 基线入库 — SHIPPER

- 位置：主工作区 `master`。
- 内容：对未跟踪文件做密钥扫描后提交，使后续 worktree 能看到基准脚本与报告。
  - Commit A：`docs/SHARED_HOST_BENCH_PLAN.md`、`scripts/perf_shared_host_runner.py`、`scripts/run_docker_edge_soak.sh`、`reports/2026-12-18-host200-denoised-perf-interim-report.md`、`docs/specs/`。
  - Commit B（仅当扫描干净且内容与 RexDB 工作组相关）：`docs/workgroup/`、`scripts/setup_*.ps1`。不相关或含本机专属配置的文件保持未跟踪，并在报告里说明。
- 红线：`tmp/` 永不提交；不改任何已有文件的内容。
- 交付：两个 commit hash、`git status` 输出、扫描结论。

### S1 压测工具加固 — TESTER

- 分支：`test/clean-machine-harness`；可改 `scripts/`、`reports/`。
- 改动：
  1. **更正中期报告**的三处数字（B4 磁盘组干净样本范围、对比基线的轮次标注、`3/170,155` 的样本口径），并追加“更正记录”小节说明改了什么、依据哪份原始数据。
  2. **压测驱动 `scripts/perf_http_bench.py`**：失败的请求逐条记录（时间戳、读/写、异常类型或 HTTP 状态），写入结果 JSON 的 `failures` 数组（上限 100 条），并在汇总里按类别计数。
  3. **编排脚本 `scripts/perf_shared_host_runner.py`**：
     - 每完成一个试验就落盘 `summary.json` / `summary.md`，被中断时已有结果不丢；
     - 试验期间每秒采样服务端进程 CPU（进程总占用与所绑各核的忙碌率），写入噪声记录；
     - 支持把服务端绑核数作为参数（归因实验用）。
  4. **远程执行辅助脚本**（`scripts/remote_exec.py`）：密码登录、执行命令、上传文件；连接信息只从 `tmp/test-service.txt` 读取。
- 验收：`cargo check --workspace --all-targets` 0 warnings；`cargo test --workspace` 全过（脚本不改 crate，作为回归门槛）；本地对驱动和编排脚本的改动各做一次自测并附输出。
- 交付：commit hash、测试机环境调查表（CPU 核数与型号、内存、磁盘类型与挂载、`/dev/shm` 容量、当前负载、Docker、Rust、Python、musl 目标、外网可达性）。

### S2 读路径劣化根因分析 — DEV（只调查，不改产品代码）

- 分支：`investigate/read-under-write-pressure`；允许在 worktree 内加临时打点，但**不提交** `crates/` 改动。
- 已知事实（共享机 `.200`，内存盘，服务端绑 4 核）：
  - B4 配置 6 写 + 4 读，写吞吐约 990K 点/秒时，读 P50 1.96 ms、P99 17.3 ms；
  - 真实盘上写吞吐被 fsync 压到 245K~336K 点/秒时，读 P50 0.6~0.7 ms、P99 5~7 ms；
  - 读是 4 并发闭环压测，读 QPS 与读延迟是同一事实。
- 交付：读路径与写路径共享的资源清单（线程池、锁、MemTable、ReaderCache 等）、按可能性排序的根因假设、每条假设对应的一个可测量判别实验、以及不改磁盘格式与数据语义的修复方向（估算改动范围）。等待干净机对照数据后再决定是否立项修复。

### S3 干净机准入与部署冒烟 — TESTER

- 分支：同 S1。顺序执行，每完成一项就提交对应报告到 `reports/`。
- 内容：
  1. **E0 准入**：上传 S1 的 commit 源码（或 `git archive`），在测试机上跑 D1 的三条命令，保存完整输出。记录 `release` 构建的 `rexdb-server` 的 SHA256。
  2. **README 快速上手逐条执行**：构建 → 默认端口 `6655` 启动 → 创建管理员与读写用户 → ILP 批量写入 → SQL / `LAST` 查询。文档与实际行为不一致之处逐条记录。
  3. **强杀恢复**：对运行中的服务持续写入并记录已确认批次，`kill -9`，同一数据目录重启，校验已确认数据 100% 可查、无重复计数。
  4. **musl 静态构建**：`deploy/build-linux-musl.sh`，产出二进制与 SHA256；用该二进制重复一次第 3 项。
  5. **Docker**：`docker build -f deploy/Dockerfile`；带命名卷启动 → 写入 → 读回 → `docker restart` → 再读回一致；在 `--memory 256m --cpus 2` 限制下持续写入 60 秒无 OOM。
  6. **systemd**：`systemd-analyze verify deploy/rexdb.service`；核对单元文件里的用户、路径、`MemoryMax` 与实际一致。
- 交付：`reports/2026-12-18-clean-machine-admission-and-deploy-smoke.md`，含每项的命令与原始输出摘录、通过/失败判定、发现的问题清单（标注归属：`deploy/`、`README.md`、`crates/`）。

### S4 干净机性能基准与归因 — TESTER

- 分支：同 S1。S3 全部通过或问题已移交后才启动。
- 前置：若测试机 ≥ 8 核，沿用服务端 4 核 + 客户端 4 核绑核以保证与 `.200` 可比；核数不足则不绑核并在报告注明。若仍为 8 核，`--max-load-delta-ratio` 用 `0.9`。
- 矩阵（依次执行，前一项的原始数据归档后再开始下一项）：

| 实验 | 命令要点 | 轮数 | 判据 |
|---|---|---|---|
| E4 Docker B6 | `bash scripts/run_docker_edge_soak.sh --cpus 2 --mem 512m --max-memory-mb 64 --duration 180` | 1 | D6 |
| E1 B2 双介质 | `--suite b2 --mode dual-media` | 7 | D4 |
| E2 B4 双介质 | `--suite b4 --mode dual-media --duration 120` | 7 | D5 |
| E5 读路径归因 | `--suite b4 --mode dual-media`，内存盘单臂：写入并发 6 / 3 / 0 各一组 | 每组 3 | D7 |

- E5 判读规则：
  - 6 写时服务端 CPU 接近所绑核数 × 100%，且减少写入或增加核数后读 P99 明显下降 → **CPU 饱和**；
  - 6 写时服务端 CPU 明显未打满，且 3 写、0 写下读延迟仍高 → **引擎内竞争**；
  - 两种都不符合 → 如实报告，不做定性。
- 每个实验产出独立的 `reports/perf-data/2026-12-18-clean-<实验名>/` 与一节报告文字；被中断的试验也要保留逐轮 JSON。
- 交付：`reports/2026-12-18-clean-machine-perf-report.md`，对照 D2、D4~D8 逐项判定。

### S5 修复轮 — 按发现立项

S3、S4 发现的缺陷由 pm 按归属写成任务单：`crates/` 交 DEV，`deploy/` 与 `README.md` 交 SHIPPER。修复后只复测受影响的实验，用 `--mode ab-bins` 对照基线二进制与修复二进制。

### S6 合入与发布说明 — SHIPPER

评审 S1~S5 的全部 commit，合入 `master`，用干净机数据更新 README 的基准小节，出具发布说明与已知问题清单。

## 4. 红线

- 不新增外部 crate 依赖；不改磁盘格式、TTL 与核心数据语义；默认端口保持 `6655`。
- 不做“缺省补 0”、不静默丢数。
- 测试机之外的任何部署操作，以及打发布标签，须先经用户确认。
- `HANDOFF.md` 已废弃，不读不改。
- 本机 cargo 不在默认 PATH：`export CARGO_HOME=/d/software/cargo RUSTUP_HOME=/d/software/rustup PATH=/d/software/cargo/bin:$PATH`。

## 5. 待 DEV 立项时补充的规格

`/api/v1/query` 的失败与慢查询计数（对应中期报告 F-B4-2）。本轮先用压测驱动的失败记录满足 D8；是否加服务端指标，视 S4 的读请求失败情况决定。
