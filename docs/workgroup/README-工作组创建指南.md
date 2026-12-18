# RexDB Orca Bot 工作组配置与协作指南

> 本目录是 RexDB 在 **Orca** 中的多 Agent 协作工作组配置源文件。  
> 角色成员：**PM**（产品与调度）、**DEV**（Rust 实现）、**TESTER**（测试与基准）、**SHIPPER**（评审与交付）。

## 1. 协作模式（PM 单点调度 + Git Worktree 隔离）

- **唯一调度者**：PM 统一拆解需求、指定工作树/分支并分派任务；所有成员只执行 PM 分配的任务，彻底消除多 Agent 撞车。
- **废弃旧协议**：仓库根目录历史遗留的 `HANDOFF.md` 双 Agent 状态板已归档废弃，**任何 Bot 不再读写它**。
- **Git Worktree 隔离流水线**：
  1. **PM** 在 `docs/specs/` 产出可验收规格与任务单，并指定本次开发的独立分支/worktree（如 `feat/...` 或 `fix/...`）。
  2. **DEV** 在独立 worktree 内实现代码与测试，保证 `cargo check --workspace --all-targets` **0 warnings** 且 `cargo test --workspace` 全绿后小步提交。
  3. **TESTER** 针对 DEV 提交的精确 commit / worktree 执行全量测试或去噪性能基准，将带命令与原始数据的报告写入 `reports/`，向 PM 汇报结论或最小复现。
  4. **SHIPPER** 对照规格与基线执行代码评审、验证 `deploy/` 打包产物并把关合入 `master`（生产部署/SSH/删数据前必须经用户确认）。

## 2. 角色清单与文件写入边界

| Bot 名称 | 推荐 Agent | 一句话用途（Purpose） | 允许写入目录 | SOUL 源文件 |
|---|---|---|---|---|
| `pm` | `claude` | 需求澄清、编写可验收规格、按 worktree 统一调度工作组 | `docs/specs/`、`docs/` | `SOUL-pm.md` |
| `dev` | `claude` | 在独立 worktree 实现 Rust 代码与单测，保证 0 warnings 全绿 | `crates/`、`Cargo.toml` | `SOUL-dev.md` |
| `tester` | `claude` | 执行全量测试、混沌恢复与去噪基准，在 `reports/` 出具带证据报告 | `reports/`、`scripts/` | `SOUL-tester.md` |
| `shipper` | `antigravity`（或 `claude`） | 合并前代码评审、musl/Docker/systemd 交付把关与发布清单 | `deploy/`、`README.md`、发布说明 | `SOUL-shipper.md` |

> **三条人工红线（任何 Bot 均不得越过）**：
> 1. 新增外部 Rust 依赖（当前严格锁定 `thiserror`、`crc32fast`、`lz4_flex`、`serde` 四个基础 crate）；
> 2. 变更核心语义或磁盘兼容格式（`.rxf`、`MANIFEST`、`WAL`、严格禁补 0、反引号转义、默认端口 `6655`）；
> 3. 任何生产环境变更操作（SSH 线上主机、删库/清数据、改线上服务配置、`git push --force`）。

## 3. 在 Orca 中完成配置

### 方式 A：在 Orca 界面一键创建（约 3 分钟）

1. 打开 Orca，选中侧边栏项目 **RexDB**（`D:\work_projects\all\RexDB`）。
2. 点击左侧 **Bots -> + 新建 bot**，按上表依次创建 `pm`、`dev`、`tester`、`shipper` 四个 Bot。
3. 每个 Bot 创建后，将本目录对应 `SOUL-*.md` 的全部内容写入该 Bot 的 `SOUL.md`（或直接在对话中让它读取 `docs/workgroup/SOUL-<名称>.md` 并同步到自身 `SOUL.md`）。
4. 新建一个**工作组群聊**，拉入这 4 个 Bot；日常直接在群里向 `@pm` 提需求即可触发整条流水线。

### 方式 B：通过 Orca CLI 派活与工具扩展（可选）

```bash
# 群外单发任务给指定 Bot
orca orchestration send --to bot:pm --subject '新需求' --body '...'

# 在当前或指定 worktree 派发受监督 worker
orca orchestration worker-start --environment local --spec "<任务>" --worktree current --agent claude

# 给指定 Bot 挂载专属 MCP 工具
orca bot tools add "<mcp 命令或 URL>" --bot <名称>
```

## 4. 环境与基线速查（供所有 Bot 共享）

- **当前测试基线**：`cargo check --workspace --all-targets` 0 errors / 0 warnings；`cargo test --workspace` **60/60 PASS**（含 `systematic_suite` 13 项、`chaos_recovery` 4 项、确定性限频单测）。
- **Windows 本机工具链**：若默认 PATH 找不到 `cargo`，显式注入：
  - PowerShell：`$env:CARGO_HOME="D:\software\cargo"; $env:RUSTUP_HOME="D:\software\rustup"; $env:PATH="D:\software\cargo\bin;$env:PATH"`
  - Git Bash：`export CARGO_HOME=/d/software/cargo RUSTUP_HOME=/d/software/rustup PATH=/d/software/cargo/bin:$PATH`
- **共享服务器去噪压测**：优先使用 `docs/SHARED_HOST_BENCH_PLAN.md`、`scripts/perf_shared_host_runner.py` 与 `scripts/run_docker_edge_soak.sh`。
- **角色规则维护**：修改本目录 `SOUL-*.md` 后，通知对应 Bot 重读源文件更新 `~/.orca/bots/<名称>/SOUL.md`。
