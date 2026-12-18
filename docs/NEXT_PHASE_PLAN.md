# RexDB 下一阶段实施计划（收口归档 → 工程化交付 → 故障恢复演练）

> **编制日期**：2026-12-18  
> **前置基线**：已完成架构 3 步加固、异步刷盘线程 `rexdb-flusher`、`TCP_NODELAY`、双层线性化读快照（F1 竞态根治）、默认端口 `6655` 迁移及 5 轮性能基准回归（详见 `reports/2026-12-17-perf-retest-round5-report.md`）。  
> **适用对象**：交由执行 Agent（如 Gemini App）按阶段依次落地，每完成一个阶段均须通过本地编译与全量测试验证。

---

## 执行约束与红线（必读）

1. **保持极简依赖原则**：严禁引入重型异步/查询框架（如 `tokio`、`hyper`、`datafusion`、`arrow` 等），维持现有 4 个核心外部依赖（`thiserror`、`crc32fast`、`lz4_flex`、`serde`）。
2. **保持磁盘格式兼容**：不得破坏现有 `.rxf`、`MANIFEST`、`WAL` 的磁盘编码与向后兼容能力。
3. **验证门槛**：每完成代码修改，必须执行：
   - `cargo check --workspace --all-targets`（要求 **0 errors, 0 warnings**）
   - `cargo test --workspace`（要求 **全量 PASS**）
4. **Git 安全**：严禁 `git push --force`、严禁提交敏感凭据或临时二进制文件；涉及 `git commit` 前须核对 `git status` 与 `git diff --stat`。

---

## 阶段一：收口加固与版本归档（P0，优先执行）

### 1.1 修复慢机器上的限频单测时序敏感问题
- **问题背景**：`crates/rexdb-server/src/lib.rs` 中的 `test_m4_server_tenant_rate_limiting`（约 L310）在低配/慢 Alpine VM 上 3/3 失败。原因是限频器使用固定 1 秒真实墙钟窗口，且 `alice` 首次请求会触发 10,000 轮 PBKDF2-HMAC-SHA256 哈希计算（未命中 `verified_cache`），在慢 VM 上前 2~3 次请求耗时超过 1 秒导致窗口自然滚过，第 3 次请求返回 `200` 而非预期的 `429`。
- **改造要求**：
  1. 在 `crates/rexdb-server/src/server.rs` 中检查租户限频器实现：
     - 支持可注入时钟（或抽取独立的 `RateLimiter` 单元测试直接用虚拟时间戳验证窗口边界、超限拒绝与跨窗口恢复）；
     - 同时保留端到端 HTTP 429 集成测试 `test_m4_server_tenant_rate_limiting`，消除 PBKDF2 冷启动对 1 秒窗口的干扰（例如：支持配置窗口时长，或在测试中确保 `alice` 鉴权预热/同一窗口内并发或快速触发，且明确验证 `bob` 配额独立不受影响）。
  2. 额外连续运行 `cargo test -p rexdb-server test_m4_server_tenant_rate_limiting` 至少 10 次验证零抖动。
- **验收标准**：`cargo check --workspace --all-targets` 0 warnings，`cargo test --workspace` 全量 PASS。

### 1.2 整理工作区并按逻辑分组提交 Git
- **现状**：当前工作区包含前一阶段的架构加固、异步刷盘优化、测试套件与压测脚本（均未提交）。
- **操作步骤**：
  1. 检查 `.gitignore`：确认 `/tmp/`、`**/__pycache__/` 已忽略；评估 `reports/perf-data/`（原始 JSON/CSV 大体积采样文件）是否加入 `.gitignore`（建议仅保留 Markdown 报告入库，原始采样目录可忽略或按需保留）。
  2. 将 `HANDOFF.md` 顶部状态保持为 `CURRENT_OWNER: HUMAN`、`STATUS: PAUSED`（或标记 `DONE` 并归档说明本轮自动化交接已结束）。
  3. 按功能模块拆分为 3~4 个清晰、原子的 Git Commit（不执行 `git push`，留待人工确认）：
     - Commit 1（架构加固）：`crates/rexdb-file/src/reader.rs`、`crates/rexdb-storage/src/{manifest,wal,memtable,reader_cache,engine,lib}.rs`、`crates/rexdb-schema/src/auth.rs`（3 步加固 + 异步刷盘 + 双层线性化读快照 + TTL Tier-2 零解码预检）。
     - Commit 2（服务端与默认端口）：`crates/rexdb-server/src/{http,server,main,lib}.rs`、`rexdb.conf.example`（固定线程池 + Keep-Alive + `TCP_NODELAY` + Header/超时加固 + 默认端口 `6655` + 限频单测修复）。
     - Commit 3（测试与压测体系）：`crates/rexdb-server/tests/`、`crates/rexdb-storage/examples/edge_memory_soak.rs`、`crates/rexdb-file/examples/energy_bench.rs`、`scripts/perf_http_bench.py`、`docs/`、`reports/*.md`、`.gitignore`。
  4. 在最后一个 commit 上建议打本地轻量标签或附注标签（如 `v0.1.0-rc1`），并在完成报告中列出 `git log --oneline -n 5`。
- **验收标准**：`git status` 干净（无多余未跟踪临时文件），每个 commit 职责清晰。

> **人工安全提醒（非代码任务）**：此前测试侧曾有一次在终端输出过 Alpine 测试机连接凭据，请人工轮换该主机密码。

---

## 阶段二：可交付工程化建设（P1）

### 2.1 编写根目录 `README.md`（快速上手与运维手册）
- **目标**：仓库目前缺少根目录 `README.md`，需编写面向独立开发者与边缘部署运维人员的精炼文档，覆盖：
  1. **项目定位与核心特性**（极简依赖、低内存预算三档水位、列式 `.rxf` + LZ4 高压缩比、内置 Rollup 与三级 TTL）。
  2. **5 分钟快速启动**：源码构建（`cargo build --release`）、默认端口 `6655` 启动、创建管理员/读写用户 CLI、ILP 批量写入与 SQL/`LAST` 查询的 `curl` 完整示例。
  3. **核心配置与内存预算建议**：结合 `rexdb.conf.example`，给出 16 MB / 64 MB / 128 MB+ 不同边缘硬件档位的 `--max-memory-mb` 推荐参数与 WAL/Compaction/TTL 关键配置说明。
  4. **基准测试参考**：引用 `docs/PERF_TEST_PLAN.md` 与 `reports/2026-12-17-perf-retest-round5-report.md` 的实测核心指标，注明测试环境与后续独立机器复测入口。

### 2.2 补齐部署打包产物（零侵入新增 `deploy/` 目录）
- 新增以下标准交付模板（不修改核心存储逻辑）：
  1. `deploy/Dockerfile`：多阶段构建（Rust builder → `scratch` 或 `alpine` 运行时），基于 `musl` 产出极小静态单二进制镜像，暴露端口 `6655`，支持挂载 `/var/lib/rexdb` 数据卷与配置文件。
  2. `deploy/rexdb.service`：`systemd` 服务单元模板（非 root 运行用户、合理 `LimitNOFILE`、`MemoryMax` 联动、`Restart=on-failure`、`SIGTERM` 优雅停机）。
  3. `deploy/build-linux-musl.sh`：一键交叉编译/静态构建脚本（支持 `x86_64-unknown-linux-musl` 与 `aarch64-unknown-linux-musl` 目标，输出 `rexdb-server` 二进制与 SHA256 校验文件）。
- **验收标准**：脚本语法通过检查，配置参数与 `crates/rexdb-server/src/main.rs` 现有 CLI flags 完全一致（无虚构参数）。

---

## 阶段三：故障恢复与极端边界自动化验证（P1）

在 `crates/rexdb-server/tests/` 下新增独立集成测试文件 `crates/rexdb-server/tests/chaos_recovery.rs`，覆盖生产最关心的 4 类异常场景：

1. **进程强杀崩溃恢复（Crash Recovery）**：
   - 启动真实 `rexdb-server` 子进程（绑定随机端口 `127.0.0.1:0` 或动态空闲端口），持续通过 HTTP ILP 写入多批数据并记录所有返回 `200` 且 `rejected == []` 的批次；
   - 在写入/后台刷盘活跃期间直接 `kill`（Windows `TerminateProcess` / Unix `SIGKILL`）强杀进程；
   - 使用同一数据目录重新启动引擎/服务端，逐设备校验**所有已确认写入的数据 100% 可查询、零丢数、无重复计数错误**。
2. **截断/损坏 WAL 尾部容错恢复**：
   - 构造正常 WAL 后向尾部写入半条截断帧或篡改 CRC 字节，验证 `RexEngine::open` 能安全回放此前所有完整记录，不 panic、不阻塞启动。
3. **损坏 `.rxf` 文件与 `repair` CLI 演练**：
   - 构造被篡改数据块的 `.rxf` 文件，验证校验报错明确（返回结构化错误而非 panic），并验证现有修复逻辑/CLI 可检测并安全处理异常文件。
4. **只读目录 / 不可写路径降级**：
   - 验证遇到 I/O 权限错误时能返回清晰的错误码与日志，不产生静默吞错。

- **验收标准**：
  - `cargo test --workspace` 全量 PASS（含新增 `chaos_recovery` 全部用例，Windows 本机可稳定通过，无平台硬编码路径）。

---

## 阶段四：后续独立测试机复测准备（P2，待硬件就绪后执行）

> 本阶段当前只需保持脚本可用，**待获取到独立非共享测试机后再执行**：
- 使用现有 `scripts/perf_http_bench.py` 在干净独立主机上复跑 B2（Keep-Alive 写入）与 B4（混合读写），产出无宿主机高负载噪声（对比此前共享机 loadavg 7.48）的最终对外基准数据，重点确认：
  - B4 写入 P99 是否稳定 `< 80 ms`；
  - B4 混合读 QPS 与 `ReaderCache` 命中率基线。

---

## 交付清单（Gemini App 执行完毕后需汇报）

1. 各阶段改动文件清单与核心设计说明。
2. `cargo check --workspace --all-targets`（0 warnings）与 `cargo test --workspace` 完整通过摘要（含限频单测 10x 重放与新增 `chaos_recovery` 结果）。
3. `git log --oneline -n 5` 与 `git status` 截图/输出确认。
4. 任何发现的新风险或需人工确认的决策点。
