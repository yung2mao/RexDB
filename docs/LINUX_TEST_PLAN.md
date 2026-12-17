# RexDB Linux 主机测试方案（M1 + M2 基线验证）

本方案面向测试 Agent，用于在真实 Linux 主机上对 RexDB 当前工作区（M1 列式文件格式与能源 Rollup + M2 存储引擎、Schema Catalog、Group Commit WAL、内存背压与安全防护）执行自动化验证，并输出标准化测试报告。

## 1. 测试目标与验收标准

| 维度 | 验收标准 |
| :--- | :--- |
| 编译与静态检查 | `cargo check --workspace --all-targets` **0 errors, 0 warnings** |
| 全量单测与集成测试 | `cargo test --workspace` **20/20 全部通过**，无 panic、无超时 |
| 并发稳定性 | 8 线程并发写 + Group Commit 测试连续跑 **3 轮 100% 通过** |
| 能源基准性能（Release） | 50 设备 × 17,280 行 × 6 列（518.4 万点）完整跑通，总压缩比 **> 10x**，`15m` 全量查询 **< 5 ms**，记录 Linux 真实峰值 RSS |
| 报告交付 | 生成完整报告至 `reports/YYYY-MM-DD-linux-m2-test-report.md` |

## 2. Phase 0：环境采集与前置检查

执行以下命令采集 Linux 主机软硬件基线（请将关键输出写入测试报告）：

```bash
uname -a
cat /etc/os-release | head -n 6
lscpu | grep -E "Model name|CPU\(s\)|Architecture"
free -h
df -Th . /tmp
ulimit -n
```

> **注意**：请确认工作目录与 `/tmp`（或指定 `TMPDIR`）位于 Linux **本地磁盘文件系统**（如 `ext4`、`xfs`、`btrfs`），不要在 NFS/CIFS/SMB 共享盘上执行测试。若 `/tmp` 是 `tmpfs`（内存盘），请在 Phase 2 和 Phase 3 中显式指定本地磁盘目录作为 `TMPDIR`（例如 `mkdir -p ~/rexdb_tmp && export TMPDIR=~/rexdb_tmp`），以测试真实磁盘 `fsync` 行为。

检查 Rust 工具链与 C 链接器：

```bash
rustc --version
cargo --version
cc --version
```

- 要求 `rustc >= 1.80`（当前 Windows 开发环境为 `rustc 1.100.1`），且系统具备 `cc`/`gcc` 链接器。
- 如目标主机尚未安装 Rust，可执行：
  ```bash
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
  source "$HOME/.cargo/env"
  ```

检查代码仓库版本：

```bash
git status -sb
git log -n 3 --oneline
```

## 3. Phase 1：全工作区编译与零告警检查

在 RexDB 项目根目录下执行：

```bash
cargo check --workspace --all-targets
cargo build --release --workspace --examples
```

**判定条件**：
- 两条命令均返回退出码 `0`。
- 不允许出现任何 `warning:`（包括未使用的 import、变量、dead_code 或 Unix 平台条件编译导致的 unused 警告）。若出现 Linux 特有警告，需完整记录编译器原文。

## 4. Phase 2：全量单元测试与并发稳定性复测

### 4.1 全量测试（预期 20 项）

```bash
cargo test --workspace -- --nocapture
```

预期各 crate 测试分布如下（共 **20** 个测试）：
- `rexdb-common`：1 个（内存池分配与水位）
- `rexdb-encoding`：8 个（TS2DIFF / Gorilla / RLE / BitPack / Dictionary / LZ4 / Rollup 列式编解码）
- `rexdb-file`：2 个（`.rxf` 端到端压缩比与读取、能源多粒度 Rollup 与 Dirty Bucket 合并）
- `rexdb-schema`：2 个（Tree Model 模板/设备持久化恢复、`test_table_model_tags_and_recovery`）
- `rexdb-storage`：7 个：
  1. `test_m2_write_unseq_flush_and_rollups`
  2. `test_m2_crash_recovery_torn_wal_and_orphan_cleanup`
  3. `test_m2_memory_bounded_auto_flush`
  4. `test_m2_concurrent_multithreaded_writes_group_commit`
  5. `test_m2_three_tier_memory_backpressure`
  6. `test_m2_disk_space_os_probe_and_degradation`
  7. `test_m2_table_model_and_clock_skew_guard`

### 4.2 并发与崩溃恢复稳定性复测（3 轮）

在真实本地磁盘 `TMPDIR` 下连续跑 3 轮，验证无偶发竞态或文件句柄问题：

```bash
for i in 1 2 3; do
  echo "=== Round $i ==="
  cargo test -p rexdb-storage test_m2_concurrent_multithreaded_writes_group_commit -- --nocapture || exit 1
  cargo test -p rexdb-storage test_m2_crash_recovery_torn_wal_and_orphan_cleanup -- --nocapture || exit 1
done
```

## 5. Phase 3：能源场景 Release 基准测试与 Linux RSS 观测

使用 `/usr/bin/time -v` 采集真实内存峰值（Maximum RSS）与 CPU 耗时（如系统未安装 GNU `time`，可直接运行 `cargo run` 并跳过 `/usr/bin/time -v`）：

```bash
/usr/bin/time -v cargo run --release -p rexdb-file --example energy_bench
```

请采集以下指标，并与当前 Windows（MSVC, `rustc 1.100.1`）基线对照：

| 指标 | Windows 基线参考 | Linux 实测值（待填） |
| :--- | :--- | :--- |
| 写入吞吐（518.4 万点） | 22.83 M pts/sec | |
| DataRegion 体积 / 纯数据压缩比 | 2.31 MB / 19.29x | |
| RollupRegion（1m+15m）体积 | 1.48 MB（~7.4 KB/测点/天） | |
| `.rxf` 总文件体积 / 总压缩比 | 3.80 MB / 11.72x | |
| 零解码 `LAST(total_kwh)` 延迟 | 0.001 ms | |
| 50 设备 24h `1m` Rollup（72,000 桶） | 11.34 ms | |
| 50 设备 24h `15m` Rollup（4,800 桶） | 0.52 ms | |
| 进程峰值内存（Maximum RSS） | — | |

## 6. Phase 4：已知 Linux 平台差异核查（只记录，不判 FAIL）

当前 M2 代码在 Linux 上有两项已知待补齐能力，测试 Agent 只需确认现状并记录在报告的「待改进项」中，**不作为本轮失败条件**：

1. **OS 磁盘空间自动探测**：`crates/rexdb-storage/src/guard.rs` 中的 `query_os_disk_space` 目前仅实现了 `#[cfg(windows)]`（`GetDiskFreeSpaceExW`），`#[cfg(not(windows))]` 返回 `None`（需补充 Linux `statvfs` 实现并在 `test_m2_disk_space_os_probe_and_degradation` 中启用 `#[cfg(unix)]` 断言）。
2. **POSIX 父目录 `fsync`**：`manifest.rs` 与 `engine.rs` 在 `rename` 原子替换 `.rxf` / `MANIFEST` 后，尚未在 `#[cfg(unix)]` 下对父目录执行 `sync_all()`（需在 M2 最终提交或 M3 补齐以保证 Linux 掉电不丢目录项）。

同时，请测试 Agent 额外检查：
- `cargo check` 在 Linux 下是否暴露了因 `#[cfg(windows)]` 分支未编译而触发的 `unused_imports` / `dead_code` 警告（例如 `engine.rs` 测试模块中 `use crate::guard::query_os_disk_space;`）。

## 7. Phase 5：测试报告输出模板

请将测试结果整理为 Markdown 文件，保存至 `reports/YYYY-MM-DD-linux-m2-test-report.md`，包含以下章节：

1. **测试结论**：`PASS` / `FAIL` + 一句话总结。
2. **Linux 主机与工具链环境**：OS、内核、CPU、内存、磁盘文件系统、`TMPDIR` 挂载类型、`rustc`/`cargo` 版本、Git Commit/状态。
3. **编译与告警检查结果**：`cargo check` 与 `cargo build --release` 退出码及全部 warning 原文（若有）。
4. **单元测试与并发复测结果**：各 crate 通过数（预期 20/20）+ 3 轮并发/崩溃恢复复测结果 + Group Commit `fsync` 合并观测（如有打印）。
5. **能源基准测试与 RSS 对比表**：填入第 5 节的对比表及 `/usr/bin/time -v` 关键字段（Elapsed、User/Sys time、Max RSS）。
6. **问题与待修复项**：列出任何编译警告、失败用例的完整报错栈，以及 Phase 4 的确认记录。
