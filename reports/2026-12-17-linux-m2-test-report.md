# RexDB Linux 主机测试报告 — M1 + M2 基线验证（2026-12-17）

执行依据：`docs/LINUX_TEST_PLAN.md`。

## 1. 测试结论

> **最新结论（第 8 节，第二次复测）：PASS，5 项验收标准全部通过。** 第 1~6 节是首轮结果，第 7 节是第一次复测，均保留作对照。

**未完全通过：5 项验收标准中 4 项通过，1 项未达标。**

未达标的是“编译 0 warnings”：`cargo check --workspace --all-targets` 在 Linux 下产生 1 条警告（测试模块里未使用的导入 `query_os_disk_space`）。全量测试 20/20 通过，3 轮并发与崩溃恢复复测 6/6 通过，能源基准的总压缩比和 `15m` 查询延迟均满足门槛。

| 验收维度 | 标准 | 结果 |
|---|---|---|
| 编译与静态检查 | 0 errors, 0 warnings | **未达标**：0 errors，**1 warning** |
| 全量单测与集成测试 | 20/20 通过，无 panic、无超时 | 通过 |
| 并发稳定性 | 8 线程并发写 + Group Commit，3 轮 100% 通过 | 通过（6/6） |
| 能源基准（Release） | 总压缩比 > 10x，`15m` 全量查询 < 5 ms，记录峰值 RSS | 通过：11.72x，0.65~1.01 ms，24.8 MiB |
| 报告交付 | `reports/YYYY-MM-DD-linux-m2-test-report.md` | 本文件 |

## 2. Linux 主机与工具链环境

| 项目 | 值 |
|---|---|
| 主机 | `192.168.20.200`（主机名 `cloud`），用户 `root` |
| 操作系统 | CentOS Linux 7 (Core) |
| 内核 | `3.10.0-1160.119.1.el7.x86_64` |
| CPU | Intel Xeon Gold 6338 @ 2.00GHz，8 vCPU，x86_64 |
| 内存 | 31 GB（测试时可用约 10 GB，其余被机上其他业务占用） |
| 磁盘 | `/dev/mapper/centos-root`，ext4，90 GB，可用 41~43 GB |
| `/tmp` 挂载类型 | ext4（本地磁盘，不是 tmpfs） |
| 测试用 `TMPDIR` | `/root/rexdb_tmp`，同在 ext4 |
| `ulimit -n` | 1024 |
| glibc | 2.17 |
| C 链接器 | GCC 4.8.5（`cc`） |
| rustc | 1.100.1 (20ddd0171 2026-11-25)，`stable-x86_64-unknown-linux-gnu` |
| cargo | 1.100.1 (3acc79c0c 2026-11-05) |
| git | 2.45.2 |
| 代码版本 | `0e1705e feat(m1): initialize RexDB workspace, ...` |
| 工作区状态 | `master`，`Cargo.toml` / `Cargo.lock` 有未提交修改，`crates/rexdb-schema/`、`crates/rexdb-storage/`、`docs/LINUX_TEST_PLAN.md` 未跟踪 |

说明：

- 测试主机原先没有 Rust。按方案 Phase 0 用 rustup 安装了 stable 工具链到 `/root/.cargo` 和 `/root/.rustup`，版本与 Windows 开发环境一致。
- 上传的是本机当前工作区（含 `.git`），未包含 `reports/` 目录，因此远端 `git status` 额外显示 `D reports/2026-12-17-m1-test-report.md`，这是上传范围造成的，不是代码差异。
- 该主机是共享机器，测试期间 1 分钟负载约 2.2（8 核），性能数字受此影响。

## 3. 编译与告警检查结果

| 命令 | 退出码 | errors | warnings |
|---|---|---|---|
| `cargo check --workspace --all-targets` | 0 | 0 | **1** |
| `cargo build --release --workspace --examples` | 0 | 0 | 0 |

`cargo check` 的警告原文：

```text
warning: unused import: `query_os_disk_space`
   --> crates/rexdb-storage/src/engine.rs:618:24
    |
618 |     use crate::guard::{query_os_disk_space, DiskSpaceInfo};
    |                        ^^^^^^^^^^^^^^^^^^
    |
    = note: `#[warn(unused_imports)]` (part of `#[warn(unused)]`) on by default

warning: `rexdb-storage` (lib test) generated 1 warning (run `cargo fix --lib -p rexdb-storage --tests` to apply 1 suggestion)
```

这条警告在 Windows 上不存在，是 Linux 条件编译导致的：`engine.rs` 测试模块导入了 `query_os_disk_space`，但唯一使用它的断言被包在 `#[cfg(windows)]` 里，Linux 下这段不编译。`DiskSpaceInfo` 仍被使用，所以修法是只去掉 `query_os_disk_space`。

## 4. 单元测试与并发复测结果

### 4.1 全量测试（Phase 2.1）

命令：`cargo test --workspace -- --nocapture`，退出码 0，**20 通过 / 0 失败**，无 panic、无超时。分布与方案预期一致：

| crate | 通过 | 耗时 |
|---|---|---|
| `rexdb-common` | 1 | 0.00 s |
| `rexdb-encoding` | 8 | 0.00 s |
| `rexdb-file` | 2 | 0.01 s |
| `rexdb-schema` | 2 | 0.01 s |
| `rexdb-storage` | 7 | 0.12 s |

`rexdb-storage` 的 7 个测试与方案 4.1 节列出的名单一致，全部通过。

### 4.2 并发与崩溃恢复稳定性复测（Phase 2.2）

`TMPDIR=/root/rexdb_tmp`（ext4），连续 3 轮，**6/6 通过**：

| 轮次 | `test_m2_concurrent_multithreaded_writes_group_commit` | `test_m2_crash_recovery_torn_wal_and_orphan_cleanup` |
|---|---|---|
| 1 | ok，0.28 s | ok，0.02 s |
| 2 | ok，0.23 s | ok，0.01 s |
| 3 | ok，0.23 s | ok，0.02 s |

### 4.3 Group Commit fsync 合并观测

**本轮没有观测到合并数据。** 原因：

- 测试代码不打印 `total_fsyncs` / `total_batches`，`--nocapture` 下也没有输出。
- 测试主机的 strace 未安装，无法从系统调用层面计数。

另外，该测试的断言是 `total_fsyncs <= total_batches`（`engine.rs:854`），不合并（200 批 200 次 fsync）也能通过，所以“通过”本身不能证明合并发生了。详见 `reports/2026-12-17-m1-test-report.md` 第 12.3 节。

## 5. 能源基准测试与 RSS 对比

### 5.1 运行方式

- 先按方案命令跑了一次：`cargo run --release -p rexdb-file --example energy_bench`，退出码 0。
- 测试主机没有 GNU time（`/usr/bin/time` 不存在）。改用 Python 的 `resource.getrusage(RUSAGE_CHILDREN)` 包住预先编译好的 `target/release/examples/energy_bench`，直接运行 3 次，取精确的 Max RSS 和 CPU 时间。

### 5.2 与 Windows 基线对照

| 指标 | Windows 基线 | Linux（`cargo run`） | Linux（直跑 3 次） |
|---|---|---|---|
| 写入吞吐（518.4 万点） | 22.83 M pts/sec | 11.07 M pts/sec | 16.09 / 14.82 / 13.14 M pts/sec |
| DataRegion 体积 / 纯数据压缩比 | 2.31 MB / 19.29x | 2.31 MB / 19.29x | 同左，3 次一致 |
| RollupRegion（1m+15m）体积 | 1.48 MB | 1.48 MB | 同左，3 次一致 |
| `.rxf` 总文件体积 / 总压缩比 | 3.80 MB / 11.72x | 3.80 MB / 11.72x | 同左，3 次一致 |
| 零解码 `LAST(total_kwh)` 延迟 | 0.001 ms | 0.001 ms | 0.000 / 0.000 / 0.001 ms |
| 文件打开 + 索引加载 | 8.45 ms | 0.45 ms | 0.22 / 0.19 / 0.21 ms |
| 50 设备 24h `1m` Rollup（72,000 桶） | 11.34 ms | 14.12 ms | 9.18 / 9.02 / 9.29 ms |
| 50 设备 24h `15m` Rollup（4,800 桶） | 0.52 ms | 0.65 ms | 0.71 / 0.66 / 1.01 ms |
| 进程峰值内存（Maximum RSS） | — | 未测 | **24.8 MiB**（3 次一致） |

门槛判定：

| 门槛 | 实测范围 | 判定 |
|---|---|---|
| 总压缩比 > 10x | 11.72x | 通过 |
| `15m` 全量查询 < 5 ms | 0.65 ~ 1.01 ms | 通过 |

观察：

- **压缩结果跨平台逐字节一致。** 两个平台的 DataRegion、RollupRegion、总文件大小和压缩比完全相同，说明编码和写文件路径是确定性的，没有平台相关的浮点或字节序差异。
- **写入吞吐低于 Windows。** 测试机是共享机器，测试期间负载约 2.2，且 GCC 4.8.5 / glibc 2.17 环境较旧，不能直接归因于代码。
- **文件打开和索引加载明显快于 Windows**（0.2~0.45 ms 对 8.45 ms），应当是 Linux 页缓存和文件系统差异。
- 24.8 MiB 是这个 bench 示例进程的峰值，不是存储引擎在 256MB 上限下的表现，不能当作 M2 内存验收的依据。

### 5.3 `getrusage` 关键字段（直跑 3 次）

| 轮次 | 退出码 | Wall | User | Sys | Max RSS |
|---|---|---|---|---|---|
| 1 | 0 | 0.344 s | 0.319 s | 0.021 s | 24.8 MiB |
| 2 | 0 | 0.374 s | 0.347 s | 0.019 s | 24.8 MiB |
| 3 | 0 | 0.420 s | 0.376 s | 0.031 s | 24.8 MiB |

## 6. 问题与待修复项

### 6.1 需要修复（导致验收未达标）

| 编号 | 问题 | 位置 | 建议 |
|---|---|---|---|
| 1 | Linux 下 `cargo check` 有 1 条 `unused_imports` 警告 | `crates/rexdb-storage/src/engine.rs:618` | 把导入改成 `use crate::guard::DiskSpaceInfo;`，并在 `#[cfg(windows)]` 块内单独导入 `query_os_disk_space` |

### 6.2 Phase 4 已知 Linux 平台差异核查（只记录）

| 编号 | 项目 | 现状确认 |
|---|---|---|
| 2 | OS 磁盘空间自动探测 | **确认未实现。** `guard.rs:112` 的 `#[cfg(windows)]` 版本调用 `GetDiskFreeSpaceExW`；`guard.rs:151` 的 `#[cfg(not(windows))]` 版本直接返回 `None`。后果：Linux 上 `DiskGuard::current_mode` 探测不到空间，自动降级不会触发，只剩 `set_disk_mode` 手动开关。`test_m2_disk_space_os_probe_and_degradation` 在 Linux 上仍然通过，是因为真实探测断言被包在 `#[cfg(windows)]` 里，只跑了阈值判定那一段 |
| 3 | POSIX 父目录 `fsync` | **确认未实现。** 全仓库只有 4 处 `sync_all`：`manifest.rs:97`、`manifest.rs:129`、`writer.rs:380`（都是对文件本身），以及 `engine.rs:734`（测试代码）。`writer.rs:382` 的 `fs::rename` 之后没有对父目录调用 `sync_all`。后果：Linux 掉电时 `.rxf` 和 MANIFEST 的重命名可能丢失目录项 |
| 4 | `#[cfg(windows)]` 导致的警告 | 出现 1 条，见 6.1 编号 1 |

### 6.3 本轮测试本身的局限（非代码问题）

- Group Commit 的 fsync 合并没有实测数据（见 4.3）。
- 测试机没有 GNU time 和 strace，RSS 改用 `getrusage` 采集；该方式对单个子进程是精确的。
- 测试主机的 SFTP 上传失败（`cat` 走 SSH 标准输入可以），原因未查，改用 SSH 标准输入传输源码。
- 远端 git 报“可疑的仓库所有权”，用 `git -c safe.directory=/root/RexDB` 绕过，没有改动测试机的全局 git 配置。

### 6.4 测试机上的遗留内容

| 路径 | 说明 |
|---|---|
| `/root/RexDB/` | 源码和构建产物（`target/` 约 303 MB） |
| `/root/rexdb_tmp/` | 测试用 `TMPDIR`，已清空 |
| `/root/rexdb-src.tgz`、`/root/measure.py`、`/root/rustup-init.sh` | 上传的源码包、测量脚本、rustup 安装脚本 |
| `/root/phase1_check.log`、`phase1_build.log`、`phase2_test.log` | 各阶段原始输出 |
| `/root/.cargo`、`/root/.rustup`，以及 `~/.profile` 末尾的 cargo env 行 | 新安装的 Rust 工具链 |

连接密码只通过环境变量传给 SSH 客户端，没有写入本报告或测试机上的任何文件。

---

## 7. 复测记录（2026-12-17，开发方修复后）

### 7.1 结论

**仍未完全通过：5 项验收标准中 4 项通过，1 项未达标。** 未达标项从“编译警告”换成了“全量测试”：**19 通过 / 1 失败**。

首轮的 3 个问题（1 条警告、磁盘探测未实现、父目录 `fsync` 缺失）均已修复并在 Linux 上验证。但这次改动同时引入了一个新的测试失败，**该失败与 Linux 无关，在 Windows 上同样失败**。

| 验收维度 | 标准 | 首轮 | 复测 |
|---|---|---|---|
| 编译与静态检查 | 0 errors, 0 warnings | 1 warning | **通过**（0 / 0） |
| 全量单测与集成测试 | 20/20 通过 | 20/20 | **未达标：19/20** |
| 并发稳定性 | 3 轮 100% 通过 | 6/6 | 通过（6/6） |
| 能源基准（Release） | 总压缩比 > 10x，`15m` < 5 ms，记录 RSS | 通过 | 通过：11.72x，0.65~0.71 ms，24.8 MiB |
| 报告交付 | 生成报告 | 完成 | 完成（本节） |

### 7.2 首轮问题的修复验证

| 首轮编号 | 问题 | 复测结果 |
|---|---|---|
| 6.1-1 | Linux 下 `cargo check` 有 1 条 `unused_imports` 警告 | **已修复。** `engine.rs` 测试模块的导入改为 `#[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]`。为排除增量缓存掩盖，把全部源码时间戳刷新后强制全量 `cargo check`，5 个 crate 重新检查，0 warning、0 error |
| 6.2-2 | OS 磁盘空间自动探测未实现 | **已修复。** `guard.rs:152` 新增 Linux 分支，通过 `statvfs` 系统调用取真实空间。`test_m2_disk_space_os_probe_and_degradation` 的真实探测断言现在在 64 位 Linux 上执行并通过 |
| 6.2-3 | POSIX 父目录 `fsync` 缺失 | **已修复。** `writer.rs:382` 重命名后打开父目录并 `sync_all`（`writer.rs:385`）；`manifest.rs:111` 同样补上。两处都是忽略错误的 best-effort 写法（`let _ = dir_file.sync_all()`） |

### 7.3 新引入的失败：`test_m2_three_tier_memory_backpressure`

**现象**：`engine.rs:943:74` panic，Linux 上重跑 5 次 5 次失败，Windows 上同样失败。

```text
thread 'engine::tests::test_m2_three_tier_memory_backpressure' panicked at crates/rexdb-storage/src/engine.rs:943:74:
called `Result::unwrap()` on an `Err` value: MemoryLimitExceeded { pool: "WriteBufferPool", requested: 360, available: 336 }
```

**失败位置**：不是断言节流行为的那几行，而是测试自己在准备第三阶段（95% 熔断档）时预留内存的那一行：

```rust
// --- L3 (CircuitBreak95: 96%): heavy reads circuit-broken and writes fast-failed ---
let r_write = pool.try_reserve(MemoryPoolKind::WriteBuffer, 360).unwrap();   // <-- 943
```

**原因**：这次改动在测试前面新增了第二阶段（90% 节流档），该阶段调用了一次 `write_batch`，往 MemTable 写入 1 行 × 2 列。这些数据留在 MemTable 里没有刷盘，占用 `WriteBufferPool` 64 字节。第三阶段沿用了旧测试的数字，假设 `WriteBufferPool` 是空的、可以预留 360 字节：

| | 首轮测试 | 复测时的测试 |
|---|---|---|
| `WriteBufferPool` 上限（1000 × 40%） | 400 | 400 |
| 进入第三阶段前已占用 | 0 | 64（第二阶段写入留下） |
| 第三阶段申请 | 360，可用 400 → 成功 | 360，可用 336 → **失败** |

引擎返回 `MemoryLimitExceeded` 是正确行为，问题在测试的预算假设。

**为什么首轮没发现**：首轮上传的是旧版测试，没有第二阶段。第二阶段和随之而来的预算偏差都是这次修改新带入的。

**修法建议**（二选一，未改动代码）：

1. 第三阶段的申请量改成不超过 336，例如 `try_reserve(WriteBuffer, 320)`：总占用 200 + 300 + 100 + 64 + 320 = 984 / 1000 = 98.4%，仍在 95% 熔断档。
2. 第二阶段结束后调用 `engine.flush()` 清空 MemTable，让第三阶段从干净状态开始。

顺带说明：新增的第二阶段正好补上了首轮报告 12.3 节指出的“90% 节流路径没有单独断言”这个缺口，方向是对的，只是第三阶段的数字没跟着调。

### 7.4 其余阶段复测数据

**Phase 2.1**：`cargo test --workspace -- --nocapture`，退出码 101，19 通过 / 1 失败，无超时。分布：`rexdb-common` 1/1，`rexdb-encoding` 8/8，`rexdb-file` 2/2，`rexdb-schema` 2/2，`rexdb-storage` 6/7。

**Phase 2.2**（`TMPDIR=/root/rexdb_tmp`，ext4）：3 轮 **6/6 通过**。

| 轮次 | 并发写 + Group Commit | 崩溃恢复 |
|---|---|---|
| 1 | ok，1.07 s | ok，0.01 s |
| 2 | ok，0.44 s | ok，0.09 s |
| 3 | ok，0.23 s | ok，0.08 s |

**Phase 3**：压缩结果与首轮、与 Windows 逐字节一致（数据区 2.31 MB、Rollup 区 1.48 MB、总文件 3.80 MB、11.72x / 19.29x）。

| 指标 | Linux（`cargo run`） | Linux（直跑 3 次） | 门槛 |
|---|---|---|---|
| 写入吞吐 | 8.77 M pts/sec | 15.68 / 16.13 / 15.09 M pts/sec | — |
| 零解码 `LAST` | 0.001 ms | 0.001 / 0.000 / 0.001 ms | — |
| 文件打开 + 索引加载 | 0.47 ms | 0.32 / 0.19 / 0.45 ms | — |
| `1m` Rollup（72,000 桶） | 11.81 ms | 12.61 / 9.01 / 11.30 ms | — |
| `15m` Rollup（4,800 桶） | 0.65 ms | 0.71 / 0.67 / 0.66 ms | **< 5 ms，通过** |
| 总压缩比 | 11.72x | 同左 | **> 10x，通过** |
| Max RSS | — | 24.8 MiB × 3 | 已记录 |

`getrusage` 明细：

| 轮次 | Wall | User | Sys | Max RSS |
|---|---|---|---|---|
| 1 | 0.357 s | 0.327 s | 0.019 s | 24.8 MiB |
| 2 | 0.343 s | 0.323 s | 0.016 s | 24.8 MiB |
| 3 | 0.368 s | 0.322 s | 0.021 s | 24.8 MiB |

测试期间测试机 1 分钟负载约 1.6。

### 7.5 仍未观测 / 未处理

- Group Commit 的 fsync 合并仍无实测数据（测试不打印、测试机无 strace），断言 `fsyncs <= batches` 也未改。
- `min_aligned_page_rows` 仍为 1024（见 `2026-12-17-m1-test-report.md` 第 10.4 节）。
- 256MB 规模、百万测点的内存验证仍未做。

---

## 8. 第二次复测记录（2026-12-17，修复 7.3 节的测试后）

### 8.1 结论

**PASS：5 项验收标准全部通过。**

| 验收维度 | 标准 | 首轮 | 第一次复测 | 第二次复测 |
|---|---|---|---|---|
| 编译与静态检查 | 0 errors, 0 warnings | 1 warning | 通过 | **通过**（0 / 0） |
| 全量单测与集成测试 | 20/20 通过 | 20/20 | 19/20 | **通过：20/20** |
| 并发稳定性 | 3 轮 100% 通过 | 6/6 | 6/6 | **通过：6/6** |
| 能源基准（Release） | 总压缩比 > 10x，`15m` < 5 ms，记录 RSS | 通过 | 通过 | **通过：11.72x，0.65~0.77 ms，24.8 MiB** |
| 报告交付 | 生成报告 | 完成 | 完成 | 完成（本节） |

同一份代码在 Windows（MSVC）上跑 `cargo test --workspace` 也是 **20/20 通过**，0 警告。

### 8.2 本轮代码改动

只有一处：`engine.rs` 的 `test_m2_three_tier_memory_backpressure` 在 90% 节流阶段结束后增加 `engine.flush().unwrap()`（`engine.rs` 约 940 行），把该阶段写入的数据刷出 MemTable，使 95% 熔断阶段从干净的 `WriteBufferPool` 开始。即 7.3 节建议的修法 2。

产品代码（非测试部分）本轮没有变化，所以 Phase 4 的两项平台能力（`statvfs` 磁盘探测、父目录 `fsync`）沿用第一次复测的验证结果。

### 8.3 各阶段数据

**Phase 1**：全部源码时间戳刷新后强制全量检查，5 个 crate 重新编译。

| 命令 | 退出码 | errors | warnings |
|---|---|---|---|
| `cargo check --workspace --all-targets` | 0 | 0 | 0 |
| `cargo build --release --workspace --examples` | 0 | 0 | 0 |

**Phase 2.1**：`cargo test --workspace -- --nocapture`，退出码 0，**20 通过 / 0 失败**，无 panic、无超时。

| crate | 通过 | 耗时 |
|---|---|---|
| `rexdb-common` | 1 | 0.00 s |
| `rexdb-encoding` | 8 | 0.01 s |
| `rexdb-file` | 2 | 0.17 s |
| `rexdb-schema` | 2 | 0.02 s |
| `rexdb-storage` | 7 | 0.91 s |

**Phase 2.2**（`TMPDIR=/root/rexdb_tmp`，ext4）：3 轮 **6/6 通过**。

| 轮次 | 并发写 + Group Commit | 崩溃恢复 |
|---|---|---|
| 1 | ok，0.61 s | ok，0.04 s |
| 2 | ok，0.55 s | ok，0.12 s |
| 3 | ok，0.61 s | ok，0.02 s |

**追加检查**：上次失败的 `test_m2_three_tier_memory_backpressure` 单独连续跑 10 次，**10/10 通过**。该测试含一个 12 ms 的定时释放线程，属于时序敏感写法，所以多跑了几次；10 次都通过，但样本量有限，不构成“无竞态”的证明。

**Phase 3**：压缩结果与首轮、与 Windows 逐字节一致。

| 指标 | Linux（`cargo run`） | Linux（直跑 3 次） | 门槛 |
|---|---|---|---|
| 写入吞吐 | 13.79 M pts/sec | 13.97 / 12.17 / 15.69 M pts/sec | — |
| DataRegion / 纯数据压缩比 | 2.31 MB / 19.29x | 同左，3 次一致 | — |
| RollupRegion（1m+15m） | 1.48 MB | 同左 | — |
| `.rxf` 总文件 / 总压缩比 | 3.80 MB / 11.72x | 同左 | **> 10x，通过** |
| 零解码 `LAST` | 0.001 ms | 0.001 / 0.001 / 0.000 ms | — |
| 文件打开 + 索引加载 | 0.44 ms | 0.43 / 0.42 / 0.22 ms | — |
| `1m` Rollup（72,000 桶） | 9.66 ms | 14.74 / 11.59 / 10.25 ms | — |
| `5m` Rollup（14,400 桶） | 9.15 ms | 9.12 / 9.03 / 10.67 ms | — |
| `15m` Rollup（4,800 桶） | 0.65 ms | 0.66 / 0.67 / 0.77 ms | **< 5 ms，通过** |
| `1h` Rollup（1,200 桶） | 0.66 ms | 0.66 / 0.68 / 0.78 ms | — |
| Max RSS | — | 24.8 MiB × 3 | 已记录 |

`getrusage` 明细：

| 轮次 | Wall | User | Sys | Max RSS |
|---|---|---|---|---|
| 1 | 0.400 s | 0.342 s | 0.026 s | 24.8 MiB |
| 2 | 0.451 s | 0.314 s | 0.033 s | 24.8 MiB |
| 3 | 0.356 s | 0.328 s | 0.016 s | 24.8 MiB |

测试期间测试机 1 分钟负载约 1.75。

### 8.4 仍未观测 / 未处理（不影响本轮验收）

- Group Commit 的 fsync 合并仍无实测数据：测试不打印 fsync 次数，测试机没有 strace，断言 `fsyncs <= batches` 也未改。
- 24.8 MiB 是 bench 示例进程的峰值，不是存储引擎在 256MB 上限下的表现。
- 256MB 规模、百万测点的内存验证仍未做。
- `min_aligned_page_rows` 仍为 1024（见 `2026-12-17-m1-test-report.md` 第 10.4 节）。
