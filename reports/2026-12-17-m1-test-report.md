# RexDB M1 测试报告 — 2026-12-17

## 1. 结论

- `cargo test --workspace`：10 个测试，**9 通过，1 失败**。
- 失败用例：`rexdb-file` 的 `reader::tests::test_rxf_roundtrip_and_rollups`。
- 失败断言：`crates/rexdb-file/src/reader.rs:382`，`assert!(stats.compression_ratio() > 5.0)`，实测 **2.27x**。
- `cargo run --release -p rexdb-file --example energy_bench`：正常完成，纯数据压缩比 8.36x，整文件压缩比 3.33x。
- 待查问题：压缩比为何偏低（见第 5 节）。**本轮未改动任何代码。**

## 2. 环境

| 项目 | 值 |
|---|---|
| 操作系统 | Windows 11 Home China 10.0.26300 |
| rustc | 1.100.1 (20ddd0171 2026-11-25) |
| cargo | 1.100.1 (3acc79c0c 2026-11-05) |
| 工具链 | stable-x86_64-pc-windows-msvc |
| C++ 链接器 | MSVC 14.44.35207（`D:\software\VSBuildTools`） |
| Windows SDK | 10.0.26100.0 |
| CARGO_HOME / RUSTUP_HOME | `D:\software\cargo` / `D:\software\rustup` |

本次运行是仓库首次构建：新生成了 `Cargo.lock`（锁定 13 个包）和 `target/`。

## 3. 复现步骤

```powershell
cd D:\work_projects\all\RexDB
cargo test --workspace
cargo run --release -p rexdb-file --example energy_bench
```

单独跑失败用例并看完整输出：

```powershell
cargo test -p rexdb-file --lib -- --nocapture
```

## 4. 原始输出

### 4.1 `cargo test --workspace`

```text
running 1 test
test memory::tests::test_hard_memory_budget_and_raii ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

running 8 tests
test alp::tests::test_alp_edge_cases_bit_exact ... ok
test bitpack::tests::test_zigzag ... ok
test boolean::tests::test_boolean_rle_roundtrip ... ok
test bitpack::tests::test_bitpack_roundtrip_all_widths ... ok
test integer::tests::test_for_i64_roundtrip ... ok
test alp::tests::test_alp_energy_sensor_floats ... ok
test timestamp::tests::test_regular_and_jittered_timestamps ... ok
test dictionary::tests::test_dict_strings_roundtrip ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

running 1 test
test reader::tests::test_rxf_roundtrip_and_rollups ... FAILED

failures:

---- reader::tests::test_rxf_roundtrip_and_rollups stdout ----

thread 'reader::tests::test_rxf_roundtrip_and_rollups' (67864) panicked at crates\rexdb-file\src\reader.rs:382:9:
assertion failed: stats.compression_ratio() > 5.0
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace

failures:
    reader::tests::test_rxf_roundtrip_and_rollups

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

error: test failed, to rerun pass `-p rexdb-file --lib`
```

失败断言之后的读回、LAST 查询、范围查询和四级 Rollup 断言都没有执行到，**这些路径的正确性目前尚未被验证**。

### 4.2 `cargo run --release -p rexdb-file --example energy_bench`

```text
=== RexDB M1 Energy Benchmark ===
Dataset: 50 PV inverters x 17280 rows (24h @ 5s) x 6 columns = 5184000 data points

--- Write & Compression Results ---
Write time:           556.94 ms (9308045 points/sec)
Raw binary size:      44.50 MB
Total .rxf file size: 13.38 MB (Data: 5.32 MB | Rollup 1m+15m: 8.04 MB | Index: 14.28 KB)
Compression ratio:    3.33x total (Data-only: 8.36x)

--- Query Results (File open + index load: 4.68 ms) ---
Zero-decode LAST(total_kwh): 0.001 ms -> ts=1765900795000, val=15381.910 kWh
All 50 devices 24h 1m  rollup: 10.67 ms (72000 buckets)
All 50 devices 24h 5m  rollup: 10.83 ms (14400 buckets)
All 50 devices 24h 15m rollup: 0.79 ms (4800 buckets)
All 50 devices 24h 1h  rollup: 0.82 ms (1200 buckets)
```

### 4.3 编译警告

```text
warning: unused workspace dependency `bytes`        --> Cargo.toml:17:1
warning: unused workspace dependency `rexdb-file`   --> Cargo.toml:23:1
warning: unused field `authors` in `workspace.package` --> Cargo.toml:13:1
warning: unused import: `DataType`                  --> crates\rexdb-file\src\writer.rs:6:30
```

## 5. 失败分析

### 5.1 失败用例的数据集构成

用与测试完全相同的数据（1440 行，2 个 Float64 列 + 1 个 String 列，`RxfWriteOptions::default()`）单独写入一个文件，得到的字节构成：

| 区域 | 字节 | 占整文件 |
|---|---|---|
| 原始二进制 `raw_binary_bytes` | 50,400 | — |
| 数据区 `data_region_bytes` | 12,607 | 56.8% |
| Rollup 区 `rollup_region_bytes` | 9,238 | 41.6% |
| 索引区 `index_region_bytes` | 258 | 1.2% |
| 整文件 `total_file_bytes` | 22,183 | 100% |

- `compression_ratio()` = 50,400 / 22,183 = **2.27x**（整文件）
- `data_only_compression_ratio()` = 50,400 / 12,607 = **4.00x**（仅数据区）

### 5.2 两个叠加因素

**因素 A：`compression_ratio()` 的分母包含 Rollup 区。**

- 定义在 `crates/rexdb-file/src/writer.rs:59`：`raw_binary_bytes / total_file_bytes`。
- `total_file_bytes` 包含数据区、Rollup 区、索引区和文件头尾。
- `RollupBucket::BYTE_SIZE = 72`（`crates/rexdb-file/src/format.rs:268`）。本数据集有 2 个数值列，每列 120 个 1m 桶 + 8 个 15m 桶，共 256 个桶，原始 18,432 字节，LZ4 压缩后约 9 KB。
- 小数据集上 Rollup 区与数据区体量相当，把整文件压缩比拉低。

**因素 B：即使只算数据区，也只有 4.00x，同样低于 5.0。**

把断言改成 `data_only_compression_ratio()` 不能修复。数据区偏低的原因**尚未定位**，可能的 direction：

1. `power` 列是锯齿波形（`(10000 + i % 500) / 100.0`），对 ALP 不友好，例外值比例可能偏高。可对比 `energy` 列（线性递增，步长 0.125）的编码后大小。
2. `RxfWriteOptions::default()` 的 `page_align_interval_ms = Some(900_000)`（15 分钟对齐），1440 行 × 5 秒 = 120 分钟，被切成 8 页，每页 180 行。每个页头 16 字节 + `PageStatistics` 64 字节，时间列 8 页 + 值列 3 × 8 = 24 页，共 32 个页头 = 2,560 字节，约占数据区 20%。
3. 时间戳列、String 字典列各自的编码后大小未单独测量。

### 5.3 bench 数据的同类现象

大数据集上因素 A 同样存在：Rollup 区 8.04 MB **大于**数据区 5.32 MB，整文件压缩比 3.33x，而纯数据 8.36x。

- 架构文档第 11.2 节写“单日 1m 压缩后约 10~20KB/测点”。
- 实测 8.04 MB / (50 设备 × 4 数值列 = 200 个测点) ≈ **41KB/测点**（含 15m），高于文档预期 2~4 倍。

### 5.4 建议给排查者的验证切入点

| 序号 | 问题 | 位置 |
|---|---|---|
| 1 | `power` 列 ALP 编码后的字节数与例外值个数 | `crates/rexdb-encoding/src/alp.rs` |
| 2 | 每个页的 `payload_len`，确认 8 个小页的头部开销占比 | `writer.rs:273` `write_page`，`reader.rs:211` `read_raw_pages` |
| 3 | Rollup 桶 72 字节布局能否压缩（定长结构 + LZ4 效果有限） | `format.rs:255` `RollupBucket` |
| 4 | `compression_ratio()` 是否应排除 Rollup 区 | `writer.rs:59` |
| 5 | 测试阈值 5.0 对 1440 行的小数据集是否合理 | `reader.rs:382` |

## 6. 对照架构文档 M1 的完成情况

M1 范围（`docs/ARCHITECTURE.md` 第 13 节）：完成 `rexdb-common`、`rexdb-encoding`、`rexdb-file`（含时间对齐切页与 `RollupRegion`），用真实能源数据集压测压缩比（目标 6x~20x）。

| 项目 | 状态 | 依据 |
|---|---|---|
| 三个 crate 骨架 | 已完成 | 共 2,908 行（含 example） |
| 编码：BitPack、ALP、Boolean RLE、FOR、字典、时间戳 | 已完成，有往返测试 | `rexdb-encoding` 8 个测试全通过 |
| 编码：Chimp128、FSST | 未开始 | 第 12 节列出，`rexdb-encoding/src` 下无对应文件 |
| `.rxf` 读写 + CRC + 原子写入 | 已写，读回路径未被测试覆盖 | 唯一的读回测试在写入断言处中断 |
| 时间对齐切页 | 已实现 | `writer.rs:246` `compute_page_ranges` |
| `RollupRegion`（1m + 15m 存储，5m / 1h 归并推导） | 已实现 | `writer.rs:214`、`reader.rs:92` |
| FST 索引、XorFilter、Arrow 桥接 | 未开始 | 第 12 节列出，`rexdb-file/src` 下无对应文件 |
| 压缩比压测 | 有 bench，未达标 | 纯数据 8.36x 在 6x~20x 内；整文件 3.33x |

bench 指标与文档第 1.2 节目标对照：

| 指标 | 实测 | 目标 |
|---|---|---|
| 写入吞吐 | 930 万点/秒 | ≥ 50 万~100 万点/秒 |
| 纯数据压缩比 | 8.36x | 6x~12x（LZ4） |
| 整文件压缩比 | 3.33x | — |
| 最新点查询 | 0.001 ms | 亚毫秒 |
| 50 设备 24h Rollup | 1m 10.67 ms，15m 0.79 ms | 毫秒级 |

## 7. 读代码时注意到的其他问题（未验证，未修改）

以下两项是阅读代码得出的判断，没有写测试复现：

1. **同一设备分多次 `write_device_batch` 时，前一批的元数据会被覆盖。**
   - `writer.rs:227` `rollups_pending.push` 与 `writer.rs:202` `self.chunks.push` 都是追加。
   - 读回时 `reader.rs:304` `chunk_map.insert` 和 `reader.rs:332` `rollup_map.insert` 以 `(device, col[, gran])` 为键，后插入的覆盖先插入的。
   - 结果：只有最后一批的数据页和 Rollup 可被索引到，前几批的成为不可达数据。
   - 当前隐含约束是“每个设备每个文件只写一批”，`energy_bench` 正好满足，所以没有触发。
2. **`device_count` 按调用次数累加**（`writer.rs:147`），不是按设备去重，同一设备写多批会重复计数。

## 8. 工作流记录

| 时间 | 操作 | 结果 |
|---|---|---|
| 2026-12-17 09:20 | 安装 MSVC Build Tools（C++ 工作负载，静默安装）到 `D:\software\VSBuildTools` | 退出码 0，3.35 GB |
| 2026-12-17 09:20 | rustup-init 安装 stable-msvc 到 `D:\software\cargo`、`D:\software\rustup` | rustc 1.100.1 |
| 2026-12-17 09:31 | hello-world 编译运行验证 | 2.94 s 编译，运行正常 |
| 2026-12-17 | 仓库首次构建，`cargo test --workspace` | 9 通过 / 1 失败 |
| 2026-12-17 | `cargo run --release --example energy_bench` | 完成，数据区 8.36x，整文件 3.33x |
| 2026-12-17 | 临时 example 复现失败用例的字节构成（用后已删除） | 整文件 2.27x，数据区 4.00x，Rollup 占 41.6% |
| 2026-12-17 | 输出本报告 | 未改动代码 |
| | **待办：定位压缩比偏低原因** | 未开始 |

## 9. 环境说明

- 依赖从 crates.io 直接下载成功，未配置镜像。
- 用户级环境变量 `RUSTUP_DIST_SERVER=https://rsproxy.cn`、`RUSTUP_UPDATE_ROOT=https://rsproxy.cn/rustup` 已设置（安装时官方源连接超时过一次）。只影响 rustup 下载工具链，不影响 cargo 拉 crate。
- 安装器与临时文件在 `%TEMP%\rexdb-setup`，可删除。

---

## 10. 复测记录（2026-12-17 10:00 代码修改后）

### 10.1 结果

| 命令 | 结果 |
|---|---|
| `cargo test --workspace` | **11 个测试全部通过**（新增 `reader::tests::test_multi_batch_same_device`） |
| `cargo run --release -p rexdb-file --example energy_bench` | 正常完成 |

编译警告已全部消除（4 条 → 0 条）。

bench 前后对比：

| 指标 | 修改前 | 修改后 | 架构文档目标 |
|---|---|---|---|
| 写入吞吐 | 930 万点/秒 | 2,283 万点/秒 | ≥ 50 万~100 万点/秒 |
| 数据区 | 5.32 MB | 2.31 MB | — |
| Rollup 区 | 8.04 MB | 1.48 MB | 约 10~20KB/测点（实测约 7.4KB） |
| 整文件 | 13.38 MB | 3.80 MB | — |
| 纯数据压缩比 | 8.36x | 19.29x | 6x~12x（LZ4） |
| 整文件压缩比 | 3.33x | 11.72x | — |
| 文件打开 + 索引加载 | 4.68 ms | 8.45 ms | — |
| 50 设备 24h 1m Rollup | 10.67 ms | 11.34 ms | 毫秒级 |
| 50 设备 24h 15m Rollup | 0.79 ms | 0.52 ms | 毫秒级 |

### 10.2 本轮代码改动

修改的文件：`Cargo.toml`、`crates/rexdb-file/src/format.rs`、`writer.rs`、`reader.rs`（均在 10:00~10:01）。`rexdb-encoding` 和 `rexdb-common` 未改动。

| 改动 | 位置 |
|---|---|
| Rollup 桶改为列式编码（时间戳 DoD + 计数 FOR + 浮点 ALP），替代 72 字节定长结构 | `format.rs:375` `encode_rollup_buckets_columnar`、`format.rs:437` decode |
| `chunk_map` / `rollup_map` 的值类型改为 `Vec`，支持同一设备多批写入 | `reader.rs:27`、`reader.rs:28` |
| `device_count` 改用 `HashSet` 去重 | `writer.rs:149`、`writer.rs:371` |
| **`min_aligned_page_rows` 默认值 128 → 1024** | `writer.rs:41` |
| 测试断言调整：新增 `data_only_compression_ratio() > 5.0`；整文件阈值 **5.0 → 4.0** | `reader.rs:398`、`reader.rs:403` |
| 清理未使用的依赖和字段 | `Cargo.toml`、`writer.rs:6` |

第 7 节的两个问题（多批写入覆盖、`device_count` 重复计数）均已修复，并由新测试 `test_multi_batch_same_device` 覆盖。

### 10.3 需要注意：数据区压缩比的提升来源

用测试数据集（1440 行）分别在新旧 `min_aligned_page_rows` 下测量：

| 配置 | 数据区 | Rollup 区 | 整文件 | 纯数据比 | 整文件比 |
|---|---|---|---|---|---|
| 新默认（1024） | 6,762 | 2,212 | 9,321 | **7.45x** | **5.41x** |
| 旧默认（128） | 12,607 | 2,212 | 15,157 | 4.00x | 3.33x |

结论：

1. **数据区从 4.00x 提升到 7.45x，完全来自页变大，不是编码改进。** 旧默认下数据区字节数与修改前完全相同（12,607），说明值编码路径没有变化。
2. **如果保持旧的 128，测试仍会失败**（数据区 4.00x、整文件 3.33x，两条断言都不过）。
3. 整文件阈值从 5.0 降到 4.0 不是必需的：新默认下实测 5.41x，原阈值 5.0 也能通过。

对 bench 数据集（17,280 行/设备）的影响，按代码推算：

| | 旧默认（128） | 新默认（1024） |
|---|---|---|
| 每页行数 | 180 行（15 分钟） | 约 1,080 行（3 小时） |
| 每列页数 | 96 | 16 |
| 页头总开销 | 约 2.69 MB | 约 0.43 MB |
| 页内 payload | 约 2.63 MB | 约 1.87 MB |

### 10.4 遗留的设计取舍（未处理）

`min_aligned_page_rows = 1024` 使时间对齐切页在 5 秒采样下实际上不再按 15 分钟切页：

- 页边界仍落在 15 分钟对齐线上，但每页至少累积 1,024 行之后才会切，5 秒采样下每页约 3 小时。
- 架构文档第 11.2 节第 2 点的设计意图是按 15 分钟切页，让回退查询最大化复用 `PageStatistics` 剪枝。现在一次 15 分钟范围查询需要解码约 3 小时的页。
- 采样间隔越短，偏差越大（1 秒采样下每页约 17 分钟，1 分钟采样下约 17 小时）。

这是压缩比与页级剪枝粒度之间的取舍，需要决定：保持现状、改回 128、或改为按时间跨度（而非行数）限制页大小。

> 复测时确认：`min_aligned_page_rows` 仍为 1024（`writer.rs:41`），此项尚未处理。

---

## 11. M2 测试记录（2026-12-17）

### 11.1 结果

`cargo test --workspace`：**16 个测试全部通过**，0 编译警告，`rexdb-storage` 全部 4 个测试合计 0.10 秒。

| crate | 行数 | 测试 | 结果 |
|---|---|---|---|
| `rexdb-common` | 382 | 1 | 通过 |
| `rexdb-encoding` | 915 | 8 | 通过 |
| `rexdb-file` | 1,814（含 example） | 2 | 通过 |
| `rexdb-schema`（新） | 428 | 1 | 通过 |
| `rexdb-storage`（新） | 1,853 | 4 | 通过 |

`rexdb-storage` 的 4 个测试：

| 测试 | 验证内容 |
|---|---|
| `test_m2_write_unseq_flush_and_rollups` | 写入 → 刷盘为 `.rxf` → 磁盘读回 360 行、LAST、15m / 1h Rollup |
| `test_m2_crash_recovery_torn_wal_and_orphan_cleanup` | 残留 `.tmp` 文件清理，WAL 重放恢复 100 行 |
| `test_m2_memory_bounded_auto_flush` | 256 **KB** 预算下写 10,000 行，自动刷盘，无 OOM |
| `test_m2_disk_readonly_and_clock_skew_guard` | 时钟偏移拒绝 1970 时间戳；ReadOnly 模式拒写但仍可读 |

### 11.2 已实现

- `rexdb-schema`：`SchemaCatalog`（模板注册、设备注册、按路径 / ID 查询）、`DeviceTemplate`（二进制编解码）、LRU 缓存。
- `rexdb-storage`：`WalManager`（分段、轮转、重放、清理，容忍尾部撕裂写）、`Manifest`（`VersionEdit` 提交、孤儿文件清理）、`ShardedMemTable`（顺序 / 乱序双轨、75% 水位自动刷盘）、`RexEngine`（`write_batch` / `flush` / `query_last` / `query_range` / `query_rollup`）、`DiskMode`、`ClockSkewConfig`。

### 11.3 对照架构文档 M2 验收项

M2 验收（`docs/ARCHITECTURE.md` 第 13 节）：完成 `rexdb-schema` 与 `rexdb-storage`，在 **256MB 内存硬上限**下完成**高并发写入、三级内存背压、磁盘降级保护**与崩溃恢复验证。

| 验收项 | 状态 | 依据 |
|---|---|---|
| Group Commit WAL | 只有普通 WAL | `group_commit` 仅出现在 `engine.rs:54` 的注释中，WAL 接口是单批 `append_batch` |
| MANIFEST | 已完成 | `manifest.rs` |
| 分片压缩 MemTable | 已完成 | `memtable.rs`，分片数可配 |
| 顺序 / 乱序分离刷盘 | 已完成 | 有测试覆盖 |
| 基础范围查与最新点查 | 已完成 | `query_range` / `query_last`，有测试覆盖 |
| 崩溃恢复 | 已完成 | 有测试覆盖 |
| 树形路径元数据 | 已完成 | `register_device(id, tpl, "root.st1.inv01")` |
| 表模型（TAG / FIELD） | 未开始 | `rexdb-schema` 公开接口中没有表相关 API |
| AuthStore、Schema WAL | 未确认 | 未见 `AuthStore` |
| 256MB 内存硬上限验证 | 规模不同 | 测试用的是 256 KB 预算 + 1 万行，验证了机制；没有 256MB 规模、百万级测点的验证，也没有测实际进程 RSS |
| 高并发写入 | **无测试** | 全部 16 个测试都是单线程，`rexdb-storage` 中没有 `thread::spawn` |
| 三级内存背压（75% / 90% / 95%） | **只接了第一级** | `rexdb-common` 定义了 4 个水位并有单元测试；`rexdb-storage` 只在 75% 时自动刷盘，`Throttle90` 和 `CircuitBreak95` 在 `rexdb-common` 之外没有任何引用 |
| 磁盘降级保护 | **只有手动开关** | `DiskMode` 定义了 Normal / Degraded / ReadOnly 三档，但没有任何磁盘剩余空间检测，只能由外部调用 `set_disk_mode`；测试里是手动切到 ReadOnly |
| 时钟偏移护栏 | 已完成，默认关闭 | `ClockSkewConfig::default().enabled = false` |

### 11.4 仓库状态

仓库已初始化 git。M1 已提交为 `0e1705e`。`rexdb-schema`、`rexdb-storage` 两个目录未跟踪，`Cargo.toml` 有未提交修改。

---

## 12. M2 复测记录（2026-12-17 10:23 代码修改后）

### 12.1 结果

`cargo test --workspace`：**20 个测试全部通过**，0 编译警告，`rexdb-storage` 7 个测试合计 0.10 秒。

| crate | 测试 | 较上次 |
|---|---|---|
| `rexdb-common` | 1 | 不变 |
| `rexdb-encoding` | 8 | 不变 |
| `rexdb-file` | 2 | 不变 |
| `rexdb-schema` | 2 | +1（`test_table_model_tags_and_recovery`） |
| `rexdb-storage` | 7 | +3（并发写入、三级背压、磁盘探测） |

### 12.2 第 11.3 节缺口的处理情况

| 验收项 | 上次状态 | 本次状态 | 说明 |
|---|---|---|---|
| Group Commit WAL | 仅注释 | **已实现** | `GroupCommitWal`：专用提交线程 + channel，多线程共享一次 fsync（`wal.rs:48`） |
| 高并发写入 | 无测试 | **有测试，规模小** | 8 个写线程 × 25 批 × 20 行 + 1 个并发读线程（`engine.rs:797`） |
| 三级内存背压 | 只接 75% | **已接入引擎** | 75% 刷盘、90% 循环等待 2ms、95% 拒绝读写（`engine.rs:278`、`engine.rs:310`） |
| 磁盘降级保护 | 手动开关 | **已自动探测** | `write_batch` 每次调用 `disk_mode()`，默认开启探测，5 秒间隔（`guard.rs:23`） |
| 表模型（TAG / FIELD） | 未开始 | **已实现** | `register_table` / `register_table_device` / `query_devices_by_tag`，有恢复测试 |
| 256MB 内存硬上限验证 | 规模不同 | 未变 | 背压测试用 1000 字节预算；自动刷盘测试用 256 KB |
| AuthStore | 未找到 | 仍未找到 | 架构文档第 12 节列为 `rexdb-schema` 的职责 |

### 12.3 测试强度备注

以下三项测试通过，但断言不能完全证明测试名所述内容：

1. **并发测试没有证明“合并”确实发生。** 断言是 `total_fsyncs <= total_batches`（`engine.rs:854`），200 批、200 次 fsync 也能通过。要证明合并，应断言 `total_fsyncs < total_batches`，并打印两者比值。
2. **90% 节流路径没有被单独断言。** 背压测试直接把水位推到 96%（熔断档），验证了拒绝和恢复；90% 档“等待后继续”的循环（`engine.rs:283`）没有对应断言。
3. **磁盘降级的引擎级行为没有端到端测试。** 测试分两段：真实 OS 探测返回有效数值；阈值判定用构造的 100 GB 数据验证三档切换。没有测试“磁盘真的变满时 `write_batch` 被拒绝”。

### 12.4 仍未处理

- `min_aligned_page_rows` 仍为 1024（`writer.rs:41`），见第 10.4 节。
- 没有 256MB 规模、百万级测点的验证，也没有进程 RSS 测量。

---

## 13. Linux 主机测试（2026-12-17）

在 `192.168.20.200`（CentOS 7）上按 `docs/LINUX_TEST_PLAN.md` 执行了两轮，完整报告见 `reports/2026-12-17-linux-m2-test-report.md`。

| 轮次 | 编译警告 | 全量测试 | 3 轮稳定性 | 能源基准 | 未达标项 |
|---|---|---|---|---|---|
| 首轮 | 1 warning | 20/20 | 6/6 | 通过 | 编译警告 |
| 第一次复测 | 0 | **19/20** | 6/6 | 通过 | `test_m2_three_tier_memory_backpressure` |
| 第二次复测 | 0 | 20/20 | 6/6 | 通过 | **无，PASS** |

复测失败的测试是这次修改新引入的，Windows 上同样失败（`engine.rs:943`，`MemoryLimitExceeded { requested: 360, available: 336 }`）：新增的 90% 节流阶段往 MemTable 留下 64 字节，第三阶段预留内存时没有把它算进去。原因分析和修法建议见 Linux 报告 7.3 节。该测试已在第二次复测前修复（90% 节流阶段后加 `engine.flush()`），Linux 与 Windows 均为 20/20，详见 Linux 报告第 8 节。

---

## 14. M3 测试记录（2026-12-17，Windows + Linux）

执行命令（两个平台相同）：

```bash
cargo check --workspace --all-targets
cargo test --workspace -- --nocapture
```

### 14.1 结论

**FAIL：工作区无法编译，两个平台上一个测试都没有运行。**

M3 新增的 `rexdb-query` crate 有 12 个编译错误，全部是同一类问题：访问了 `RollupBucket` 上不存在的字段。`cargo test` 因为构建失败直接退出，`rexdb-query` 的 4 个新测试和其余 crate 的测试都没执行。

| 平台 | `cargo check` | `cargo test` | 实际运行的测试数 |
|---|---|---|---|
| Windows | 退出码 101，12 errors | 退出码 101 | 0 |
| Linux（CentOS 7） | 退出码 101，12 errors | 退出码 101 | 0 |

两个平台的错误位置逐行一致，与平台无关。除 “build failed” 提示外没有其他警告。

### 14.2 编译错误清单

`RollupBucket` 的实际字段（`crates/rexdb-file/src/format.rs`）是 `bucket_ts`、`count`、`sum`、`min_v`、`max_v`、`first_v`、`last_v`、`first_ts`、`last_ts`。`rexdb-query/src/lib.rs` 用了另一套名字：

| 文件位置 | 现在写的 | 应改为 |
|---|---|---|
| `lib.rs:36` | `b.min_val` | `b.min_v` |
| `lib.rs:37` | `b.max_val` | `b.max_v` |
| `lib.rs:38` | `b.sum_val` | `b.sum` |
| `lib.rs:40` | `b.first_val` | `b.first_v` |
| `lib.rs:41` | `b.last_val` | `b.last_v` |
| `lib.rs:133` | `b.first_val` | `b.first_v` |
| `lib.rs:134` | `b.last_val` | `b.last_v` |
| `lib.rs:208` | `b.min_val` | `b.min_v` |
| `lib.rs:209` | `b.max_val` | `b.max_v` |
| `lib.rs:210` | `b.sum_val` | `b.sum` |
| `lib.rs:212` | `b.first_val` | `b.first_v` |
| `lib.rs:213` | `b.last_val` | `b.last_v` |

编译器报错原文（节选）：

```text
error[E0609]: no field `min_val` on type `&RollupBucket`
  --> crates\rexdb-query\src\lib.rs:36:20
   |
36 |             min: b.min_val,
   |                    ^^^^^^^ unknown field
   |
help: a field with a similar name exists
   |
36 -             min: b.min_val,
36 +             min: b.min_v,

error: could not compile `rexdb-query` (lib) due to 12 previous errors
```

### 14.3 排除 `rexdb-query` 后的状态（额外检查，非指定命令）

为了确认 M3 其余部分的情况，另外跑了 `cargo test --workspace --exclude rexdb-query`：

| crate | 测试 | 结果 |
|---|---|---|
| `rexdb-common` | 1 | 通过 |
| `rexdb-encoding` | 8 | 通过 |
| `rexdb-file` | 2 | 通过 |
| `rexdb-schema` | 2 | 通过 |
| `rexdb-storage` | 10 | 通过（含 3 个新的 M3 测试） |

**Windows 和 Linux 都是 23/23 通过，0 警告。** `rexdb-storage` 新增的 3 个测试：

- `test_m3_cross_space_and_inner_space_compaction`
- `test_m3_tombstone_delete_and_compaction_physical_purge`
- `test_m3_multilevel_ttl_reclamation_and_monotonic_watermark`

工作区全部测试数应为 27（23 + `rexdb-query` 的 4 个），当前只验证了 23 个。

### 14.4 修复编译后需要关注的一处逻辑（读代码所得，未运行验证）

`lib.rs:203` 起的 `query_table_aggregate` 在按 TAG 合并多个设备的桶时，是这样累加的：

```rust
acc.count += b.count;
acc.min = acc.min.min(b.min_val);
acc.max = acc.max.max(b.max_val);
acc.sum += b.sum_val;
acc.avg += avg;          // lib.rs:211
acc.first += b.first_val; // lib.rs:212
acc.last += b.last_val;   // lib.rs:213
```

`count` / `min` / `max` / `sum` 的合并是对的，但后三行在语义上不成立：平均值、首值、末值不能跨设备相加。合并后的 `avg` 应当由 `sum / count` 得出，`first` / `last` 需要按业务定义取时间最早 / 最晚的那个。这段代码目前被编译错误挡住，对应的测试 `test_m3_table_tag_aggregation_and_sql_executor` 还没有运行过，所以这个问题是否被测试覆盖、断言是否会通过，目前未知。

### 14.5 M3 范围对照（架构文档第 13 节）

M3 范围：Inner / Cross Compaction、`.del` 清理、三级 TTL 回收与 `expired_watermark` 防复活；接入 DataFusion，实现 Rollup 直通、Dirty Bucket 融合、`GROUP BY TIME`、`FILL`、`COUNTER_DELTA`、`INTEGRAL` 与免解码统计下推。

| 项目 | 状态 | 依据 |
|---|---|---|
| Inner / Cross Compaction | 已实现，有测试（通过） | `compaction.rs` |
| 墓碑删除 + Compaction 物理清除 | 已实现，有测试（通过） | `tombstone.rs` |
| 多级 TTL 回收 + 单调 watermark | 已实现，有测试（通过） | `ttl.rs` |
| 能源曲线 + `FILL` | 已写，**未验证** | `query_energy_curve`，测试因编译失败未运行 |
| `COUNTER_DELTA`（翻零保护） | 已写，**未验证** | `query_counter_delta` |
| `INTEGRAL` | 已写，**未验证** | `query_integral` |
| 按 TAG 聚合 | 已写，**未验证**，且见 14.4 | `query_table_aggregate` |
| SQL 执行 | 已写，**未验证** | `execute_sql` |
| DataFusion 接入 | **未接入** | `Cargo.toml` 没有 `datafusion` / `arrow` / `sqlparser` 依赖，`execute_sql` 是自己解析 SQL |
| Dirty Bucket 融合、免解码统计下推 | 未确认 | 没有对应测试名；`rexdb-query` 无法编译，未能细查 |

### 14.6 复测记录（2026-12-17，修复编译错误后）

**PASS：Windows 和 Linux 上两条命令都通过。**

| 平台 | `cargo check --workspace --all-targets` | `cargo test --workspace -- --nocapture` |
|---|---|---|
| Windows | 退出码 0，0 errors，0 warnings | 退出码 0，**27 通过 / 0 失败** |
| Linux（CentOS 7） | 退出码 0，0 errors，0 warnings（全部源码时间戳刷新后强制全量，6 个 crate 重新检查） | 退出码 0，**27 通过 / 0 失败** |

各 crate 通过数（两个平台一致）：

| crate | 通过 |
|---|---|
| `rexdb-common` | 1 |
| `rexdb-encoding` | 8 |
| `rexdb-file` | 2 |
| `rexdb-query` | 4（`test_m3_energy_96_point_curve_and_fill_policies`、`test_m3_counter_delta_with_meter_reset_and_rollover`、`test_m3_integral_power_to_energy_kwh`、`test_m3_table_tag_aggregation_and_sql_executor`） |
| `rexdb-schema` | 2 |
| `rexdb-storage` | 10 |

本轮代码改动只在 `crates/rexdb-query/src/lib.rs`（11:24）：

- 14.2 节的 12 处字段名全部改正，仓库内已无 `min_val` / `max_val` / `sum_val` / `first_val` / `last_val`。
- 14.4 节指出的 TAG 聚合合并逻辑已重写：改为在 `RollupBucket` 上调用 `merge`（`format.rs:303`）。该实现是 `count`、`sum` 相加，`min` / `max` 取极值，`first` / `last` 按时间戳取最早 / 最晚，`avg` 由 `sum / count` 得出。**14.4 节的问题已解决。**

  对应测试对合并结果的 `count` / `avg` / `min` / `max` / `sum` 都有断言，但 `first` / `last` 的合并结果没有断言。

14.5 节的状态更新：能源曲线与 `FILL`、`COUNTER_DELTA`、`INTEGRAL`、按 TAG 聚合、SQL 执行均由本轮 4 个测试覆盖并通过。**DataFusion 仍未接入**（所有 crate 清单中无 `datafusion` / `arrow` / `sqlparser`），Dirty Bucket 融合与免解码统计下推仍未确认。

本轮只执行了指定的两条命令，没有重跑 3 轮稳定性复测和能源基准。

---

## 15. M4 测试记录（2026-12-17，Windows + Linux）

执行命令（两个平台相同）：

```bash
cargo check --workspace --all-targets
cargo test --workspace -- --nocapture
cargo run --release -p rexdb-storage --example edge_memory_soak
```

### 15.1 结论

**三条命令在两个平台都成功退出。但 soak 示例的输出暴露出两个实质问题：默认配置下它没有触发自动刷盘和 Compaction；进程真实内存是配置预算的两倍多，且 Compaction 的内存完全不受预算约束。**

| 命令 | Windows | Linux |
|---|---|---|
| `cargo check --workspace --all-targets` | 退出码 0，0 errors，0 warnings | 退出码 0，0 errors，0 warnings（强制全量，7 个 crate） |
| `cargo test --workspace -- --nocapture` | 退出码 0，**31 通过 / 0 失败** | 退出码 0，**31 通过 / 0 失败** |
| `cargo run --release -p rexdb-storage --example edge_memory_soak` | 退出码 0 | 退出码 0 |

### 15.2 测试分布（两个平台一致，共 31）

| crate | 通过 | 较 M3 |
|---|---|---|
| `rexdb-common` | 1 | — |
| `rexdb-encoding` | 8 | — |
| `rexdb-file` | 2 | — |
| `rexdb-query` | 4 | — |
| `rexdb-schema` | 3 | +1（`test_m4_auth_rbac_path_and_tenant_tag_acl`） |
| `rexdb-server` | 3 | 新 crate（HTTP + ILP 写入与 SQL 查询、RBAC/ACL、多客户端并发写入） |
| `rexdb-storage` | 10 | — |

### 15.3 soak 示例输出

| 指标 | Windows | Linux |
|---|---|---|
| 配置预算 | 64 MB | 64 MB |
| 写入点数 | 2,160,000 | 2,160,000 |
| 写入耗时 / 吞吐 | 0.50 s / 4.28 M pts/sec | 0.71 s / 3.04 M pts/sec |
| 内存池统计的峰值 | 17.85 MB | 17.85 MB |
| Compaction | `inner: 0, cross: 0, input_files: 0, output_files: 0`，0.03 ms，active files: 1 | 同左 |
| 100 设备 15m 查询 | 2,000 桶，105.50 ms | 2,000 桶，39.34 ms |
| **进程真实峰值内存** | **145.7 MiB** | **138.9 MiB**（直跑 3 次一致） |

Windows 的峰值内存是轮询进程 Working Set 得到的；Linux 用 `getrusage` 和 `/proc` 采样，两种方法结果一致。

### 15.4 问题一：默认配置下 soak 没有“泡”到

示例的文档注释写的是 “triggering automatic flushes, compaction, and 15m rollup queries”。实际：

- 内存池峰值 17.85 MB，远低于 64 MB 预算，写入过程中不会触发 75% 水位自动刷盘。
- Compaction 统计全为 0：只有末尾显式 `flush()` 产生的那 1 个文件，没有东西可合并。
- 整个过程 0.5~0.7 秒。

用示例自带的 `REXDB_MAX_MEM_MB` 环境变量扫描预算（Linux）：

| 预算 | 内存池峰值 | Compaction 输入 → 输出文件数 | 写入吞吐 | 写入阶段 RSS 平台 | 全程峰值 RSS |
|---|---|---|---|---|---|
| 64 MB（默认） | 17.85 MB | 0 → 0 | 3.74 M pts/sec | 无平台，一路涨到 139 | 138.9 MiB |
| 16 MB | 4.78 MB | 4 → 1（641 ms） | 0.83 M pts/sec | 约 38~39 MiB | 138.4 MiB |
| 8 MB | 2.39 MB | 8 → 1（615 ms） | 未采样 | 未采样 | 未采样 |
| 4 MB | 1.20 MB | 15 → 1（608 ms） | 3.73 M pts/sec | 约 11 MiB | 139.2 MiB |
| 2 MB | 0.59 MB | 30 → 1（656 ms） | 未采样 | 未采样 | 未采样 |

Compaction 本身工作正常：预算越小，自动刷盘越频繁，合并的文件越多，最终都收敛到 1 个活动文件。但要让默认参数的示例达到注释所述的效果，需要把默认预算调到 16 MB 左右，或者把数据量放大约 4 倍。

Windows 上 64 / 16 / 4 MB 三档的峰值内存分别是 145.7 / 143.6 / 142.0 MiB，16 和 4 MB 档的写入阶段平台约 28 / 14 MiB，走势与 Linux 一致。

### 15.5 问题二：`max_memory_bytes` 不是真实的内存上限

这是比问题一更重要的发现，有两条独立的证据。

**A. MemTable 的内存记账比实际占用低约 8 倍。**

- 记账：`memtable.rs:121` 按 `batch.raw_byte_size()` 向 `WriteBufferPool` 申请配额，本示例每行 52 字节（时间戳 8 + 5 个 f64 + 1 个 i32）。
- 实际存储：`memtable.rs:55` 的 `BTreeMap<Timestamp, HashMap<ColumnId, TypedValue>>`，每行是一个堆分配的 `HashMap<ColumnId, TypedValue>`，每个值是一个 `TypedValue` 枚举（按 Rust 布局估算约 24~32 字节，未用 `size_of` 实测）。
- 实测：内存池统计峰值 17.85 MB，同期进程 RSS 139 MiB，比值 7.8。
- RSS 时间线证实峰值出现在写入阶段：64 MB 档 RSS 从 0 线性涨到 139 MiB，耗时 0.4 s，此时写入还没结束；16 MB 档因自动刷盘把 RSS 压在 39 MiB 左右，内存池只有 4.78 MB，比值同样是 8 左右。

**B. Compaction 的内存完全不受预算约束。**

- `engine.rs:532` 的配额申请量是 `(comp_limit / 4).max(1).min(64 KiB)`，最多 64 KiB，只是个占位，与实际占用无关。
- `compaction.rs:85` 起把一个合并任务的所有输入文件全部解码，逐点放进 `BTreeMap<Timestamp, ColumnDataPoint>`，再整体重建。
- 实测：16 MB 档写入阶段 RSS 稳定在 39 MiB，进入 Compaction 后 0.2 秒内涨到 138 MiB；4 MB 档从 11 MiB 涨到 139 MiB。**峰值与预算无关，只取决于一次合并的数据总量。**

两条叠加的后果：架构文档 1.2 节写的“`--max-memory` 字节级强约束”“最低 128MB~256MB 稳定读写”，在当前实现下不成立。文档 7.1 节提到的 `#[global_allocator]` RSS 兜底也不存在：全仓库没有 `global_allocator`。

### 15.6 M4 范围对照（架构文档第 13 节）

M4 范围：`rexdb-server`（Arrow Flight SQL / HTTP / ILP、RBAC/ACL、TLS/mTLS、租户限流）及 `rexdb-cli repair`；S3/OSS 冷热分层、边云文件级同步、`.tsfile` / `.parquet` 导入导出。

| 项目 | 状态 | 依据 |
|---|---|---|
| HTTP 接入 | 已实现，有测试 | `http.rs`，手写的 HTTP/1.1 解析和 Base64 |
| InfluxDB Line Protocol | 已实现，有测试 | `ilp.rs` |
| RBAC / ACL（路径级、租户 TAG 级） | 已实现，有测试 | `auth.rs`，`AuthStore` |
| 多客户端并发写入 | 已实现，有测试 | `test_m4_server_concurrent_multiclient_ingestion` |
| Arrow Flight SQL / gRPC | **未实现** | 无 `tonic` / `arrow` 依赖，源码中无 Flight / gRPC |
| TLS / mTLS | **未实现** | 无 `rustls` / TLS 相关代码，纯 `TcpListener` 明文 |
| 租户限流 | 未找到 | 无 rate limit 相关代码 |
| `rexdb-cli repair` | **未实现** | 无 CLI crate；`main.rs` 68 行，只是启动服务器 |
| S3/OSS 冷热分层、边云同步 | **未实现** | 无 S3 相关代码 |
| `.tsfile` / `.parquet` 导入导出 | **未实现** | 无相关代码 |

认证方式是 HTTP Basic（`http.rs:21`）。

### 15.7 说明

- 测试和 soak 在 Linux 上使用 `TMPDIR=/root/rexdb_tmp`（ext4 本地盘）。
- soak 示例使用 `WalSyncMode::Async`，不是默认的 `Sync`，所以写入吞吐不能与 M1 的 `energy_bench` 直接比较。
- Linux 测试机为共享机器，测试期间负载约 1.7。
- 本轮没有改动任何项目代码；RSS 采样脚本在测试机 `/root/rss_timeline.py` 和本机临时目录。

---

## 16. M4 复测记录（2026-12-17 11:44 代码修改后，Windows + Linux）

### 16.1 结论

**三条命令在两个平台都通过，15 节的两个问题都有实质改善。** soak 在默认配置下真正触发了自动刷盘和 Compaction；真实峰值内存从约 139~146 MiB 降到 20~37 MiB。但 `max_memory_bytes` 仍然不是硬上限，Compaction 的内存仍未计入内存池。

| 命令 | Windows | Linux |
|---|---|---|
| `cargo check --workspace --all-targets` | 退出码 0，0 errors，0 warnings | 同左（强制全量，7 个 crate） |
| `cargo test --workspace -- --nocapture` | 退出码 0，**32 通过 / 0 失败** | 退出码 0，**32 通过 / 0 失败** |
| `cargo run --release -p rexdb-storage --example edge_memory_soak` | 退出码 0 | 退出码 0 |

测试数比上次多 1 个：`rexdb-server` 新增 `test_m4_server_tenant_rate_limiting`（4 个）。其余 crate 不变：`rexdb-common` 1、`rexdb-encoding` 8、`rexdb-file` 2、`rexdb-query` 4、`rexdb-schema` 3、`rexdb-storage` 10。

### 16.2 本轮代码改动

| 改动 | 位置 |
|---|---|
| MemTable 从逐行 `BTreeMap<Timestamp, HashMap<ColumnId, TypedValue>>` 改为列式 `ColumnTrack`（`Vec<Timestamp>` + `HashMap<ColumnId, ColumnData>`） | `memtable.rs:10` |
| MemTable 记账从原始字节改为原始字节 × 1.25 | `memtable.rs:212` |
| Compaction 从“全部输入解码到内存”改为按设备流式合并，一次只有一个设备在内存里 | `compaction.rs:63` |
| soak 默认预算 64 MB → 16 MB，注释同步更新 | `edge_memory_soak.rs` |
| 新增租户限流 | `rexdb-server` |
| 新增 `rexdb-server repair` 子命令（校验全部文件并报告） | `main.rs:12` |

### 16.3 soak 输出（默认配置，16 MB）

| 指标 | Windows | Linux |
|---|---|---|
| 写入耗时 / 吞吐 | 0.26 s / 8.16 M pts/sec | 0.42 s / 5.15 M pts/sec |
| 内存池统计的峰值 | 4.80 MB | 4.80 MB |
| Compaction | `inner: 1, input_files: 5, output_files: 1`，564 ms | 同左，579 ms |
| 100 设备 15m 查询 | 128.73 ms | 33.56 ms |
| **进程真实峰值内存** | **25.9 MiB** | **19.9 MiB**（`getrusage` 直跑 3 次一致） |

### 16.4 15.4 节问题一（默认配置没触发刷盘和 Compaction）：已解决

默认 16 MB 下写入过程中自动刷盘 5 次，Compaction 合并 5 → 1。

### 16.5 15.5 节问题二（`max_memory_bytes` 不是真实上限）：大幅改善，未完全解决

不同预算下的实测（Linux，Windows 走势相同）：

| 预算 | 内存池统计峰值 | Compaction 输入 → 输出 | 写入吞吐 | 峰值 RSS（Linux） | 峰值 Working Set（Windows） |
|---|---|---|---|---|---|
| 64 MB | 19.19 MB | 2 → 1 | 8.11 M pts/sec | 33.7 MiB | 36.9 MiB |
| 16 MB（默认） | 4.80 MB | 5 → 1 | 8.36 M pts/sec | 19.9 MiB | 25.9 MiB |
| 4 MB | 1.18 MB | 19 → 1 | 2.79 M pts/sec | 22.9 MiB | 27.2 MiB |

修改前后对比：

| | 修改前 | 修改后 |
|---|---|---|
| 64 MB 预算下峰值 RSS（Linux） | 138.9 MiB | 33.7 MiB |
| 16 MB 预算下峰值 RSS（Linux） | 138.4 MiB | 19.9 MiB |
| 内存池统计与 RSS 的比值 | 7.8× | 1.75× |
| Compaction 阶段 RSS | 0.2 秒内从 39 MiB 冲到 138 MiB | 平缓增长，全程不超过 20 MiB |
| 默认配置写入吞吐（Linux） | 3.04 M pts/sec | 5.15 M pts/sec（直跑 8.36） |

RSS 时间线（Linux，16 MB 档）：写入阶段 RSS 在 1~8 MiB，Compaction 阶段从 9 MiB 线性涨到 20 MiB，然后落回 3 MiB。

仍然存在的缺口：

1. **Compaction 的内存没有计入内存池。** `engine.rs:532` 的配额申请量仍是 `(comp_limit / 4).max(1).min(64 KiB)`，最多 64 KiB 的占位。流式改造后单个设备的占用不大，所以这个示例里看不出问题；但一个设备的数据量越大，Compaction 的内存就越大，预算管不住。
2. **4 MB 预算下峰值 RSS 是 22.9 MiB**，约为预算的 5.7 倍。绝对值不大，但说明预算约束的只是 MemTable 这一段，进程整体不受它约束。
3. **没有 `#[global_allocator]` 兜底**，架构文档 7.1 节描述的 RSS 兜底机制仍然不存在。

### 16.6 M4 范围对照更新

| 项目 | 15.6 节状态 | 本轮 |
|---|---|---|
| 租户限流 | 未找到 | **已实现**，有测试 |
| `rexdb-cli repair` | 未实现 | **已有 `rexdb-server repair` 子命令**；不是独立的 `rexdb-cli` crate，没有看到对应测试 |
| Arrow Flight SQL / gRPC、TLS/mTLS | 未实现 | 未实现（无 `tonic`、`rustls` 依赖） |
| S3/OSS 冷热分层、边云同步、`.tsfile` / `.parquet` 导入导出 | 未实现 | 未实现 |

### 16.7 说明

- Linux 直跑 3 次的墙钟时间分别是 1.73 / 3.46 / 1.12 秒，波动来自共享测试机，用户态 CPU 时间稳定在 0.72~0.76 秒。
- 本轮没有改动任何项目代码。

---

## 17. M4 第二次复测（2026-12-17 12:02 代码修改后，Windows + Linux）

### 17.1 结论

**测试 35/35 通过，soak 正常完成；16.5 节的三个缺口解决了两个半，但编译警告从 0 退回到 2 条。**

| 命令 | Windows | Linux |
|---|---|---|
| `cargo check --workspace --all-targets` | 退出码 0，0 errors，**2 warnings** | 同左（强制全量，7 个 crate） |
| `cargo test --workspace -- --nocapture` | 退出码 0，**35 通过 / 0 失败** | 退出码 0，**35 通过 / 0 失败** |
| `cargo run --release -p rexdb-storage --example edge_memory_soak` | 退出码 0 | 退出码 0 |

### 17.2 新增的 2 条编译警告（回归）

两个平台完全相同，都不是平台相关：

```text
warning: use of deprecated method `std::sync::atomic::Atomic::<usize>::fetch_update`: renamed to `try_update` for consistency
  --> crates\rexdb-common\src\memory.rs:37:36

warning: unused import: `MemoryPoolKind`
 --> crates\rexdb-storage\src\engine.rs:9:75
```

修法：`memory.rs:37` 的 `fetch_update` 改为 `try_update`（编译器直接给出了替换建议）；`engine.rs:9` 的导入列表去掉 `MemoryPoolKind`。

### 17.3 本轮代码改动

| 改动 | 位置 |
|---|---|
| 新增 `TrackingAllocator`，统计进程全局堆的实时字节数和峰值 | `rexdb-common/src/memory.rs` |
| 内存池水位改按 `max(池内记账, 全局堆)` 计算，全局分配器未安装时退回原逻辑 | `memory.rs` `effective_used_bytes` / `watermark_level` |
| soak 示例和 `rexdb-server` 的 `main` 安装了 `#[global_allocator]` | `edge_memory_soak.rs:10`、`server/src/main.rs:13` |
| Compaction 按设备向 `Compaction` 池申请配额，超预算时拒绝而不是绕过；`CompactionStats` 新增 `peak_memory_bytes` | `compaction.rs:115`、`engine.rs` |
| 新增 3 个测试 | `test_tracking_allocator_live_and_peak_counters`、`test_m4_repair_verify_all_files_and_corruption_detection`、`test_m4_compaction_memory_pool_accounting` |

各 crate 测试数：`rexdb-common` 2、`rexdb-encoding` 8、`rexdb-file` 2、`rexdb-query` 4、`rexdb-schema` 3、`rexdb-server` 4、`rexdb-storage` 12。

### 17.4 soak 输出（默认 16 MB）

| 指标 | Windows | Linux |
|---|---|---|
| 写入吞吐 | 6.79 M pts/sec（直跑 8.36） | 7.90 M pts/sec |
| 内存池统计峰值 | 4.80 MB | 4.80 MB |
| 全局堆峰值（示例自报） | 18.60 MB | 18.60 MB |
| Compaction | 5 → 1，`peak_memory_bytes: 414000` | 同左 |
| 100 设备 15m 查询 | 78.40 ms | 35.26 ms |
| **进程真实峰值内存** | **25.2 MiB** | **19.9 MiB**（`getrusage` 直跑 3 次一致） |

不同预算（Linux 峰值 RSS / Windows 峰值 Working Set）：64 MB 档 33.7 / 37.6 MiB；16 MB 档 19.9 / 25.2 MiB；4 MB 档 22.8 / 27.9 MiB。与上一轮基本持平。

### 17.5 16.5 节三个缺口的处理情况

| 缺口 | 状态 | 依据 |
|---|---|---|
| 1. Compaction 内存不计入内存池 | **部分解决** | 见下 |
| 2. 小预算下仍超预算 | 未变 | 4 MB 预算峰值 22.8 MiB |
| 3. 没有 `#[global_allocator]` 兜底 | **已解决** | `TrackingAllocator` 已实现并有单元测试；水位计算纳入全局堆。库本身不安装全局分配器（Rust 不允许库强制安装），由可执行文件安装，soak 示例和 server 都已安装 |

关于缺口 1 的细节：

- **已做到**：Compaction 每处理一台设备前，按估算大小向 `Compaction` 池申请配额，处理完释放；池不够时返回错误而不是绕过预算，有测试（`test_m4_compaction_memory_pool_accounting` 第二个用例）。
- **仍存在的差距**：`peak_memory_bytes` 报告的是 414,000 字节（约 404 KiB，单台设备的输入），但 RSS 时间线显示 Compaction 阶段堆从约 3~9 MiB 线性涨到约 20 MiB，示例自报的全局堆峰值是 18.60 MB。也就是说 Compaction 阶段约 18 MB 的堆占用里，内存池只看到了 0.4 MB。
- **原因（从代码推断，未单独测量）**：输出侧的 `RxfWriter` 把所有设备的 Rollup 桶先攒在 `rollups_pending` 里，直到 `finish()` 才落盘（`writer.rs:86`）。Compaction 把 100 台设备写进同一个输出文件，这些桶就一直在内存里累积，按每台约 110~150 KB 估算正好是十几 MB，与 RSS 的线性增长吻合。这部分不受 `Compaction` 池约束。输出文件越大，占用越大。

另外，16 MB 预算下全局堆峰值 18.60 MB 已超过预算（116%），峰值出现在 Compaction 阶段；Compaction 过程中没有水位检查，所以没有触发背压或熔断。

### 17.6 说明

- Linux 64 MB 档这次墙钟 1.73 秒（上次 1.01 秒），RSS 曲线显示 0.2~1.0 秒之间有一段 34 MiB 的平台，用户态 CPU 时间与其他档相同（约 0.70 秒），差异来自共享测试机的 I/O 等待。
- 本轮没有改动任何项目代码。

---

## 18. M4 第三次复测（2026-12-17 12:21 代码修改后，Windows + Linux）

### 18.1 结论

**三条命令在两个平台全部通过，0 警告，测试 35/35。17 节指出的 2 条编译警告和 Compaction 阶段约 18 MB 的未记账堆占用都已消除。**

| 命令 | Windows | Linux |
|---|---|---|
| `cargo check --workspace --all-targets` | 退出码 0，0 errors，**0 warnings** | 同左（强制全量，7 个 crate） |
| `cargo test --workspace -- --nocapture` | 退出码 0，**35 通过 / 0 失败** | 退出码 0，**35 通过 / 0 失败** |
| `cargo run --release -p rexdb-storage --example edge_memory_soak` | 退出码 0 | 退出码 0 |

测试分布与 17.3 节相同：`rexdb-common` 2、`rexdb-encoding` 8、`rexdb-file` 2、`rexdb-query` 4、`rexdb-schema` 3、`rexdb-server` 4、`rexdb-storage` 12。

### 18.2 本轮代码改动

| 改动 | 位置 |
|---|---|
| `fetch_update` 改为手写的 CAS 循环，消除弃用警告 | `rexdb-common/src/memory.rs:36` |
| 去掉未使用的导入 `MemoryPoolKind` | `rexdb-storage/src/engine.rs:9` |
| `RxfWriter` 的 Rollup 区改为逐条流式写出，不再在 `rollups_pending` 里攒到 `finish()` | `rexdb-file/src/writer.rs:83`、`writer.rs:339` |

### 18.3 soak 输出（默认 16 MB）

| 指标 | Windows | Linux |
|---|---|---|
| 写入吞吐 | 5.39 M pts/sec（直跑 6.88） | 6.98 M pts/sec |
| 内存池统计峰值 | 4.80 MB | 4.80 MB |
| 全局堆峰值（示例自报） | 5.23 MB | 5.23 MB |
| Compaction | 5 → 1，`peak_memory_bytes: 414000` | 同左 |
| 100 设备 15m 查询 | 131.27 ms | 34.38 ms |
| **进程真实峰值内存** | **11.7 MiB** | **8.2~8.4 MiB**（`getrusage` 直跑 3 次） |

### 18.4 内存：三轮修改的对比（Linux 峰值 RSS）

| 预算 | 首测（15.5 节） | 第一次复测（16.5 节） | 第二次复测（17.5 节） | 本次 |
|---|---|---|---|---|
| 64 MB | 138.9 MiB | 33.7 MiB | 33.7 MiB | 22.9 MiB |
| 16 MB | 138.4 MiB | 19.9 MiB | 19.9 MiB | **8.2~8.4 MiB** |
| 4 MB | 139.2 MiB | 22.9 MiB | 22.8 MiB | 9.3 MiB |

Windows 对应的峰值 Working Set：64 MB 档 26.7 MiB，16 MB 档 11.7 MiB，4 MB 档 13.8 MiB。

- 16 MB 档的全局堆峰值从 18.60 MB 降到 5.23 MB，说明 17.5 节的推断是对的：那部分占用确实来自 `RxfWriter` 攒在内存里的 Rollup 桶。
- RSS 时间线（Linux，16 MB 档）：全程稳定在 6~7 MiB，Compaction 阶段不再有增长。
- 64 MB 档的峰值出现在写入阶段末尾（内存池统计 19.19 MB，RSS 22.7~22.9 MiB），比值约 1.2。

### 18.5 剩余缺口

| 缺口 | 状态 |
|---|---|
| 没有 `#[global_allocator]` 兜底 | 已解决（17 节） |
| Compaction 输出侧内存未记账 | 已解决（本轮） |
| 小预算下仍高于预算 | 仍存在，幅度已很小：4 MB 预算下峰值 9.3 MiB，Compaction 阶段稳定在 9 MiB，写入阶段约 3 MiB。这部分是与预算无关的固定开销（同时打开的输入文件读缓冲等），未逐项拆分 |

至此，在 `edge_memory_soak` 这个数据集上，`max_memory_bytes` 对进程堆的约束基本成立：16 MB 和 64 MB 档的真实峰值都在预算之内。这只是一个 216 万点、单次合并的示例，更大数据量和多轮 Compaction 下的表现没有验证。

### 18.6 说明

- Linux 16 MB 档有一次 Compaction 耗时 1208 ms（其他次约 570~630 ms），用户态 CPU 时间不变，来自共享测试机的 I/O 等待。
- 本轮没有改动任何项目代码。

---

## 19. M4.1 Web 控制台功能测试（2026-12-17 13:41 代码，Windows + Linux）

执行命令（两个平台相同）：

```bash
cargo check --workspace --all-targets
cargo test --workspace -- --nocapture
```

### 19.1 结论

**通过：两个平台 0 errors、0 warnings，测试 36/36。**

| 命令 | Windows | Linux |
|---|---|---|
| `cargo check --workspace --all-targets` | 退出码 0，0 errors，0 warnings | 同左（强制全量，7 个 crate） |
| `cargo test --workspace -- --nocapture` | 退出码 0，**36 通过 / 0 失败** | 退出码 0，**36 通过 / 0 失败** |

| crate | 通过 |
|---|---|
| `rexdb-common` | 2 |
| `rexdb-encoding` | 8 |
| `rexdb-file` | 2 |
| `rexdb-query` | 4 |
| `rexdb-schema` | 3 |
| `rexdb-server` | 5（+1） |
| `rexdb-storage` | 12 |

### 19.2 本轮新增功能

| 项目 | 说明 |
|---|---|
| Web 控制台 | `rexdb-server/src/console.html`（558 行），通过 `include_str!` 编译进二进制；`GET /`、`/index.html`、`/console` 返回页面 |
| 控制台开关 | 默认关闭，`--console` / `REXDB_CONSOLE` 打开，`--no-console` 关闭；关闭时返回 404 |
| 观测 API | `GET /api/v1/metrics`（内存池、活动文件数）、`GET /api/v1/schema`、`GET /api/v1/files` |
| 管理 API | `POST /api/v1/admin/flush`、`/api/v1/admin/compact`、`/api/v1/admin/verify` |
| 新测试 | `test_m4_console_toggle_and_observability_apis`：验证默认关闭返回 404、开启后返回页面、7 个 API 在开启时可用且返回内容正确 |

### 19.3 鉴权检查（读代码所得）

- 开启 `auth` 时，所有 `/api/v1/*` 请求先经过 Basic 认证；3 个 `admin/*` 接口额外要求 `Privilege::Admin`（`server.rs` 路由分发处）。
- 控制台页面本身（`GET /`）**不经过认证**，只要开了 `--console` 任何人都能拿到这个 HTML。页面是纯静态的，数据都要靠带凭据的 API 调用，所以不构成数据泄露，但暴露了控制台的存在和全部接口路径。
- `GET /health` 不经过认证，返回内存占用、堆峰值、活动文件数、磁盘模式、控制台开关状态。属于常规做法，信息敏感度低。
- 新测试只在**关闭 auth** 的配置下跑了这 7 个接口（`send_http(..., None, ...)`）。auth 开启时这些接口的行为没有在该测试里覆盖；`admin/*` 的权限检查是否被 `test_m4_server_rbac_acl_enforcement` 覆盖，本轮没有核对。

### 19.4 说明

本轮没有改动任何项目代码。M4 范围内仍未实现的项目与 16.6 节相同（Arrow Flight SQL / gRPC、TLS/mTLS、S3/OSS、`.tsfile` / `.parquet`）。

---

## 20. M4.2 配置文件与后台调度功能测试（2026-12-17 14:05 代码，Windows + Linux）

执行命令（两个平台相同）：

```bash
cargo check --workspace --all-targets
cargo test --workspace -- --nocapture
```

### 20.1 结论

**通过：两个平台 0 errors、0 warnings，测试 39/39。**

| 命令 | Windows | Linux |
|---|---|---|
| `cargo check --workspace --all-targets` | 退出码 0，0 errors，0 warnings | 同左（强制全量，7 个 crate） |
| `cargo test --workspace -- --nocapture` | 退出码 0，**39 通过 / 0 失败** | 退出码 0，**39 通过 / 0 失败** |

| crate | 通过 |
|---|---|
| `rexdb-common` | 2 |
| `rexdb-encoding` | 8 |
| `rexdb-file` | 2 |
| `rexdb-query` | 4 |
| `rexdb-schema` | 3 |
| `rexdb-server` | 8（+3） |
| `rexdb-storage` | 12 |

### 20.2 本轮新增

| 项目 | 说明 |
|---|---|
| 配置文件 | `--config <path>`，`key = value` 格式，支持 `#` 和 `;` 注释、引号；示例在 `rexdb.conf.example` |
| 后台调度 | 按 `compact_interval_secs` 自动 Compaction，按 `ttl_reclaim_interval_secs` 自动 TTL 回收 |
| `POST /api/v1/admin/ttl` | 设置全局 / 表 / 设备级 TTL，可带 `reclaim=true` 立即回收 |
| `rexdb-server user` 子命令 | 建用户、授予角色 |
| 新测试 3 个 | `test_m4_config_file_parser`、`test_m4_observability_apis_auth_enforcement`、`test_m4_background_scheduler_and_admin_ttl_api` |

19.3 节指出的缺口已补上：`test_m4_observability_apis_auth_enforcement` 覆盖了 6 个观测 / 管理接口在开启 auth 时的行为，断言了无凭据返回 401、非 Admin 访问管理接口返回 403。

### 20.3 读代码的几点观察（非失败项）

1. **`admin/ttl` 接受客户端提供的 `now_ms`。** `handle_admin_ttl` 从请求体读取 `now_ms` 并传给 `engine.reclaim_expired(now_ms)`。传一个很远的时间戳就会立即把全部数据判定为过期并删除。接口仅 Admin 可用，推测这个参数是为了让测试可复现；但它让一个破坏性操作依赖调用方给的时钟，建议生产路径只用服务器时间。
2. **调度测试依赖真实时间。** `test_m4_background_scheduler_and_admin_ttl_api` 最多等 3 秒让 1 秒间隔的后台 Compaction 完成，两个平台都通过；这类测试在负载高的机器上有偶发超时的可能。
3. **示例文件的优先级说明只对 `console` 完整成立。** `rexdb.conf.example` 写的是 "CLI flags > config file > environment variables > built-in defaults"，代码里只有 `console` 读了环境变量（`REXDB_CONSOLE`），其余配置项没有对应的环境变量，实际是 "CLI flags > config file > defaults"。
4. **配置文件里空值被静默忽略。** `key =` 这样的行直接跳过，不报错；未知键和不合法的值会报错并指出行号，这一点是好的。

### 20.4 说明

本轮没有改动任何项目代码。

---

## 21. 功能优化轮测试（2026-12-17 14:47 代码，Windows + Linux）

执行命令（两个平台相同）：

```bash
cargo check --workspace --all-targets
cargo test --workspace -- --nocapture
```

### 21.1 结论

**FAIL：编译 0 警告，但测试 41/42，`rexdb-server` 的 `test_m4_server_rbac_acl_enforcement` 在两个平台上都失败。** 这不是测试本身的问题，是一个用户可见的行为回退：用 ILP 写入后再用同样的 tag 顺序查询，会查不到设备。

| 命令 | Windows | Linux |
|---|---|---|
| `cargo check --workspace --all-targets` | 退出码 0，0 errors，0 warnings | 同左（强制全量，7 个 crate） |
| `cargo test --workspace -- --nocapture` | 退出码 101 | 退出码 101 |
| 同上，加 `--no-fail-fast` 看全部 crate | **41 通过 / 1 失败** | 同左 |

指定的命令不带 `--no-fail-fast`，在 `rexdb-server` 的测试二进制失败后就停止，`rexdb-storage` 的 13 个测试在那次运行里没有执行。加 `--no-fail-fast` 重跑后，`rexdb-storage` 13/13 通过。

| crate | 测试 | 结果 |
|---|---|---|
| `rexdb-common` | 2 | 通过 |
| `rexdb-encoding` | 8 | 通过 |
| `rexdb-file` | 2 | 通过 |
| `rexdb-query` | 4 | 通过 |
| `rexdb-schema` | 4（+1） | 通过 |
| `rexdb-server` | 9（+1） | **8 通过，1 失败** |
| `rexdb-storage` | 13（+1） | 通过 |

### 21.2 失败详情

```text
thread 'tests::test_m4_server_rbac_acl_enforcement' panicked at crates\rexdb-server\src\lib.rs:214:9:
assertion `left == right` failed: body={"error":"Schema mismatch: Device 'tbl::pv_plant/station=st01/inv=inv01' not registered"}
  left: 400
 right: 200
```

Windows 上单独重跑 5 次，5 次失败。

测试流程：用 ILP 写入 `pv_plant,station=st01,inv=inv01 power_kw=55.5`（返回 200），随后执行 `SELECT LAST(power_kw) FROM tbl::pv_plant/station=st01/inv=inv01`，期望 200，实际 400 “设备未注册”。

### 21.3 根因（已复现确认）

本轮在 ILP 解析器里新增了“按 tag key 排序”（`ilp.rs`，`tags.sort_by(...)`，注释写的是让 `a=1,b=2` 和 `b=2,a=1` 映射到同一设备）。副作用是设备注册路径的 tag 顺序变了：

1. 解析器把 tags 排序成 `[inv, station]`。
2. `register_ilp_device_from_batch`（`server.rs:954`）用排好序的 tags 建表，表的 `tag_columns` 变成 `["inv", "station"]`。
3. `register_table_device`（`catalog.rs`）按表的 `tag_columns` 顺序拼路径，设备被注册为 `tbl::pv_plant/inv=inv01/station=st01`。
4. 查询时 `get_device` 按字符串原样查 `devices_by_path`，不做规范化。查询语句里的路径是用户写的输入顺序 `station=st01/inv=inv01`，查不到。

用一个临时 example 复现（跑完已删除），关闭 auth，流程与测试相同：

```text
ILP write (station,inv order)     -> 200 {"written_points":1,"rejected":[]}
query: input order (station/inv)   -> 400 {"error":"Schema mismatch: Device 'tbl::pv_plant/station=st01/inv=inv01' not registered"}
query: sorted order (inv/station)  -> 200 {"type":"last","timestamp":1765814405000,"value":55.5}
/api/v1/schema 返回的 tag_columns: ["inv","station"]，设备路径: "tbl::pv_plant/inv=inv01/station=st01"
```

数据没有丢，只是路径的规范形式和用户书写的不一致。上一轮没有排序，路径就是输入顺序，所以同一个测试能通过。

**影响**：任何按 `station=...,inv=...` 顺序写入的客户端，用同样的顺序查询都会得到 400。表模型的设备路径变成了“按字母序”，而且这个顺序取决于建表时第一批数据的 tag，用户无从得知。

**修法建议**（未改动代码）：在查找 `tbl::` 路径时做规范化，即根据表定义的 `tag_columns` 顺序重排查询路径里的 tag，再去 `devices_by_path` 取。这样输入顺序和排序顺序都能查到，也保留了“tag 顺序不同算同一设备”的设计意图。只改测试里的路径常量能让测试通过，但用户可见的问题还在。

### 21.4 一个掩盖问题的设计

`handle_ilp_write` 在设备注册失败时不再返回错误码，而是把该行放进响应体的 `rejected` 数组、整体仍返回 200（`server.rs`）。这让“写入被拒绝”只能从响应体里看出来。本例中写入是成功的，所以不是这次失败的原因；但测试里 `assert_eq!(code, 200)` 这种断言方式无法发现“返回 200 但数据全被拒绝”的情况。建议这些测试同时断言 `rejected` 为空或 `written_points` 等于预期。

### 21.5 额外检查：soak 没有回退

MemTable、Compaction 和引擎本轮都有改动，所以额外跑了 `edge_memory_soak`（不在指定命令内）：

| 预算 | Linux 峰值 RSS | Windows 峰值 Working Set | Compaction |
|---|---|---|---|
| 16 MB（默认） | 8.2~8.4 MiB | 15.9 MiB | 5 → 1 |
| 4 MB | 9.4 MiB | 未测 | 19 → 1 |
| 64 MB | 22.9 MiB | 27.5 MiB | 2 → 1 |

与第 18 节相比：Linux 持平；Windows 16 MB 档的峰值从 11.7 升到 15.9 MiB，全局堆峰值从 5.23 升到 7.73 MB（Linux 仍是 5.23），仍在预算内。Compaction 耗时在 Linux 上有一次到 1421 ms，其余 580~760 ms。

### 21.6 本轮其他新增（测试通过的部分）

- ILP 支持反引号转义标识符、稀疏字段不补零、严格类型隔离、`replace_type` 替换列类型（`test_write_rules_backtick_sparse_no_zero_pad_type_isolation_and_replace`）。
- 模板支持动态加列和修改列类型（`add_columns_to_template`、`alter_column_type`）。
- 设备路径校验（`validate_device_path`）。
- `admin/ttl` 的 `now_ms` 仍在（20.3 节第 1 点）。

本轮没有改动任何项目代码。
