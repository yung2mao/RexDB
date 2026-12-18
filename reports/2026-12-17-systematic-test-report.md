# RexDB 系统性测试报告 — 2026-12-17

执行依据：`docs/systematic-test-plan.md`（性能压测前置准入方案）。本报告独立成文，不依赖其他报告。

## 1. 结论

**准入结论：通过。** 方案规定的三条命令在 Windows 和 Linux 上全部达标：0 错误、0 警告，系统性套件 13/13，全工作区 55/55；重复运行 50 轮无偶发失败。方案允许进入下一阶段的性能压测。

方案之外我做了独立的黑盒探测和代码核查，发现 **2 个建议在压测前处理的中等风险问题**（都在 HTTP 层，无需认证即可触发），以及 4 个低风险事项。它们不影响本次准入判定，因为方案矩阵没有覆盖这两类场景。

| 编号 | 级别 | 问题 | 实测证据 |
|---|---|---|---|
| F1 | 中 | HTTP 请求头没有大小上限，单个连接可把进程内存推到预算之上 | 64 MB 预算的进程，一个 64 MB 的请求头让 RSS 涨到 74.7 MiB（Windows）/ 56.6 MiB（Linux） |
| F2 | 中 | 空闲连接可以占满工作线程池，期间新连接被拒 | 200 个不发数据的连接，新连接得到 503（Linux）或被重置（Windows），持续到对方关闭或 10 秒超时 |
| F3 | 低 | 请求体内存不受 `max_memory_bytes` 约束 | 上限 16 MB/请求 × 最多 64 个工作线程，理论峰值约 1 GiB |
| F4 | 低 | `admin/ttl` 接受客户端传的 `now_ms` | 代码核查，见第 8 节 |
| F5 | 低 | soak 在 Linux 16 MB 档的写入吞吐比上一轮低约 3 倍 | 1.7~1.9 M 对 5.2~7.9 M 点/秒，原因未定位 |
| F6 | 低 | 仓库里有一个未忽略的 `tmp/` 目录，内含测试机连接信息 | `git status` 显示为未跟踪，`git add -A` 会把它提交进去 |

## 2. 基线

| 项目 | Windows | Linux |
|---|---|---|
| 系统 | Windows 11 Home China 10.0.26300 | CentOS 7，内核 3.10.0-1160，glibc 2.17，GCC 4.8.5 |
| 硬件 | 本机 | Xeon Gold 6338，8 vCPU，31 GB，ext4（共享机器，负载约 1.5~1.7） |
| rustc / cargo | 1.100.1 / 1.100.1 | 1.100.1 / 1.100.1 |
| 提交 | `9c4c85d` + 未提交改动 | 同左 |
| 测试临时目录 | 默认 | `TMPDIR=/root/rexdb_tmp`（ext4 本地盘） |

代码规模：7 个 crate，源码 14,291 行；测试 55 个；外部依赖只有 `thiserror`、`crc32fast`、`lz4_flex`、`serde` 及其派生宏。

| crate | 源码行数 | 测试数 |
|---|---|---|
| `rexdb-common` | 516 | 2 |
| `rexdb-encoding` | 915 | 8 |
| `rexdb-file` | 1,796 | 2 |
| `rexdb-query` | 812 | 4 |
| `rexdb-schema` | 1,830 | 4 |
| `rexdb-server` | 3,071 | 9 + 13（集成套件） |
| `rexdb-storage` | 5,351 | 13 |

## 3. 准入项结果

| 方案要求 | Windows | Linux | 判定 |
|---|---|---|---|
| `cargo check --workspace --all-targets`：0 errors, 0 warnings | 退出码 0，0 / 0 | 退出码 0，0 / 0（强制全量，7 个 crate） | 通过 |
| `cargo test -p rexdb-server --test systematic_suite -- --nocapture`：13 组 | 13 / 13，3.89 s | 13 / 13，2.34 s | 通过 |
| `cargo test --workspace -- --nocapture`：55 项 | 55 / 55 | 55 / 55 | 通过 |

全量测试执行时加了 `--no-fail-fast`，保证某个测试二进制失败时其余 crate 仍会运行。13 组系统性用例的通过情况（两个平台一致）：

| 用例 | 模块 |
|---|---|
| `sys_01_path_escaping_and_schema_boundaries` | 路径转义与 Schema 边界 |
| `sys_02_type_inference_no_zero_padding_and_explicit_zero` | 类型推导、禁止补 0 |
| `sys_03_type_conflict_partial_isolation_and_replace_roundtrip` | 类型冲突隔离与替换 |
| `sys_04_time_semantics_ooo_overwrite_clock_skew_and_partitions` | 时间语义、乱序、分区 |
| `sys_05_query_engine_energy_semantics_and_illegal_sql` | 查询引擎与非法 SQL |
| `sys_06_delete_tombstones_and_ttl_anti_resurrection` | 删除、墓碑、TTL 防复活 |
| `sys_07_auth_rbac_rate_limit_and_http_protocol_hardening` | 鉴权、限流、HTTP 加固 |
| `sys_08_config_file_normal_and_illegal_cases` | 配置文件 |
| `sys_09_concurrent_mixed_rw_flush_compaction` | 并发混合读写 |
| `sys_10_wal_crash_recovery_truncated_tail_rxf_corruption_and_readonly` | WAL 断尾、`.rxf` 损坏、只读 |
| `sys_11_step1_flush_visibility_wal_safety_cross_partition_and_ttl_persist` | 刷盘可见性、跨分区、TTL 持久化 |
| `sys_12_step2_reader_cache_version_deferred_unlink_fast_last_and_keepalive` | 读缓存、延迟删文件、Keep-Alive |
| `sys_13_step3_rollup_boundary_dirty_bucket_query_mem_and_pbkdf2_auth` | Rollup 精确语义、查询内存、PBKDF2 |

## 4. 重复性

新套件里有多处依赖真实时间的并发用例，所以做了重复运行。

| 项目 | 平台 | 轮数 | 失败 |
|---|---|---|---|
| 全工作区 55 项 | Windows | 10 | 0 |
| 系统性套件 13 组 | Linux | 10 | 0 |
| 存储层并发写 + Group Commit | Linux | 10 | 0 |
| 存储层 WAL 断尾恢复 | Linux | 10 | 0 |
| 存储层三级内存背压 | Linux | 10 | 0 |

合计 50 轮，零失败，没有观察到 panic 或偶发超时。

**Group Commit 合并比例**（此前一直未能实测，本轮测试已改为严格断言并打印数据）：

| 平台 | 5 次结果 |
|---|---|
| Windows | 200 批 / 47~49 次 fsync，4.08~4.26x |
| Linux | 200 批 / 41~50 次 fsync，4.00~4.88x |

8 个并发写入线程下，fsync 次数约为批次数的四分之一，合并确实发生。

## 5. 基准复核

### 5.1 能源基准 `energy_bench`（50 设备 × 17,280 行 × 6 列 = 518.4 万点）

| 指标 | Windows（3 次） | Linux（3 次） |
|---|---|---|
| 写入吞吐 | 16.2~17.2 M 点/秒 | 10.9~16.1 M 点/秒 |
| 数据区 / 纯数据压缩比 | 2.31 MB / 19.29x | 同左 |
| Rollup 区 | 1.48 MB | 同左 |
| 总文件 / 总压缩比 | 3.80 MB / 11.72x | 同左 |
| 零解码 `LAST` | 0.000 ms | 0.000~0.001 ms |
| 50 设备 `1m` Rollup | 9.0~12.9 ms | 8.5~11.3 ms |
| 50 设备 `15m` Rollup | 0.59~0.60 ms | 0.63~0.82 ms |
| 峰值内存 | 7.5 MiB | 8.2~8.4 MiB |

压缩结果与此前所有轮次逐字节一致，`15m` 查询满足 < 5 ms。写入吞吐低于 `LINUX_TEST_PLAN.md` 里记录的 Windows 基线 22.83 M 点/秒，原因未定位。

### 5.2 边缘低内存 soak（100 设备 × 6 测点 × 3,600 点 = 216 万点）

| 预算 | 平台 | 峰值内存 | 写入吞吐 | 自动刷盘文件数 | Compaction |
|---|---|---|---|---|---|
| 16 MB（默认） | Windows | 13.2 MiB | 5.78 M 点/秒 | 9 | 9 → 1 |
| 16 MB | Linux | 8.6 MiB | **1.68~1.94 M 点/秒** | 9 | 9 → 1 |
| 64 MB | Windows | 30.2 MiB | 6.75 M 点/秒 | 3 | 3 → 1 |
| 64 MB | Linux | 24.8 MiB | 6.55~7.99 M 点/秒 | 3 | 3 → 1 |
| 4 MB | Windows | 14.4 MiB | 2.77 M 点/秒 | 33 | 33 → 1 |
| 4 MB | Linux | 9.3 MiB | 2.41~2.84 M 点/秒 | 33 | 33 → 1 |

内存没有回退，16 MB 和 64 MB 档的真实峰值都在预算内。

**F5：Linux 16 MB 档的吞吐下降。** 同一档位上一轮是 5.15~7.90 M 点/秒，本轮两次都是 1.7~1.9 M。变化点有两个：自动刷盘从 5 个文件变成 9 个（刷盘更频繁），以及测试机本身的 I/O 等待（Compaction 耗时在 370~1030 ms 之间波动，用户态 CPU 时间稳定在 0.5 秒）。我没有做对照实验区分这两个因素，建议进入压测阶段前先确认。

## 6. 独立探测：HTTP 层健壮性

方案第 7 模块覆盖了畸形请求行和非法认证头，但没有覆盖资源耗尽类场景。我用真实的 release 版 `rexdb-server` 进程（`--max-memory-mb 64`，未开启认证）做了 5 项探测，两个平台各跑一遍。

| 编号 | 场景 | Windows | Linux | 说明 |
|---|---|---|---|---|
| P1 | `Content-Length: 17000000`（超过 16 MB 上限） | 400 | 400 | 上限有效，服务正常 |
| P2 | 声明 5000 字节只发 10 字节 | 等待 10.0 s 后 400 | 等待 10.0 s 后 400 | 读超时有效，期间占住 1 个工作线程 |
| P3 | 单行请求头 64 MB，不含换行 | 接受全部 64 MB，进程内存 10.7 → **74.7 MiB**，9.4 s 后 400 | 接受全部 64 MB，1.6 → **56.6 MiB**，10.0 s 后 400 | **F1** |
| P4 | 打开 200 个连接但不发任何数据，再访问 `/health` | 新连接被**重置** | 新连接得到 **503** | **F2** |
| P5 | 以上之后服务进程 | 存活 | 存活 | 没有崩溃 |

P4 中关闭空闲连接后，`/health` 立即恢复 200。

### F1：请求头没有大小上限

`http.rs` 的 `read_http_request` 用 `read_line` 逐行读请求头，对单行长度和头的总数都没有限制；请求体则有 16 MB 上限。探测结果是一个连接在 10 秒超时之前能推多少内存，取决于带宽。请求头的读取发生在认证之前，所以开启 `auth` 也挡不住。

建议：给单行设上限（如 8 KB）、给头的总字节数设上限（如 64 KB），超限返回 431 或 400。

### F2：空闲连接占满线程池

工作线程数是 `clamp(max_connections, 4, 64)`，默认 64 个，另有容量为 128 的等待队列。一个连接建立后不发数据，会占住一个线程直到 `io_timeout_ms`（默认 10 秒）到期。64 个这样的连接就能让服务对所有人不可用；超过队列长度的连接被直接拒绝。这个过程可以反复进行，且不需要认证。

影响有界：对方断开或超时后自动恢复，进程不受影响。建议把“首字节等待”的超时调短（如 2 秒），与现有的 Keep-Alive 空闲超时（`min(io_timeout, 2000)`）保持一致。

### F3：请求体内存不在预算内

单个请求体上限 16 MB，这部分内存不走内存池。64 个工作线程同时处理大请求时，理论峰值约 1 GiB，与配置的 64 MB 预算无关。另外 `Content-Length` 解析失败时被当成 0 处理（`unwrap_or(0)`），请求体被静默丢弃而不是报错。这两点是代码核查，没有做实测。

## 7. 历史遗留项现状

| 事项 | 现状 |
|---|---|
| 并发测试的 fsync 断言不合并也能通过 | **已解决**：改为严格小于并打印比例，实测 4.0~4.9x |
| Linux 磁盘空间探测未实现 | 已解决（`statvfs`） |
| POSIX 父目录 `fsync` 缺失 | 已解决（`writer.rs`、`manifest.rs`） |
| 没有 `#[global_allocator]` 兜底 | 已解决（`TrackingAllocator`） |
| Compaction 内存不计入内存池 | 已解决（按设备申请配额，流式写出 Rollup） |
| 表模型 tag 顺序导致查询不到设备 | 已解决（`get_device` 规范化），并有 `sys_01` 覆盖 |
| `min_aligned_page_rows` 仍为 1024 | **未变**：15 分钟对齐切页在 5 秒采样下实际约 3 小时一页 |
| DataFusion 未接入 | **未变**，见第 9 节 |

## 8. 低风险事项说明

**F4：`admin/ttl` 接受 `now_ms`。** `server.rs` 的 `handle_admin_ttl` 从请求体读取 `now_ms`，未提供时才用服务器时间。传一个很远的时间戳会让全部数据立即被判为过期并回收。接口仅 Admin 可用。`sys_06` 覆盖了非法参数，但没有覆盖这个参数的风险本身。

**F6：`tmp/` 目录。** 里面有 `test_service.txt`（一台测试机的地址和密码）、`vmssh.py`、一个源码包和 Python 缓存。`.gitignore` 没有排除它，目前处于未跟踪状态。建议加入 `.gitignore`，或把凭据移出仓库目录。我没有读取或改动这个目录里的文件。

## 9. 里程碑范围对照（`ARCHITECTURE.md` 第 12、13 节）

按源码和依赖清单里的关键词检索（整词匹配）：

| 文档列出的能力 | 状态 |
|---|---|
| 列存格式 `.rxf`、能源 Rollup、时间对齐切页 | 已实现 |
| Delta + BitPack、ALP、RLE、字典编码 | 已实现 |
| Chimp128、FSST | 未实现（源码无相关内容） |
| WAL、MANIFEST、MemTable、Compaction、墓碑、TTL | 已实现 |
| 树 / 表双模型、设备模板、RBAC / ACL | 已实现 |
| HTTP、ILP、SQL 子集、限流、Web 控制台 | 已实现 |
| `repair`、用户管理 | 已实现（`rexdb-server repair` / `user` 子命令） |
| DataFusion 查询引擎 | 未实现（无 `datafusion`、`arrow`、`sqlparser` 依赖） |
| Arrow Flight SQL / gRPC | 未实现（无 `tonic`） |
| TLS / mTLS | 未实现（无 `rustls`，明文 TCP） |
| FST 索引、XorFilter、Arrow 桥接 | 未实现 |
| `object_store`、S3 / OSS 冷热分层、边云同步 | 未实现 |
| `.tsfile` / `.parquet` 导入导出 | 未实现 |
| `io_uring`、mimalloc / jemalloc | 未实现 |

## 10. 建议

进入性能压测之前：

1. 修 F1（请求头上限）和 F2（首字节超时），并各补一个测试用例。
2. 定位 F5：在同一台机器上对比“刷盘 5 次”和“刷盘 9 次”两种配置的吞吐，确认是代码变化还是环境噪声。
3. 把 `tmp/` 加入 `.gitignore`（F6）。

压测阶段需要留意：

4. F3：多客户端并发上传大请求体时，进程内存会远超 `max_memory_mb`，压测脚本要区分“引擎内存”和“HTTP 缓冲内存”。
5. F4：压测或运维脚本调用 `admin/ttl` 时不要传 `now_ms`。

## 11. 方法说明

- 所有测试和基准都在两个平台上各执行一遍；Linux 的编译检查是刷新全部源码时间戳后的强制全量检查。
- HTTP 探测脚本在本机临时目录和测试机的 `/root/http_probe.py`，探测用的是 127.0.0.1 上的临时端口 18667，`--max-memory-mb 64`，探测结束后数据目录已删除，server 进程已终止。
- Windows 的峰值内存用轮询进程 Working Set 的方式采集，Linux 用 `getrusage`（benchmark）和 `/proc/<pid>/status`（HTTP 探测）。
- 本轮没有改动任何项目代码。
- 测试机上留有本轮的 `/root/RexDB`、`/root/rexdb_tmp`、各阶段日志和辅助脚本（`measure.py`、`rss_timeline.py`、`http_probe.py`）。
