# RexDB v0.1.0 最小生产版本发布说明（2026-12-19）

本轮发布版本：**`v0.1.0`**。生产加固第一轮（H1~H10）、`#F0-1`、任务 H 读路径优化（`feat/read-path-f1-f6` @ `87de9ef`）及其复测报告均已合入 `master`，经主人确认正式发布 `v0.1.0`。

## 1. 本轮交付基线与核心变更

- **生产加固第一轮（H1~H10）**：`user` CLI 与鉴权（H1/H2/H3/H4/H5/H6）、曲线查询 `sum`/`first`/`last` 字段补齐（H7）、根 `Cargo.toml` 声明 `rust-version`（H8）、后台 Compaction 失败可见（日志 + `compaction_*` 指标，H9）、`/api/v1/metrics` 按路由拆分的 `requests_total` / `requests_failed_total`（H10）。README、`rexdb.conf.example`、`deploy/` 模板与实际行为同步。
- **#F0-1 Compaction 读 ENOENT 根治**：`.rxf` 文件生命周期改为每文件 `Arc<FileGuard>` 引用计数（PinnedReader 先关 OS 句柄、后 unlink；retired 文件不回填 ReaderCache；`PendingUnlinks` 兜底重试），多版本链在读快照 pin 住期间文件绝不提前删除；真实 I/O/CRC/格式错误不再被吞，`map_engine_error` 将其映射为 HTTP 500/503（客户端错误保持 400，与 H10 失败统计口径一致）。
- **任务 H 读路径优化**：F1 相邻脏桶合并扫描（`MAX_DIRTY_SPAN_BUCKETS=64` 与按内存预算的点数上限双重约束，`MemoryLimitExceeded` 二分回退，与逐桶扫描 bit-for-bit 等价）；F6 按大小分层 Compaction（连续后缀选择 + 50% size-ratio 阈值，保护大文件、写放大 ≤3x，杜绝旧值复活）；后台 Compaction 线程命名 `rexdb-compact`（≤15 字节）；`POST /api/v1/admin/compact` 走全分区 `compact_full()`，与后台分层 `compact()` 语义分离。
- **干净机准入与部署冒烟（任务 F）**：环境勘察（17 项采集）、流水线自检、kill -9 恢复（release 与 musl 双构建）、部署冒烟通过。
- **性能基准与归因（任务 G + H）**：B2/B4/B3 全量基准、E1/E2/E5 系列归因试验与 `--mode ab-bins` A/B 对照复测，原始数据全量入库 `reports/perf-data/`。

## 2. 验收基线

- 单元/集成测试：Windows **96/96** 通过（`cargo test --workspace`，0 warnings）；干净 Linux 机 **99/99** 通过。
- 优雅停机：release 构建 `graceful_shutdown` 集成测试 **3/3**，`SIGTERM` 189ms 内退出码 0，二次信号立即退出。
- 崩溃恢复：release 与 musl 构建各 `kill -9` 实跑，**零丢数**恢复（WAL 重放）。
- 全量压测：B2/B4 及 A/B 对照全部轮次**零丢数、零读失败、零 fd 泄漏**。
- 磁盘格式（`.rxf`/MANIFEST/WAL）、TTL 语义、默认端口 `6655` 本轮零变更，升级无数据迁移。

## 3. 已知问题与边界清单

1. **Docker 相关两项：已闭环（2026-12-20 补测 PASS）**：先期因测试机 Docker 镜像源不可达暂 SKIP 的 Docker 部署冒烟（F5）与 Docker 边缘浸泡（E4/D6），已于 2026-12-20 导入离线 `rust:1.100-alpine` 镜像后在 `v0.1.0` 基线（`211bee5`）补测完成：F5（镜像 1.85MB、50s 全量构建、命名卷重启 9/9 快照逐字节一致、256m/60s 持续写入零报错）与 E4/D6（180s 浸泡零报错、RSS 受控于 64MB 水位、零 OOM）**全部 PASS**，详见 `reports/2026-12-20-docker-f5-e4-closure-report.md`。
2. **极限内存盘尾部延迟**：6 写 4 读且 4 核满载的 shm 极限场景 AGG P99 为 `21.79ms`（真实盘生产主场景已达标：`9.45ms` < `15ms`）；该场景下后台 `rexdb-compact` 单核峰值可达 100%。如需进一步压低极限尾部延迟，可评估 F7（Compaction 限速）立项。
3. **故障注入覆盖不足**：H9 的 Compaction 失败日志分支未被真实磁盘故障触发（仅单测覆盖）；H10 请求计数缺少真实连接断开的集成测试。
4. **`user` CLI 能力边界**：未暴露用户禁用/启用子命令；无 `--no-auth` 开关（鉴权关闭需改配置文件并重启）。
5. **systemd 版本要求**：`deploy/rexdb.service` 的 `MemoryHigh`/`MemoryMax` 需 systemd ≥ 231，`ReadWritePaths` 与 `ProtectSystem` 加固建议 ≥ 240；CentOS 7（systemd 219）下 `systemd-analyze verify` 提示 Unknown lvalue 且指令被忽略，不影响正常运行与优雅停机。
6. **查询语义边界**：`SELECT LAST(col)` 忽略 `WHERE` 子句（恒返回序列最新点，按时间取数请用 `GROUP BY TIME` 曲线查询）；`GROUP BY TIME(...)` 当前支持 `1m`/`5m`/`15m`/`1h` 四档窗口。

## 4. 发布决议与环境说明（2026-12-19 主人确认）

1. **正式发布 `v0.1.0`**：已按主人确认在 `master` 打附注标签 `v0.1.0`。
2. **接受 Docker 暂 SKIP**：测试机 Docker 镜像源不可达导致 F5/E4 跳过，由主人择机补齐环境缺项后再补跑。
3. **环境清理与测试机规范**：已清理本地未跟踪脚本 `scripts/setup_ocu_gemini.ps1` 及远程测试机历史残留文件；未来测试机文件统一在 `/home/tests/<project>`（本项目 `/home/tests/RexDB`）下管理，详见 `docs/specs/test-machine-conventions.md`。
4. **安全提示**：测试机 `root` 密码由主人择机轮换。
