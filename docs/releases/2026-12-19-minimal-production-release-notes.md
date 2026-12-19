# RexDB 最小生产版本发布说明（2026-12-19）

本轮收口基线：生产加固第一轮（H1~H10）、`#F0-1`、任务 H 读路径优化（`feat/read-path-f1-f6` @ `87de9ef`）及其复测报告均已合入 `master`（合入序列至 `5598567`，文档收口提交紧随其后）。发布 tag 待主人确认后另行打标。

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

1. **Docker 相关两项暂 SKIP**：Docker 部署冒烟（F5）与 Docker 边缘浸泡（E4/D6）因测试机 Docker 镜像源不可达未执行；需配置可用镜像源后补跑。
2. **极限内存盘尾部延迟**：6 写 4 读且 4 核满载的 shm 极限场景 AGG P99 为 `21.79ms`（真实盘生产主场景已达标：`9.45ms` < `15ms`）；该场景下后台 `rexdb-compact` 单核峰值可达 100%。如需进一步压低极限尾部延迟，可评估 F7（Compaction 限速）立项。
3. **故障注入覆盖不足**：H9 的 Compaction 失败日志分支未被真实磁盘故障触发（仅单测覆盖）；H10 请求计数缺少真实连接断开的集成测试。
4. **`user` CLI 能力边界**：未暴露用户禁用/启用子命令；无 `--no-auth` 开关（鉴权关闭需改配置文件并重启）。
5. **systemd 版本要求**：`deploy/rexdb.service` 的 `MemoryHigh`/`MemoryMax` 需 systemd ≥ 231，`ReadWritePaths` 与 `ProtectSystem` 加固建议 ≥ 240；CentOS 7（systemd 219）下 `systemd-analyze verify` 提示 Unknown lvalue 且指令被忽略，不影响正常运行与优雅停机。
6. **查询语义边界**：`SELECT LAST(col)` 忽略 `WHERE` 子句（恒返回序列最新点，按时间取数请用 `GROUP BY TIME` 曲线查询）；`GROUP BY TIME(...)` 当前支持 `1m`/`5m`/`15m`/`1h` 四档窗口。

## 4. 待主人确认项

1. 测试机密码轮换（测试环境账号口令是否轮换、何时执行）。
2. `scripts/setup_ocu_gemini.ps1` 去留（当前保持未跟踪）。
3. 是否打发布 tag（本轮**未打任何 tag**，待主人确认后执行）。
