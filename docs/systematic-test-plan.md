# RexDB 系统性功能与异常测试方案（性能压测前置准入）

本文档定义 RexDB 在开展大规模性能压测与长稳浸泡测试（Multi-million Soak / Latency / Throughput Benchmark）之前必须全部通过的系统性功能、边界、非法输入、并发与容灾测试方案。

配套自动化集成测试套件位于：`crates/rexdb-server/tests/systematic_suite.rs`。

## 1. 测试目标与准入门槛

1. **正确性零缺陷**：覆盖正常业务路径、边界条件、非法/恶意输入、并发读写与异常恢复，确保引擎在任何非法输入下**不 panic、不产生脏数据、不破坏已持久化文件**。
2. **双平台一致**：在 Windows 11（MSVC）与 CentOS 7 Linux（glibc 2.17 / GCC 4.8.5）上均达到：
   - `cargo check --workspace --all-targets`：**0 errors, 0 warnings**
   - `cargo test --workspace -- --nocapture`：**100% PASS**（原有 42 项单元/集成测试 + 本套件 13 组系统性用例 = **55 项全绿**）
3. **性能测试准入条件**：本方案全部用例 100% 通过后，方可进入长稳压测与 P50/P99 吞吐延迟基准测试。

## 2. 测试矩阵（11 大模块）

| 模块 | 覆盖范围 | 对应自动化用例 | 重点验证目标 |
|---|---|---|---|
| M1 路径与 Schema 治理 | 正常命名、反引号转义、非法字符、TAG 排序、65,535 上限、动态加列 | `sys_01_path_escaping_and_schema_boundaries` | 非法路径拦截、TAG 乱序等价、重启 Schema 持久化 |
| M2 类型推导与禁止补 0 | 自动推导、显式类型、非法字面量、真实 `0.0` vs 稀疏缺失 | `sys_02_type_inference_no_zero_padding_and_explicit_zero` | 永不推导出 `Float32`；Flush/Compaction 后零补 0 |
| M3 类型冲突与替换模式 | 同批部分成功隔离、全错返回 400、`?replace_type=true` 往返替换 | `sys_03_type_conflict_partial_isolation_and_replace_roundtrip` | 合法字段不连带拒绝；旧类型数据物理清除且重启不复活 |
| M4 时间语义与乱序分区 | 顺序/乱序写入、同时间戳覆盖、时钟偏移拒绝、跨天分区 | `sys_04_time_semantics_ooo_overwrite_clock_skew_and_partitions` | Last-Write-Wins、Cross-Space 合并一致、未来时间戳拦截 |
| M5 查询引擎与能源语义 | `LAST`、96 点曲线 + `FILL`、`COUNTER_DELTA`、`INTEGRAL`、非法 SQL | `sys_05_query_engine_energy_semantics_and_illegal_sql` | 能源计算精度、表归零处理、非法/注入式 SQL 安全拒绝 |
| M6 删除、墓碑与多级 TTL | 范围删除、Compaction 物理清理、三级 TTL、单调水位防复活 | `sys_06_delete_tombstones_and_ttl_anti_resurrection` | 逻辑隐藏与物理清除一致、水位重启持久化、非法 TTL 参数拦截 |
| M7 鉴权、限流与 HTTP 安全 | Basic Auth、RBAC 租户隔离、控制台开关、429 限流、畸形请求 | `sys_07_auth_rbac_rate_limit_and_http_protocol_hardening` | 401/403/404/429/400 精准生效，无越权与崩溃 |
| M8 配置、并发与容灾恢复 | 配置文件正反用例、多线程并发读写刷盘合并、WAL 断尾恢复、`.rxf` 篡改、只读保护 | `sys_08_*` / `sys_09_*` / `sys_10_*` | 并发无竞争丢数、崩溃断尾安全截断、文件损坏检出、只读拒写 |
| M9 数据安全与一致性加固（Step 1） | `ImmutableMemTable` 无读空洞、按 `seq` 安全回收 WAL、跨午夜拆分、原子 `MANIFEST`、TTL 持久化 | `sys_11_step1_flush_visibility_wal_safety_cross_partition_and_ttl_persist` | 并发刷盘零读空洞、未刷盘 WAL 不误删、跨天精准分分区、TTL 策略重启恢复 |
| M10 并发读缓存与长连接（Step 2） | `pread` 共享 `ReaderCache`、`Arc<Version>` 延迟删文件、`LAST` 水位线 $O(1)$、HTTP Keep-Alive | `sys_12_step2_reader_cache_version_deferred_unlink_fast_last_and_keepalive` | 并发读与 Compaction 删文件无冲突、有 TTL 水位线仍亚毫秒 `LAST`、单 TCP 复用多请求 |
| M11 精确 Rollup、查询内存与 PBKDF2（Step 3） | Rollup 边界截断与脏桶去重、`QueryExecutionPool` 硬限、随机盐 PBKDF2-HMAC-SHA256 与会话即时吊销 | `sys_13_step3_rollup_boundary_dirty_bucket_query_mem_and_pbkdf2_auth` | 桶内部分查询/跨文件覆写不重复计数、超限明细查询被拒、禁用用户旧会话立即失效 |

## 3. 分模块详细测试用例清单

### 模块 1：路径、标识符转义与 Schema 治理（`sys_01`）

**正常操作**
- 推荐裸字符 `[A-Za-z0-9_]` 路径（如 `root.test01.inv_01`）与测点（如 `power_kw`）正常注册与写入。
- 含特殊字符（`@`、`-`、`.`、空格）路径段与测点名用反引号转义（如 ``root.test01.`rt@1` ``、``root.`site-a`.`rt.1@b` ``、`` `temp@1` ``）正常注册、写入、查询。
- Table 模型 ILP 写入 `pv_plant,station=st01,inv=inv01` 与 `pv_plant,inv=inv01,station=st01` 映射到同一设备，且按**输入顺序**和**字典序**查询均返回 200。
- 单模板默认列上限为 `65_535`（`SchemaConfig::default().max_columns_per_template == 65_535`）。
- 设备已注册后，后续写入携带新测点名时自动触发 `add_columns` 动态追加列，并持久化到 `schema.wal`，重启后完整恢复。

**非法与边界操作**
- 未转义非法字符路径（`root.test01.rt@1`、`root.test01.inv-1`、`root.test01.a b`）必须拒绝。
- 畸形反引号（未闭合 ``root.test01.`rt@1``、空反引号 ``root.test01.`` ``、段为空 `root..inv01`）必须拒绝。
- 未转义非法列名（`temp@1=12.5`）必须拒绝。
- 查询含未知 TAG（`tbl::pv_plant/line=x/inv=inv01`）或缺失 TAG（`tbl::pv_plant/station=st01`）的路径必须返回 400 未注册。
- 超出 `max_columns_per_template` 上限（例如配置 `max_columns_per_template = 3` 追加第 4 列）必须返回 `InvalidArgument` 错误。

### 模块 2：类型推导、显式类型与全链路禁止补 0（`sys_02`）

**正常操作**
- 自动推导规则：裸整数 `10` 与裸浮点数 `20.5` 均推导为 `Float64`（永不推导为 `Float32`）；双引号字面量 `"running ok"`（含空格与转义引号 `\"`）推导为 `String`。
- 显式类型规则：`123i` → `Int64`；`true` / `false` → `Boolean`。
- 真实 `0.0` 值语义保留：显式写入 `power_kw=0` / `power_kw=0.0` 必须准确落盘并可读出 `0.0`。
- 稀疏测点严格不补 0：同一设备在 `t1` 只写 `a=0.0`、`t2` 写 `a=1.5,b=10.0`、`t3` 只写 `b=20.0`，历经 MemTable → Flush → 二次写入 → Flush → Compaction 全链路后：
  - 列 `a` 仅含 `[t1, t2]`，值为 `[0.0, 1.5]`（绝不在 `t3` 出现补零）；
  - 列 `b` 仅含 `[t2, t3]`，值为 `[10.0, 20.0]`（绝不在 `t1` 出现补零）。

**非法与边界操作**
- 非有限浮点（`NaN`、`inf`、`-inf`）必须拒绝。
- 未闭合字符串（`msg="unterminated`）、无引号非布尔非数字裸文本（`msg=hello`）、空字段值（`a=`）、缺少时间戳必须拒绝。

### 模块 3：类型冲突隔离与 `?replace_type=true` 替换模式（`sys_03`）

**正常与异常组合操作**
- **部分成功隔离（默认 `replace_type=false`）**：同一 HTTP 批次混合以下 4 类行：
  1. 合法行（全部字段类型匹配）；
  2. 部分合法行（同一行中字段 A 类型冲突，字段 B 类型匹配且含新动态列 C）；
  3. 路径非法行（未转义 `@`）；
  4. 值非法行（`NaN`）。
  - 预期：返回 `200 OK`，`written_points` 精确计入所有含至少一个合法字段的行，合法字段与新列完整落盘，`rejected` 数组精确列出每一条被拒项（含行号与错误原因）。
- **全批次非法**：批次内所有行均解析失败或全部字段类型冲突时，返回 `400 Bad Request` 且 `written_points == 0`。
- **底层 Rust API 强类型校验**：`RexEngine::write_batch` 传入错误 `ColumnData` 类型或时间戳/列长度不一致时，前置返回 `SchemaMismatch` / `InvalidArgument`，不 panic、不污染 WAL/MemTable。
- **可选替换模式（`?replace_type=true`）**：
  - 将已有 `.rxf` 历史数据 + MemTable 数据的 `Float64` 列替换为 `String`：旧 `Float64` 数据必须彻底删除，查询仅返回新 `String` 值。
  - 再执行一次往返替换 `String -> Float64`，并重启实例验证 WAL 回放与 `.rxf` 读取均不会复活任何旧类型数据。

### 模块 4：时间语义、乱序合并、覆盖与时钟偏移（`sys_04`）

**正常操作**
- 顺序写入（Seq）+ 乱序写入（Unseq）触发 Cross-Space Compaction，合并后结果严格按时间戳升序。
- 相同时间戳重复写入遵循 Last-Write-Wins（分别验证 MemTable 内覆盖与跨 `.rxf` 文件覆盖）。
- 跨多天时间戳写入自动路由至多个时间分区目录（`p_<partition_id>`），跨分区范围查询无缝拼接。
- 空时间窗口查询返回空结果（不报错）。

**非法操作**
- 超过 `ClockSkewConfig::max_future_ms` 的远未来时间戳必须被 `write_batch` 拒绝，且不污染已存数据。

### 模块 5：查询引擎、能源计算语义与非法 SQL（`sys_05`）

**正常操作**
- `SELECT LAST(col) FROM dev` 返回最新时间戳与值。
- `15m` 96 点曲线查询配合 `FILL(PREVIOUS)`、`FILL(LINEAR)`、`FILL(NULL)` 行为符合预期。
- `COUNTER_DELTA` 正确计算累计电度增量，并在电表清零/翻转（后值 < 前值）时按重置逻辑正确处理而非产出负增量。
- `INTEGRAL` 功率积分计算结果在预期误差范围内。

**非法操作**
- 空 SQL、缺少 `FROM` 子句、目标设备未注册、目标测点不存在、未知函数名、包含多余分号或伪造注入语句（如 `SELECT LAST(power_kw) FROM root.st01.inv01; DROP TABLE users`）均返回 `400 Bad Request`，不崩溃、不影响现有数据。

### 模块 6：逻辑删除、墓碑清理与多级 TTL 防复活（`sys_06`）

**正常操作**
- `DELETE FROM dev WHERE time >= t1 AND time <= t2` 立即在查询中隐藏该区间数据；执行 `POST /api/v1/admin/compact` 后物理剔除。
- 三级 TTL 优先级验证（`Device > Table > Global`）与 `POST /api/v1/admin/ttl` 立即回收（`reclaim=true`）。
- 单调 `expired_watermark` 持久化到 `MANIFEST`：重启后向 `<= watermark` 的历史时间写入必须被拒绝（防数据复活）。

**非法操作**
- `/api/v1/admin/ttl` 传入非法整数（`global_ttl_ms=abc`）、未知参数（`foo=bar`）、未注册设备（`device=root.none.x`）、无 `=` 号的畸形行均返回 `400 Bad Request`。

### 模块 7：认证鉴权、租户限流与 HTTP 协议加固（`sys_07`）

**正常与非法操作**
- 开启 `auth_enabled = true`：
  - 无 `Authorization` 头 → `401 Unauthorized`；
  - 密码错误 → `401 Unauthorized`；
  - 畸形 Base64 头（`Basic !!!not_base64!!!`）→ `401 Unauthorized`；
  - `GET /health` 始终可访问（200）。
- RBAC 租户前缀隔离：
  - 仅拥有 `root.tenantA` 读写权限的用户访问 `root.tenantB` 写入/查询/删除 → `403 Forbidden`；
  - 普通租户调用 `/api/v1/metrics`、`/api/v1/schema`、`/api/v1/files`、`/api/v1/admin/*` → `403 Forbidden`；
  - Admin 角色可正常访问全部管理与观测接口（200）。
- Web 控制台默认关闭：`GET /`、`/console`、`/index.html` 返回 `404 Not Found`。
- 多租户限流：租户 A 超速触发 `429 Too Many Requests` 时，租户 B 仍可正常返回 `200 OK`。
- HTTP 协议健壮性：未知路由返回 `404`；畸形请求行返回 `400` 且服务进程不退出、后续合法请求仍正常响应。

### 模块 8：配置解析、并发读写与异常容灾恢复（`sys_08` / `sys_09` / `sys_10`）

- **配置解析（`sys_08`）**：覆盖完整合法配置（含 `#`/`;` 注释、引号）与非法配置（未知键、非法数字、非法布尔、缺 `=`）。
- **并发混合压力（`sys_09`）**：4 个并发 HTTP 写入线程 + 2 个并发查询线程 + 后台 Flush/Compaction 线程同时运行，校验零 panic、零写入丢失、合并后数据完全一致。
- **容灾与损坏检出（`sys_10`）**：
  - 未 Flush 的 MemTable 数据重启后通过 WAL 完整回放恢复；
  - 模拟 `kill -9` 造成的 WAL 尾部半截/损坏字节：向最新 `wal_*.log` 尾部追加残缺垃圾字节后重启，引擎安全截断损坏尾部并完整恢复此前已提交的批次；
  - 模拟磁盘静默比特翻转：篡改 `.rxf` 文件内容后调用 `POST /api/v1/admin/verify`，精确报告 `status: "corrupted"` 与受损文件路径；
  - 模拟磁盘满只读保护（`DiskMode::ReadOnly`）：写入返回拒绝错误，但已有数据查询依然可用。

### 模块 9：数据安全与崩溃一致性加固（`sys_11`，Step 1 验收）

- **跨午夜精准分分区**：单批写入包含 `UTC+8 23:59` 与次日 `00:01` 两个时间点，Flush 后必须自动拆分生成 2 个属于不同 `partition_id` 的 `.rxf` 文件。
- **TTL 策略持久化**：通过 `set_global_ttl` / `set_table_ttl` / `set_device_ttl` 配置三级 TTL 后写入原子 `MANIFEST`，重启实例后 `ttl_policy_snapshot()` 完整恢复。
- **并发读写 + Flush 无可见性空洞与 WAL 不丢数**：3 个并发写线程 + 1 个高频 Flush 线程 + 1 个并发读线程同时运行：
  - 并发读观测到的总点数必须**单调不减**（验证 `ImmutableMemTable` 消除 Flush 期间的读空洞）；
  - 不做最终 Flush 直接模拟退出并重启，验证流式 WAL 重放 + 按 `flushed_wal_seq` 精准清理策略下 **122/122 条数据零丢失**。

### 模块 10：并发读缓存、延迟删文件与 HTTP 长连接（`sys_12`，Step 2 验收）

- **`pread` `ReaderCache` + `Arc<Version>` 延迟删文件**：多 `.rxf` 文件场景下，3 个并发读线程与 1 个后台 Compaction 线程同时执行，验证读线程全程 0 报错（无 Linux `ENOENT` / Windows 句柄占用冲突）且 Compaction 后旧文件自动安全清理。
- **TTL 水位线下的 $O(1)$ `LAST` 查询**：触发 TTL 回收推进 `expired_watermark` 后，调用 `query_last` 仍直接命中缓存/统计摘要返回最新有效点，不退化为全表扫描。
- **固定线程池 + HTTP/1.1 Keep-Alive**：在单条持久化 TCP 连接上连续发送 3 次 HTTP 请求（前 2 次带 `Connection: keep-alive`，末次带 `Connection: close`），服务端均正常返回 `200 OK` 与 `Connection: keep-alive` 响应头，无提前断连。

### 模块 11：Rollup 精确语义、查询内存硬控与 PBKDF2 鉴权（`sys_13`，Step 3 验收）

- **Rollup 脏桶去重与边界精确截断**：同一 `1m` 桶内跨两个 `.rxf` 文件与 MemTable 发生同时间戳覆写时，全桶查询必须精确去重（`count` 与 `sum` 不重复计数）；查询窗口 `[start_ts, end_ts]` 落在桶内部边界时，必须精确剔除桶内范围外的点。
- **`QueryExecutionPool` 硬内存限制**：在 `32 KB` 全局内存预算（`QueryExecutionPool ≈ 9.8 KB`）下，超大跨度原始明细 `query_range` 必须被拒绝（`MemoryLimitExceeded`），而预算内小窗口查询正常成功。
- **随机盐 PBKDF2-HMAC-SHA256 与即时会话吊销**：校验 `auth.wal` 落盘格式为 `pbkdf2_sha256$` 随机盐（无旧版固定盐 `rex_salt_`），且禁用用户后，已签发的 `AuthSession` 立即被 `authorize` 拒绝。

## 4. 执行方式

```powershell
# 1. 全量编译检查（要求 0 errors, 0 warnings）
cargo check --workspace --all-targets

# 2. 单独运行本系统性测试套件（13 组用例）
cargo test -p rexdb-server --test systematic_suite -- --nocapture

# 3. 运行全工作区测试（原有 42 项 + 本套件 13 项 = 55 项）
cargo test --workspace -- --nocapture
```

## 5. 通过后的下一阶段：性能压测计划

本方案 55/55 在 Windows + Linux 双平台全绿后，进入正式性能测试：
1. **高吞吐写入与 P50/P99 延迟基准**：单机多设备批量 ILP / Rust API 写入吞吐（points/s）与延迟分布。
2. **边缘低内存长稳浸泡（16 MB / 64 MB / 128 MB 档）**：千万级数据点、多轮 Flush + Compaction + TTL 回收，持续采集 RSS、堆峰值与磁盘空间收敛曲线。
3. **能源查询延迟基准**：冷热态 `LAST`、`15m` 96 点曲线、`COUNTER_DELTA`、`INTEGRAL` 与高并发混合读写 P50/P99 延迟。
