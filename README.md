# RexDB

RexDB 是一个面向边缘计算与工业物联网 / 新能源场景的**原生 Rust、零 JVM、极简依赖**嵌入式及独立服务化时序数据库。

核心设计目标是在受限边缘硬件（16 MB–256 MB 内存预算、ARM64 / x86_64 Linux 静态二进制）上提供稳定的高吞吐写入、低延迟能源曲线查询与工业级数据可靠性。

## 核心特性

- **极简依赖与单二进制部署**：整个工作区仅依赖 4 个基础外部 crate（`thiserror`、`crc32fast`、`lz4_flex`、`serde`），零重型异步或查询框架，可静态编译为极小 `musl` 单二进制（兼容 Alpine / CentOS 7 等旧内核环境）。
- **硬内存预算与三档背压水位**：内置 `TrackingAllocator` 与分池内存预算（`WriteBuffer` / `MetaAndIndex` / `QueryExecution` / `Compaction`），按 `Warning75` → `Throttle90` → `CircuitBreak95` 自动触发异步刷盘（`rexdb-flusher`）与读熔断保护，防止边缘节点 OOM。
- **列式 `.rxf` 文件与原生多粒度 Rollup**：支持列式压缩（LZ4）与内嵌 `1m / 5m / 15m (96 点曲线) / 1h` 预聚合统计区，加速能源曲线聚合、`LAST`、`COUNTER_DELTA`（电表反转感知）与 `INTEGRAL`（梯形积分 kWh）查询。
- **双模型与严格数据语义**：同时支持树模型（如 ``root.test01.`rt@1` ``，特殊字符使用反引号转义）与表模型（Tag 顺序无关归一化）；单模板支持最高 65,535 列与动态追加列；**严格禁止缺省补 0**；首次写入自动推导仅产生 `Float64` / `String`（显式支持 `Int64` / `Bool`），批次内单行类型冲突按行隔离拒绝，支持 `?replace_type=true` 原子替换列类型。
- **三级 TTL 防复活与安全治理**：支持全文件零 I/O 删除、跨边界文件重写及持久化 `expired_watermark` 防历史数据复活；内置 PBKDF2-HMAC-SHA256 认证、路径/表/租户 Tag 级 RBAC/ACL、按租户限流，Web Console 默认关闭（通过 `--console` 按需开启）。

## 5 分钟快速启动

### 1. 源码构建

```bash
cargo build --release -p rexdb-server
# 产物位于 ./target/release/rexdb-server (Windows 为 rexdb-server.exe)
```

### 2. 启动服务（默认端口 `6655`）

```bash
# 直接使用默认参数启动（监听 127.0.0.1:6655，数据目录 ./rexdb_data，内存上限 256 MB）
./target/release/rexdb-server

# 或通过配置文件启动（CLI 参数优先级高于配置文件）
./target/release/rexdb-server --config rexdb.conf.example
```

健康检查：

```bash
curl -s 127.0.0.1:6655/health
```

### 3. 创建管理员与读写用户（启用 `--auth` 时）

```bash
# 创建管理员角色并授予全局 Admin 权限
./target/release/rexdb-server user --data-dir ./rexdb_data create-role superadmin
./target/release/rexdb-server user --data-dir ./rexdb_data grant superadmin admin global
./target/release/rexdb-server user --data-dir ./rexdb_data create-user admin 'StrongPass123!'
./target/release/rexdb-server user --data-dir ./rexdb_data grant-role admin superadmin

# 创建按路径前缀隔离的读写角色与业务账号
./target/release/rexdb-server user --data-dir ./rexdb_data create-role plant_rw
./target/release/rexdb-server user --data-dir ./rexdb_data grant plant_rw read path:root.plant01
./target/release/rexdb-server user --data-dir ./rexdb_data grant plant_rw write path:root.plant01
./target/release/rexdb-server user --data-dir ./rexdb_data create-user operator 'OpPass123!'
./target/release/rexdb-server user --data-dir ./rexdb_data grant-role operator plant_rw

# 开启鉴权启动
./target/release/rexdb-server --data-dir ./rexdb_data --bind 0.0.0.0:6655 --auth
```

### 4. ILP 批量写入与 SQL / LAST 查询

```bash
# 批量写入（支持树模型反引号转义路径；开启 --auth 时附加 -u operator:OpPass123!）
curl -s -X POST 127.0.0.1:6655/api/v1/write/ilp \
  --data-binary $'root.plant01.`inv@01` power_kw=125.6,status="RUN" 1765814400000\nroot.plant01.`inv@01` power_kw=132.4 1765814460000\n'

# 查询最新值（LAST）
curl -s -X POST 127.0.0.1:6655/api/v1/query \
  -d 'SELECT LAST(power_kw) FROM root.plant01.`inv@01`'

# 查询 15 分钟均值曲线（支持 FILL(LINEAR|PREVIOUS|ZERO|NONE)）
curl -s -X POST 127.0.0.1:6655/api/v1/query \
  -d 'SELECT AVG(power_kw) FROM root.plant01.`inv@01` WHERE time >= 1765814400000 AND time <= 1765821600000 GROUP BY TIME(15m) FILL(LINEAR)'

# 查询积分电量（kWh）
curl -s -X POST 127.0.0.1:6655/api/v1/query \
  -d 'SELECT INTEGRAL(power_kw) FROM root.plant01.`inv@01` WHERE time >= 1765814400000 AND time <= 1765821600000'
```

### 5. 常用运维接口与离线校验

```bash
# 运行指标 / Schema / 活跃 .rxf 文件列表
curl -s 127.0.0.1:6655/api/v1/metrics
curl -s 127.0.0.1:6655/api/v1/schema
curl -s 127.0.0.1:6655/api/v1/files

# 手动触发刷盘、合并、校验或 TTL 回收（开启 --auth 时需 Admin 权限）
curl -s -X POST 127.0.0.1:6655/api/v1/admin/flush
curl -s -X POST 127.0.0.1:6655/api/v1/admin/compact
curl -s -X POST 127.0.0.1:6655/api/v1/admin/verify
curl -s -X POST "127.0.0.1:6655/api/v1/admin/ttl?global_ttl_ms=2592000000&reclaim=true"

# 离线完整性校验（检查 WAL、MANIFEST、auth.wal 与所有 .rxf CRC32）
./target/release/rexdb-server repair --data-dir ./rexdb_data
```

## 核心配置与内存预算建议

配置文件采用零依赖 `key = value` 格式（参见 `rexdb.conf.example`），优先级为：`CLI 参数 > 配置文件 (--config) > 环境变量 (REXDB_CONSOLE) > 内置默认值`。

| 硬件档位 | `--max-memory-mb` 推荐 | `compact_interval_secs` | `ttl_reclaim_interval_secs` | 适用场景 |
|---|---|---|---|---|
| 极简边缘网关（64–128 MB RAM） | `16`–`32` | `60` | `300` | 单站几十台设备，严控 RSS（16 MB 预算实测 RSS ~8.4 MiB） |
| 标准工控机（256–512 MB RAM） | `64`–`128` | `60` | `600` | 中小型场站，数千测点持续采集与本地 15m 曲线查询 |
| 场站边缘服务器（1 GB+ RAM） | `256`（默认） | `30`–`60` | `600` | 多场站汇聚、并发 HTTP Keep-Alive 写入与混合分析查询 |

关键参数说明：

- `bind` / `--bind`：监听地址，默认 `127.0.0.1:6655`；容器或跨机访问时设为 `0.0.0.0:6655`。
- `auth` / `--auth`：生产环境建议设为 `true`，配合 `rexdb-server user` 子命令配置租户最小权限。
- `console` / `--console`：内置 Web Console 默认关闭（`false`），开启后可在 `GET /` 查看节点状态。
- `max_rps_per_tenant` / `--max-rps-per-tenant`：按认证租户隔离的每秒请求上限，超限返回 HTTP `429`。
- `global_ttl_ms` / `--global-ttl-ms`：全局数据保留时长（毫秒，例如 30 天 = `2592000000`），配合 `ttl_reclaim_interval_secs` 定期回收。

## 部署打包产物（`deploy/`）

- `deploy/Dockerfile`：多阶段 `musl` 静态构建镜像（基于 `scratch` 运行时，暴露 `6655` 端口，数据卷 `/var/lib/rexdb`）。
- `deploy/rexdb.service`：生产级 `systemd` 服务模板（非 root `rexdb` 用户、`LimitNOFILE`、`MemoryMax` 联动、`SIGTERM` 优雅停机）。
- `deploy/build-linux-musl.sh`：一键静态构建脚本，支持 `x86_64-unknown-linux-musl` 与 `aarch64-unknown-linux-musl`，自动输出二进制与 `.sha256` 校验文件。

## 基准测试参考

详细压测方案见 `docs/PERF_TEST_PLAN.md`，最新第 5 轮性能回归实测报告见 `reports/2026-12-17-perf-retest-round5-report.md`（测试环境为共享 Linux 主机，256 MB 内存预算，测试后宿主机 `loadavg` 达 `7.48`）：

| 基准场景 | 实测核心指标 | 数据完整性 / 内存表现 |
|---|---|---|
| B2 HTTP Keep-Alive 写入（480 万点/轮，5 轮中位） | **1,582,993 点/秒**，P50 `3.28 ms` / P95 `7.44 ms` / P99 **`30.15 ms`** | 0 errors / 0 rejected，VmHWM `109–116 MiB` |
| B4 混合读写（120s，6 写 + 4 读 + 15s 周期 Compaction） | 写 **356,451 点/秒**（P99 `93.53 ms`），读 **2,697 QPS**（P99 **`7.65 ms`**） | 0 errors / 0 rejected，`active_files=11`，VmHWM `183.4 MiB` |
| 16 MB 极低内存长稳浸泡（`edge_memory_soak`） | 持续刷盘与 Compaction 零 OOM | Linux RSS 稳定 `8.2–8.4 MiB` |

在独立无噪声测试机上可直接复用压测入口复测：

```bash
python3 scripts/perf_http_bench.py --help
```

## 文档索引

- 架构设计：`docs/ARCHITECTURE.md`
- 系统性功能与非法操作测试方案：`docs/systematic-test-plan.md`
- 性能基准测试方案：`docs/PERF_TEST_PLAN.md`
- 下一阶段工程演进计划：`docs/NEXT_PHASE_PLAN.md`
