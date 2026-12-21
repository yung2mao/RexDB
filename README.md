# RexDB

RexDB 是一个面向边缘计算与工业物联网 / 新能源场景的**原生 Rust、零 JVM、极简依赖**嵌入式及独立服务化时序数据库。

核心设计目标是在受限边缘硬件（16 MB–256 MB 内存预算、ARM64 / x86_64 Linux 静态二进制）上提供稳定的高吞吐写入、低延迟能源曲线查询与工业级数据可靠性。

## 核心特性

- **极简依赖与单二进制部署**：整个工作区仅依赖 4 个基础外部 crate（`thiserror`、`crc32fast`、`lz4_flex`、`serde`），零重型异步或查询框架，可静态编译为极小 `musl` 单二进制（兼容 Alpine / CentOS 7 等旧内核环境）。
- **硬内存预算与三档背压水位**：内置 `TrackingAllocator` 与分池内存预算（`WriteBuffer` / `MetaAndIndex` / `QueryExecution` / `Compaction`），按 `Warning75` → `Throttle90` → `CircuitBreak95` 自动触发异步刷盘（`rexdb-flusher`）与读熔断保护，防止边缘节点 OOM。
- **列式 `.rxf` 文件与原生多粒度 Rollup**：支持列式压缩（LZ4）与内嵌 `1m / 5m / 15m (96 点曲线) / 1h` 预聚合统计区，加速能源曲线聚合、`LAST`、`COUNTER_DELTA`（电表反转感知）与 `INTEGRAL`（梯形积分 kWh）查询。
- **双模型与严格数据语义**：同时支持树模型（如 ``root.test01.`rt@1` ``，特殊字符使用反引号转义）与表模型（Tag 顺序无关归一化）；单模板支持最高 65,535 列与动态追加列；**严格禁止缺省补 0**；首次写入自动推导仅产生 `Float64` / `String`（显式支持 `Int64` / `Boolean`），批次内语法错误按行隔离拒绝、字段类型冲突按字段隔离拒绝，支持 `?replace_type=true` 替换列类型。
- **三级 TTL 防复活与安全治理**：支持全文件零 I/O 删除、跨边界文件重写及持久化 `expired_watermark` 防历史数据复活；内置 PBKDF2-HMAC-SHA256 认证、路径/表/租户 Tag 级 RBAC/ACL、按租户限流，Web Console 默认关闭（通过 `--console` 按需开启）。

## 5 分钟快速启动

### 1. 源码构建

> 工具链要求：`rustc` 1.85 及以上（workspace `rust-version = 1.85`，各 crate 继承声明，cargo 会拒绝更旧的工具链）。

```bash
cargo build --release -p rexdb-server
# 产物位于 ./target/release/rexdb-server (Windows 为 rexdb-server.exe)
```

### 2. 启动服务（默认端口 `6655`）

```bash
# 直接使用默认参数启动（监听 127.0.0.1:6655，数据目录 ./rexdb_data，内存上限 256 MB）
./target/release/rexdb-server

# 或通过配置文件启动（CLI 参数优先级高于配置文件；所有 CLI 参数均为 --flag value 长参格式，无短参）
./target/release/rexdb-server --config rexdb.conf.example
```

> CLI 严格解析：未知参数、`--key=value` 写法或参数缺少取值都会在启动时直接报错（stderr 输出 `rexdb-server: <原因>`）并以退出码 `2` 退出，不会触碰数据目录；`--help` 与 `--version` 随时可用（输出后以退出码 `0` 退出）。

健康检查（即使开启 `--auth`，`GET /health` 也无需认证）：

```bash
curl -s 127.0.0.1:6655/health
# 示例响应：
# {"status":"ok","active_files":0,"memory_used_bytes":0,"heap_allocated_bytes":...,"heap_peak_bytes":...,"disk_mode":"Normal","console_enabled":false}
```

### 3. 创建管理员与读写用户（启用 `--auth` 时）

HTTP 认证采用 **HTTP Basic Auth**（请求头 `Authorization: Basic <base64(user:pass)>`，在 `curl` 中使用 `-u 'user:pass'`）。`rexdb-server user` 子命令支持 `create-role` / `grant` / `create-user` / `grant-role`，以及用户管理子命令 `list-users` / `disable-user` / `enable-user` / `change-password`（`v0.2.0` 新增）；权限级别支持 `read|write|delete|admin`，作用域支持 `global`（或 `*`）、`path:<prefix>`、`table:<name>`、`tag:<table>:<key>=<val>`。

用户管理子命令修改 `auth.wal` 后即时生效：服务端每次鉴权前检测文件变化并同步失效内存验证缓存，禁用/改密无需重启。`list-users` 仅输出用户名、角色与状态，不输出密码哈希或盐。

报错行为（均以退出码 `1` 退出）：没有 `revoke-role` 子命令（撤销角色未实现，误用会得到 Usage 报错）；`set-password` 未实现，重置密码请使用 `change-password`；`create-user` 遇到已存在用户直接报错退出（`user already exists: <名字>`），不覆盖原密码与角色。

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
# 批量写入（支持树模型反引号转义路径；开启 --auth 时附加 -u 'operator:OpPass123!'）
# 如需在列类型冲突时替换列类型，可附加查询参数 ?replace_type=true
curl -s -X POST 127.0.0.1:6655/api/v1/write/ilp \
  --data-binary $'root.plant01.`inv@01` power_kw=125.6,status="RUN" 1765814400000\nroot.plant01.`inv@01` power_kw=132.4 1765814460000\n'
# 示例响应：{"written_points":2,"rejected":[]}

# 查询最新值（LAST）
curl -s -X POST 127.0.0.1:6655/api/v1/query \
  -d 'SELECT LAST(power_kw) FROM root.plant01.`inv@01`'
# 示例响应：{"type":"last","timestamp":1765814460000,"value":132.4}

# 查询 15 分钟均值曲线（窗口支持 1m|5m|15m|1h 预聚合快速路径，及任意自定义窗口如 30s|2m|6h|1d；FILL(LINEAR|PREVIOUS|ZERO|NONE)）
curl -s -X POST 127.0.0.1:6655/api/v1/query \
  -d 'SELECT AVG(power_kw) FROM root.plant01.`inv@01` WHERE time >= 1765814400000 AND time <= 1765821600000 GROUP BY TIME(15m) FILL(LINEAR)'
# 示例响应：{"type":"curve","points":[{"bucket_ts":1765814400000,"count":2,"min":125.6,"max":132.4,"avg":129,"is_filled":false,"sum":258,"first":125.6,"last":132.4,"first_ts":1765814400000,"last_ts":1765814460000},...]}

# 查询积分电量（kWh）
curl -s -X POST 127.0.0.1:6655/api/v1/query \
  -d 'SELECT INTEGRAL(power_kw) FROM root.plant01.`inv@01` WHERE time >= 1765814400000 AND time <= 1765821600000'
# 示例响应：{"type":"integral","kwh":2.15}
```

> 说明：`/api/v1/query` 还支持 `SELECT COUNTER_DELTA(col) FROM <dev> WHERE ... GROUP BY TIME(15m)`（返回 `{"type":"counter_deltas","points":[{"bucket_ts":...,"delta":...,"reset_detected":false}]}`）与 `DELETE FROM <dev> WHERE time >= T1 AND time <= T2`（需 `delete` 或 `admin` 权限，返回 `{"type":"deleted"}`）。

> 查询语义边界（`v0.2.0` 起，实测确认）：`SELECT LAST(col)` 支持 `WHERE` 条件过滤——无 `WHERE`（或仅有标签/设备过滤、无时间条件）时保持 O(1) 快速路径；带时间条件（`>=`/`>`/`<=`/`<`/`=`）时返回范围内最新一条记录（重复时间戳取最新写入值），范围内无数据返回空结果集，**不缺省补 0**。`GROUP BY TIME(<n><unit>)` 支持 `1m`/`5m`/`15m`/`1h` 四档预聚合快速路径，以及任意正整数自定义窗口 `s`/`m`/`h`/`d`（如 `30s`、`2m`、`6h`、`1d`）：自定义窗口走精确扫描并受内存池保护（超限返回 503），桶边界按服务器时区偏移（默认 `+08:00`）对齐，空桶不产出、不补 0。

### 5. 常用运维接口与离线校验

```bash
# 运行指标 / Schema / 活跃 .rxf 文件列表
# 注意：开启 --auth 时，这三个全局观测接口需要全局 Read（read global）或 Admin 权限（仅路径级读权限会返回 403）
# /api/v1/metrics 除内存/WAL/磁盘/水位等原有指标外，还包含：
#   compaction_total、compaction_failed_total、compaction_last_duration_ms、compaction_last_status（"ok"/"failed"/"never"）、compaction_last_error（无失败为 null）
#   requests_total、requests_failed_total（按 write_ilp / query_last / query_rollup / query_range / query_other / admin / other 拆分；
#   仅响应状态码 ≥500 或连接提前断开计为失败，4xx 只计入总数不计入失败）
curl -s 127.0.0.1:6655/api/v1/metrics
curl -s 127.0.0.1:6655/api/v1/schema
curl -s 127.0.0.1:6655/api/v1/files

# Prometheus 抓取（v0.2.0 新增）：
#   GET /metrics 与 GET /api/v1/metrics?format=prometheus 返回 Prometheus 0.0.4 文本格式
#   （Content-Type: text/plain; version=0.0.4; charset=utf-8，含 rexdb_requests_total / rexdb_memory_used_bytes 等指标）；
#   无参 GET /api/v1/metrics 保持原有 JSON 格式 100% 不变
curl -s 127.0.0.1:6655/metrics

# 手动触发刷盘、合并、校验或 TTL 回收（开启 --auth 时需全局 Admin 权限，如 -u 'admin:StrongPass123!'）
curl -s -X POST 127.0.0.1:6655/api/v1/admin/flush
curl -s -X POST 127.0.0.1:6655/api/v1/admin/compact
curl -s -X POST 127.0.0.1:6655/api/v1/admin/verify

# 在线热备份（v0.2.0 新增，需全局 Admin 权限，未认证 401 / 无权限 403）
# 一致性点 = 发起备份时刻的已刷盘状态（WAL 已吸收进 .rxf）；备份期间读写与后台合并不阻塞
# 目标目录必须不存在或为空目录，否则返回 409 Conflict；产物含 backup_manifest.json（逐文件 SHA-256）
curl -s -X POST 127.0.0.1:6655/api/v1/admin/backup \
  -d '{"target_dir":"/data/backup/rexdb-hot-20261221"}'
# 示例响应：{"status":"ok","target_dir":"/data/backup/rexdb-hot-20261221","files_copied":7,"total_bytes":102400,"duration_ms":12}

# 设置 TTL 并立即触发回收。参数可放在 POST 请求体（支持 & / \n / ; 分隔）或 URL 查询参数中，同名时请求体覆盖查询参数；任一参数非法则整个请求返回 400，不做部分更新
curl -s -X POST 127.0.0.1:6655/api/v1/admin/ttl \
  -d 'global_ttl_ms=2592000000&reclaim=true'
# 示例响应：{"status":"ok","updated":true,"reclaimed":true,"files_dropped":0,"files_compacted":0,"rows_purged":0,"watermarks_updated":0}
# 参数校验细节：
#   reclaim 仅接受 1/true/yes/0/false/no（大小写不敏感），其他值返回 400；
#   table_ttl_ms、device_ttl_ms、now_ms 为负数返回 400；
#   global_ttl_ms = 0（或 none，大小写不敏感）仍表示清除全局 TTL。

# 离线完整性校验（检查 schema.wal、Data WAL、MANIFEST、auth.wal 与所有 .rxf CRC32；仅接受 --data-dir）
./target/release/rexdb-server repair --data-dir ./rexdb_data
# 示例输出：{"status":"ok","data_dir":"./rexdb_data","total_rxf_files":0,"ok_rxf_files":0,"corrupted_rxf_files":0}

# 离线恢复（v0.2.0 新增）：将热备份目录恢复到目标数据目录（目标必须不存在或为空目录，拒绝覆盖）
# 恢复前全量逐文件校验 SHA-256 与总字节数，任一不匹配立即失败（退出码 1，不留半成品）
# manifest 内路径经防穿越校验（拒绝绝对路径、`..`、反斜杠、盘符）
./target/release/rexdb-server restore --backup-dir /data/backup/rexdb-hot-20261221 --data-dir /var/lib/rexdb_restored
# 示例输出：{"status":"ok","backup_dir":"/data/backup/rexdb-hot-20261221","data_dir":"/var/lib/rexdb_restored","files_restored":7,"total_bytes":102400}
```

## 核心配置与内存预算建议

配置文件采用零依赖 `key = value` 格式（参见仓库根目录 `rexdb.conf.example`，支持 `#`/`;` 整行注释，不支持行尾注释），优先级为：`CLI 参数 > 配置文件 (--config) > 环境变量 (仅 REXDB_CONSOLE) > 内置默认值`。

| 硬件档位 | `--max-memory-mb` 推荐 | `compact_interval_secs` | `ttl_reclaim_interval_secs` | 适用场景 |
|---|---|---|---|---|
| 极简边缘网关（64–128 MB RAM） | `16`–`32` | `60` | `300` | 单站几十台设备，严控 RSS（16 MB 预算实测 RSS ~8.4 MiB） |
| 标准工控机（256–512 MB RAM） | `64`–`128` | `60` | `600` | 中小型场站，数千测点持续采集与本地 15m 曲线查询 |
| 场站边缘服务器（1 GB+ RAM） | `256`（默认） | `30`–`60` | `600` | 多场站汇聚、并发 HTTP Keep-Alive 写入与混合分析查询 |

全部配置项与 CLI 参数对照：

| 配置文件键名 | CLI 参数 | 环境变量 | 默认值 | 说明 |
|---|---|---|---|---|
| — | `--config <path>` | — | 无 | 加载 `key = value` 配置文件（未知键名会启动报错） |
| `data_dir` | `--data-dir <dir>` | — | `./rexdb_data` | 数据目录（`wal/`、`data/`、`MANIFEST`、`schema.wal`、`auth.wal`） |
| `bind` | `--bind <addr>` | — | `127.0.0.1:6655` | HTTP 监听地址；容器或跨机访问时设为 `0.0.0.0:6655` |
| `max_memory_mb` | `--max-memory-mb <mb>` | — | `256` | 硬内存预算上限（MB），驱动 75% / 90% / 95% 三档背压 |
| `auth` | `--auth` | — | `false` | 启用 HTTP Basic + RBAC/ACL（注：暂无 `--no-auth` 反向 CLI 标志） |
| `console` | `--console` / `--no-console` | `REXDB_CONSOLE`（`1`/`true`/`yes`/`on`） | `false` | 开启内置 Web Console（`GET /`、`/index.html`、`/console`）；配置文件中的 `console` 优先级高于环境变量 |
| `max_rps_per_tenant` | `--max-rps-per-tenant <n>` | — | 不限（未设置） | 每租户（认证用户名，未开启 `--auth` 时为 `"anonymous"`）每秒请求上限，超限返回 HTTP `429`；禁用请注释或省略；设为 `0` 会在启动时直接报错拒绝（退出码 `2`） |
| `compact_interval_secs` | `--compact-interval-secs <s>` | — | `60` | 后台定时 Compaction 周期（秒），设为 `0` 关闭 |
| `ttl_reclaim_interval_secs` | `--ttl-reclaim-interval-secs <s>` | — | `0`（关闭） | 后台定时 TTL 回收周期（秒），设为 `0` 关闭 |
| `global_ttl_ms` | `--global-ttl-ms <ms>` | — | 无（不启用） | 全局数据保留时长（毫秒，例如 30 天 = `2592000000`） |

## 部署打包产物（`deploy/`）

- `deploy/build-linux-musl.sh`：一键静态构建脚本，支持 `x86_64-unknown-linux-musl`、`aarch64-unknown-linux-musl` 与 `all`，输出静态二进制与 `.sha256` 校验文件。
- `deploy/Dockerfile`：多阶段 `musl` 静态构建镜像（构建阶段 `rust:1.100-alpine`，运行阶段 `scratch`，非 root `65532:65532`，暴露 `6655` 端口，数据卷 `/var/lib/rexdb`）。
- `deploy/rexdb.service`：生产级 `systemd` 服务模板（非 root `rexdb` 用户、`LimitNOFILE=65536`、`MemoryHigh`/`MemoryMax` 与 `max_memory_mb` 联动、`KillSignal=SIGTERM` + WAL 崩溃安全恢复）。

### 1. 静态 `musl` 二进制构建（`deploy/build-linux-musl.sh`）

```bash
# 默认构建 x86_64-unknown-linux-musl，输出到 dist/musl/
./deploy/build-linux-musl.sh

# 指定目标：x86_64-unknown-linux-musl | aarch64-unknown-linux-musl | all
./deploy/build-linux-musl.sh aarch64-unknown-linux-musl
./deploy/build-linux-musl.sh all

# 可选环境变量：OUT_DIR（默认 dist/musl），STRIP_BIN（默认 1，设为 0 保留调试符号）
OUT_DIR=./release-artifacts STRIP_BIN=1 ./deploy/build-linux-musl.sh x86_64-unknown-linux-musl

# 校验产物 SHA256
(cd dist/musl && sha256sum -c rexdb-server-x86_64-unknown-linux-musl.sha256)
```

产物命名固定为 `${OUT_DIR}/rexdb-server-<target>` 与 `${OUT_DIR}/rexdb-server-<target>.sha256`。

### 2. Docker 容器部署（`deploy/Dockerfile`）

容器镜像以非 root `uid/gid 65532:65532` 运行（与 `systemd` 宿主机的 `rexdb` 系统用户相互独立），默认启动参数为 `--data-dir /var/lib/rexdb --bind 0.0.0.0:6655 --max-memory-mb 256`。

```bash
# 构建镜像（需在仓库根目录执行）
docker build -f deploy/Dockerfile -t rexdb:latest .

# 使用命名卷运行（Docker 会自动继承镜像内 /var/lib/rexdb 的 65532:65532 归属）
docker run -d --name rexdb -p 6655:6655 -v rexdb_data:/var/lib/rexdb rexdb:latest

# 若使用宿主机目录挂载（bind mount），请先将宿主机目录归属改为 65532:65532：
# sudo mkdir -p /data/rexdb && sudo chown -R 65532:65532 /data/rexdb
# docker run -d --name rexdb -p 6655:6655 -v /data/rexdb:/var/lib/rexdb rexdb:latest

# 如需开启鉴权，可直接用容器执行 user 子命令初始化账号后再带 --auth 启动：
docker run --rm -v rexdb_data:/var/lib/rexdb rexdb:latest \
  user --data-dir /var/lib/rexdb create-role superadmin
```

### 3. Linux `systemd` 服务部署（`deploy/rexdb.service`）

在全新 Linux 主机上按以下步骤创建用户、目录、权限、配置与服务单元：

```bash
# 1. 创建非登录系统用户与组 rexdb
sudo useradd --system --user-group --no-create-home --home-dir /var/lib/rexdb --shell /sbin/nologin rexdb

# 2. 创建数据目录与配置目录并设置归属和权限
sudo install -d -o rexdb -g rexdb -m 0750 /var/lib/rexdb /etc/rexdb

# 3. 安装静态二进制（以 x86_64 为例，如使用源码编译则替换为 target/release/rexdb-server）
sudo install -m 0755 dist/musl/rexdb-server-x86_64-unknown-linux-musl /usr/local/bin/rexdb-server

# 4. 拷贝配置模板并修改 data_dir 为 /var/lib/rexdb（模板默认为 ./rexdb_data，不改会落入 /var/lib/rexdb/rexdb_data）
sudo install -o rexdb -g rexdb -m 0640 rexdb.conf.example /etc/rexdb/rexdb.conf
sudo sed -i 's|^data_dir = .*|data_dir = /var/lib/rexdb|' /etc/rexdb/rexdb.conf
# 按需编辑 /etc/rexdb/rexdb.conf（如跨机访问改 bind = 0.0.0.0:6655、生产开启 auth = true、调整 max_memory_mb）

# 5.（可选，若开启 auth = true）以 rexdb 用户身份初始化管理员账号，避免 auth.wal 归属 root 导致服务启动报权限错误
sudo -u rexdb /usr/local/bin/rexdb-server user --data-dir /var/lib/rexdb create-role superadmin
sudo -u rexdb /usr/local/bin/rexdb-server user --data-dir /var/lib/rexdb grant superadmin admin global
sudo -u rexdb /usr/local/bin/rexdb-server user --data-dir /var/lib/rexdb create-user admin 'StrongPass123!'
sudo -u rexdb /usr/local/bin/rexdb-server user --data-dir /var/lib/rexdb grant-role admin superadmin

# 6. 安装 systemd 服务单元、重载并启动
sudo install -m 0644 deploy/rexdb.service /etc/systemd/system/rexdb.service
sudo systemctl daemon-reload
sudo systemctl enable --now rexdb

# 7. 验证服务状态与健康检查
sudo systemctl status rexdb --no-pager
curl -s 127.0.0.1:6655/health
```

> 资源与停机说明：`deploy/rexdb.service` 默认配置 `LimitNOFILE=65536`、`MemoryHigh=320M`、`MemoryMax=384M`（与 `max_memory_mb = 256` 配套，确保引擎内部三档背压先于 cgroup OOM 触发；若调大 `max_memory_mb` 请同步提高 `MemoryHigh`/`MemoryMax`）。服务单元使用 `KillSignal=SIGTERM` 停止进程；`rexdb-server`（Linux/Unix）已注册 `SIGTERM`/`SIGINT` 优雅停机：收到信号即关闭监听并排空在途请求，排空完毕或宽限期（8 秒）结束、或宽限期内再次收到信号时结束停机流程，完成刷盘/关闭序列后以退出码 `0` 退出（服务单元 `TimeoutStopSec=30s` 大于宽限期，正常停机不会触发强杀）；极端情况下未刷盘写入仍依靠 GroupCommit WAL 在下次启动时自动恢复。

> systemd 版本兼容性：单元中的 `MemoryHigh`/`MemoryMax` 需要 systemd ≥ 231，`ReadWritePaths` 与 `ProtectSystem=strict`/`ProtectKernel*` 等加固指令建议 systemd ≥ 240。在更低版本（如 CentOS 7 的 systemd 219）上，`systemd-analyze verify` 会输出 `Unknown lvalue` 提示且上述指令被忽略，但不影响服务正常运行与 `SIGTERM` 优雅停机。

## 基准测试参考

以下为干净 Linux 测试机的最终实测数据（零丢数、零读失败）：16 核 AMD EPYC 7543 / 31 GiB / xfs / CentOS 7，服务端绑定 4 核、客户端绑定 4 核，多进程压测客户端，256 MB 内存预算（`max_memory_mb = 256`）。服务端版本为任务 H 优化版（F1 脏桶合并扫描 + F6 按大小分层 Compaction，commit `87de9ef`，已合入本轮收口 `master`）。读指标按 `LAST`（单序列最新值）与 `AGG`（`GROUP BY TIME` 聚合曲线）拆分口径分别给出。

**B2 纯写基准**（HTTP Keep-Alive，480 万点/轮，7 轮中位；详见 `reports/2026-12-19-clean-machine-perf-report.md`）：

| 介质 | 写吞吐（中位） | 写延迟 P99 |
|---|---|---|
| 真实盘（xfs） | **1.77M 点/秒** | `15.87 ms` |
| 内存盘（/dev/shm） | **2.01M 点/秒** | — |

**B4 混合读写基准**（120s，6 写 + 4 读 + 15s 周期 Compaction，F1+F6 优化后；详见 `reports/2026-12-19-taskH-ab-validation.md`）：

| 介质 | 写吞吐 | LAST 读 P99 | AGG 聚合读 P99 |
|---|---|---|---|
| 真实盘（xfs） | >1M 点/秒 | `~4.53 ms` | **`9.45 ms`**（优化前 19.37 ms，-51.2%） |
| 内存盘（/dev/shm） | 1.055M 点/秒 | `9.77 ms` | **`21.79 ms`**（优化前 42.93 ms，-49.2%） |

在独立无噪声测试机上可直接复用压测入口复测：

```bash
python3 scripts/perf_http_bench.py --help
```

## 文档索引

- 架构设计：`docs/ARCHITECTURE.md`
- 系统性功能与非法操作测试方案：`docs/systematic-test-plan.md`
- 性能基准测试方案：`docs/PERF_TEST_PLAN.md`
- 下一阶段工程演进计划：`docs/NEXT_PHASE_PLAN.md`

## 开源协议

本项目基于 [Apache-2.0](LICENSE) 开源协议发布（与根 `Cargo.toml` 中 `license = "Apache-2.0"` 声明一致）。
