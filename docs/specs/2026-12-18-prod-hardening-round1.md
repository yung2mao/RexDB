# 规格：生产加固第一轮（服务端退出、参数与接口的错误语义）

> 编制：pm，2026-12-18  
> 来源：SHIPPER 交付物评审（分支 `review/readme-deploy-consistency`，commit `914035d`）发现的 `crates/` 问题  
> 执行：DEV，分支 `fix/prod-hardening-round1`，从合入评审修正后的 `master` 开 worktree

## 1. 目标

让 `rexdb-server` 在生产运维动作下不“静默出错”：停服务时正常退出并落盘，参数拼错时拒绝启动，管理接口没生效时明确报错，鉴权判定不错判。本轮不改磁盘格式、不改 TTL 与核心数据语义、不新增外部 crate。

纳入与不纳入的裁决（依据：数据正确性 > 数据可靠性 > 性能 > 便利性）：

| 评审发现 | 裁决 | 理由 |
|---|---|---|
| H1 无 SIGTERM/SIGINT 处理，不能优雅停机 | 纳入，阻塞 | `systemctl stop`、`docker stop` 都依赖它；靠 WAL 回放兜底会拉长重启时间 |
| H2 CLI 未知参数、非法数值静默忽略；无 `--help`、`--version` | 纳入，阻塞 | 参数拼错会用默认配置启动，看起来像数据丢了 |
| H3 `POST /api/v1/admin/ttl` 无参数时返回 200 且不生效 | 纳入 | 运维会误以为 TTL 已设置 |
| H4 `max_rps_per_tenant = 0` 拒绝全部请求 | 纳入 | 沿用“0 即禁用”的直觉配错会导致服务不可用，应在启动时拒绝 |
| H5 SQL ACL 目标按空白切分，反引号内带空格的路径被截断 | 纳入 | 鉴权判定必须针对完整目标 |
| H6 `grant-role` 对不存在的用户返回 ok；`create-user` 覆盖已有用户并清空其角色 | 纳入 | 失败必须报错，不能静默成功 |
| H7 曲线查询 JSON 省略 `sum`、`first`、`last` | 纳入 | `SUM` 查询取不到结果 |
| H8 `Cargo.toml` 声明 `rust-version` | 纳入 | 防止容器镜像与本地工具链漂移 |
| H9 后台 Compaction 失败被静默吞掉（`server.rs:294` 的 `let _ = engine.compact()`） | 纳入（DEV 的 S2 报告发现） | 失败必须可见，否则文件持续堆积而无人知晓 |
| H10 请求与查询计数缺少失败和按类型的拆分 | 纳入（同上） | 没有它，读请求失败和变慢只能靠临时打点才能归位 |
| `user` CLI 未暴露禁用/启用用户 | 不纳入，列入已知问题 | 便利性 |
| `--no-auth` 开关 | 不纳入，列入已知问题 | 同上 |
| `rexdb.conf.example` 注释澄清 | 交 SHIPPER | 文件归属 |

## 2. 行为规格

### H1 优雅停机

- 场景：进程收到 `SIGTERM` 或 `SIGINT`（`systemctl stop`、`docker stop`、Ctrl-C）。
- 行为：
  1. 收到信号后停止接受新连接，新连接直接关闭。
  2. 在途请求处理完成为止，宽限期上限 8 秒（要小于 `docker stop` 默认的 10 秒和单元文件里的 `TimeoutStopSec`）。
  3. 宽限期结束或请求排空后，执行现有的 `ServerHandle::shutdown()` 与引擎退出流程（`Drop for RexEngine`），进程退出码 0。
  4. 宽限期内再收到一次信号，立即按现有路径退出，不再等待。
- 数据要求：停机前已返回成功的写入，重启后 100% 可查；与被 `kill -9` 相比，区别只是重启时不需要长回放。
- 实现约束：不新增 crate。允许在 `#[cfg(unix)]` 下用 `extern "C"` 声明 libc 的 `signal`（或 `sigaction`），处理函数里只置一个原子标志；主线程把现有的 `loop { thread::sleep(60s) }` 改成每 100 ms 检查一次标志。Windows 行为不变。
- 错误语义：宽限期内有请求未完成时照常退出，日志里记一条未完成请求数；退出码仍为 0，因为已确认的数据不受影响。

### H2 参数解析

- 未知参数、`--k=v` 形式、缺少值、数值解析失败、数值越界（负数或超出类型范围）：向 stderr 输出一行 `rexdb-server: <原因>`，退出码 2，不启动服务、不碰数据目录。
- `--help`：输出全部参数、一句话说明与默认值，退出码 0。
- `--version`：输出版本号（取 `CARGO_PKG_VERSION`），退出码 0。
- `--bind` 的地址无法解析：同上，退出码 2。
- 现有合法用法的行为与默认值不变；子命令（`user`、`repair`）的未知参数同样报错退出。

### H3 `POST /api/v1/admin/ttl`

- 请求体与查询串都没有任何可识别参数时：`400`，`{"error":"missing_ttl_params"}`。
- 有参数但值非法（非数字、负数）：`400`，`{"error":"invalid_ttl_param","param":"<名字>"}`。
- 部分参数合法、部分非法：整体拒绝，不做部分更新。
- 参数同时出现在请求体与查询串：以请求体为准。
- 成功时响应不变：`{"status":"ok","updated":<bool>,"reclaimed":<bool>}`。

### H4 `max_rps_per_tenant = 0`

- 配置文件或 CLI 给 0：启动失败，stderr 输出一行 `rexdb-server: max_rps_per_tenant must be > 0; unset it to disable rate limiting`，退出码 2。
- 未设置：行为不变（不限流）。正数：行为不变。

### H5 SQL ACL 目标提取

- 查询语句 `FROM` 之后的路径，按词法规则取完整目标：反引号内的空白属于路径。
- 示例：``SELECT LAST(power_kw) FROM root.plant01.`inv 01` `` 的鉴权目标是 `` root.plant01.`inv 01` ``，不是 `` root.plant01.`inv `` 。
- 带通配符的目标（`*`）按现有规则处理，不变。
- 判定结果只允许两种：对完整目标有权则放行，无权则 `403`；不允许出现因截断而放行。

### H6 用户管理 CLI

- `grant-role <用户不存在> ...`：stderr 输出 `user not found: <名字>`，退出码 1，不做任何修改。
- `create-user <已存在>`：stderr 输出 `user already exists: <名字>`，退出码 1，已有用户的密码与角色保持原样。重置密码走新的 `set-password <用户> <角色参数>` 语义时，不改动角色；若实现成本明显偏高，可以只做“已存在则报错”，并在交付里说明。
- `revoke-role` 对不存在的用户：同 `grant-role`。更正（2026-12-18）：现 CLI 并没有 `revoke-role` 子命令，本条对现有 CLI 不适用；将来新增时必须同样检查。`set-password` 不纳入本轮，`create-user` 遇到已存在的用户直接报错。
- 现有成功路径的输出格式不变。

### H7 曲线查询响应

- `type = "curve"` 的每个桶增加 `sum`、`first`、`last`、`first_ts`、`last_ts` 字段，取值与 `rexdb-query` 的返回一致；该桶没有数据点时这几个字段为 `null`。
- 现有字段（`bucket_ts`、`count`、`min`、`max`、`avg`、`is_filled`）不变。

### H8 `rust-version`

- 根 `Cargo.toml` 的 `[workspace.package]` 声明 `rust-version = "1.85"`（全部依赖的 MSRV 上限是 1.81，当前源码未用更新的语言特性），各 crate 继承。若 DEV 核对后发现必须用更高版本，按实际需要写并在交付里说明。

### H9 Compaction 结果可见

- 维护线程里 Compaction 返回 `Err` 时写一行日志（含错误原文），不再丢弃。
- `/api/v1/metrics` 增加：`compaction_total`、`compaction_failed_total`、`compaction_last_duration_ms`、`compaction_last_status`（`"ok"` / `"failed"` / `"never"`）、`compaction_last_error`（无失败为 `null`）。
- Compaction 失败不改变现有重试节奏（下一次周期照常尝试），不 panic，不影响读写。

### H10 请求计数

- `/api/v1/metrics` 增加：`requests_total` 与 `requests_failed_total`，各带按路由类别的拆分：`write_ilp`、`query_last`、`query_rollup`、`query_range`、`query_other`、`admin`、`other`。
- 失败的定义：响应状态码 ≥ 500，或处理过程中连接对端断开导致响应没发完。4xx（鉴权失败、限流、参数错误）计入 `requests_total`，不计入失败。
- 写路径被拒的单行（`rejected` 非空）不算请求失败。
- 计数从进程启动开始累加，不随内存水位清零。

## 3. 可改范围

`crates/`、`Cargo.toml`。`README.md`、`deploy/` 由 SHIPPER 同步（H2、H4 改变了文档说法），DEV 在交付里列出需要同步的条目即可。`HANDOFF.md` 不读不改。

## 4. 验收

每项都要有对应的测试，随 `cargo test --workspace` 一起跑：

| 项 | 测试 |
|---|---|
| H1 | `#[cfg(unix)]` 集成测试：子进程持续写入，发 `SIGTERM`，断言 8 秒内退出且退出码 0，重启后已确认批次全部可查。Windows 上该测试不编译也不计入 |
| H2 | 单元测试：未知参数、`--k=v`、缺值、非法数值各一例返回错误；`--help`、`--version` 输出含预期内容 |
| H3 | 集成测试：空请求 → 400 且 TTL 未变；非法值 → 400；合法请求响应不变 |
| H4 | 测试：配置为 0 时启动函数返回错误 |
| H5 | 单元测试：带空格反引号路径提取出完整目标；无权用户得到 403 |
| H6 | CLI 测试：三种错误路径的 stderr 与退出码；已有用户数据未被修改 |
| H7 | 集成测试：`SUM(...) GROUP BY TIME(...)` 的响应含 `sum`、`first`、`last` |
| H9 | 测试：Compaction 返回错误后，日志与指标里能看到失败，`compaction_failed_total` 加一 |
| H10 | 集成测试：写入、两类查询、一次 500 与一次 403 之后，各计数符合上面的定义 |

必须通过：

```bash
cargo check --workspace --all-targets   # 0 errors, 0 warnings
cargo test --workspace                  # 全部通过，数量 ≥ 现有 60 项加上本轮新增
```

基线：`master` 现为 60 项通过（`reports/2026-12-18-chaos-recovery-test-report.md`）。

## 5. 交付

commit 完整 hash；逐项（H1~H8）的改动文件与测试名；两条验收命令的输出摘要；需要 SHIPPER 同步到 README 的条目；任何偏离本规格的地方及原因。
