# 任务 E（前半）：生产加固第一轮（876ff70）干净 Linux 机复验报告

- **报告人**: TESTER
- **日期**: 2026-12-18
- **结论**: **PASS（4/4 验收项全部通过，未发现 Linux 缺陷）**

## 1. 被测基线与环境

### 实测事实

| 项 | 值 |
|---|---|
| 目标提交 | `review/prod-hardening-round1-docs` @ `876ff70`（`docs: sync README/conf/deploy with prod-hardening-round1 behavior, apply H6 spec correction`，含 H1~H10 代码与文档） |
| 交付方式 | `git archive 876ff70 \| gzip` 打包上传（规避 Windows 工作区 CRLF 污染），归档 sha256 = `1b6edd9d17714a901a791ae7c91666aff4b35a2fcc1a017034e468c1f779ed4f`，远端解压后哈希一致 |
| 测试机 | CentOS 7（内核 `3.10.0-957.el7.x86_64`），16 核，31G 内存，/ 分区 45G 空闲，干净目录 `/root/rexdb-verify/` |
| 工具链 | cargo 1.100.1 / rustc 1.100.1（`/root/.cargo/bin`），gcc 4.8.5，crates 镜像 rsproxy-sparse |
| 构建产物 | 全新 `target/`（本机路径，无共享/外部 target-dir 配置，`~/.cargo/config.toml` 仅含镜像与 git-fetch-with-cli） |

### 提交链核验（实测）

```
876ff70 docs: sync README/conf/deploy with prod-hardening-round1 behavior, apply H6 spec correction
b2b48b8 feat(server): per-route request counters in /api/v1/metrics (H10)
aec0cd8 feat(server): compaction telemetry in metrics and failure logging (H9)
```

## 2. 验收项结果

### 2.1 `cargo check --workspace --all-targets` — **PASS**

命令（远程执行）: `cargo check --workspace --all-targets`

关键原始输出（`/root/rexdb-verify/check.log`）:

```
    Checking rexdb-query v0.1.0 (/root/rexdb-verify/src/crates/rexdb-query)
    Checking rexdb-server v0.1.0 (/root/rexdb-verify/src/crates/rexdb-server)
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 16.39s
```

- 退出码 `0`；错误计数 `0`；**编译警告计数 `0`**。
- check.log 中仅有的 1 条 `warning:` 行为 crates 镜像瞬时网络重试（`spurious network error ... rsproxy.cn ... got 504`，cargo 自动重试成功后继续），**非代码编译警告**，不影响 0-warnings 判定。

### 2.2 `cargo test --workspace` — **PASS（84/84）**

命令: `cargo test --workspace`；退出码 `0`。

原始输出汇总（`test result:` 行合并，0 failed）:

```
2 + 8 + 2 + 4 + 5 + 26 + 0 + 4 + 3 + 3 + 13 + 1 + 13 = 84 passed; 0 failed
```

- 与预期一致：Windows 基线 81 + 3 个仅 Unix 编译的 SIGTERM 测试 = **84/84 全部通过**。
- 其中 `systematic_suite` 13 项、`chaos_recovery` 4 项均在列（13 与 4 的 test-result 行可见）。

### 2.3 `cargo test --release -p rexdb-server --test graceful_shutdown` — **PASS（3/3）**

命令: `cargo test --release -p rexdb-server --test graceful_shutdown`；退出码 `0`。

```
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2.22s
```

（`test_h1_sigterm_graceful_shutdown_confirmed_data_queryable` / `test_h1_sigint_graceful_shutdown_exit_zero` / `test_h1_second_signal_during_grace_exits_immediately`）

### 2.4 手动端到端优雅停机验证 — **PASS**

测试脚本: `/root/rexdb-verify/e2e.sh`（E2E-1/2）与 `/root/rexdb-verify/e2e_verify.sh`（E2E-1b），release 二进制 `target/release/rexdb-server`。

#### E2E-1: SIGTERM 优雅停机（持续写入下）

- 启动 `rexdb-server --data-dir /root/rexdb-verify/e2e/data1 --bind 127.0.0.1:19023`，`/health` 探活 ok。
- 预写 Batch A（2 点）→ HTTP 200 `{"written_points":2,"rejected":[]}`。
- 后台写入器以 ~30ms/请求持续单点 ILP 写入（HTTP 200 且 `written_points:1` 才记为确认），2.5s 内确认 **69 点**；随后发送 `kill -TERM`。
- 实测关键输出:

```
confirmed_before_signal=69
sigterm_exit_code=0 elapsed_ms=189
confirmed_total=72
confirmed_head=1765814400000 100 confirmed_tail=1765814471000 121
```

- **189ms 内退出（上限 8s），退出码 0**。✔

#### E2E-1b: 同一数据目录重启，逐点核验确认写入

- 以 `--bind 127.0.0.1:19026` 重启同一 `data1`，`/health` ok。
- 逐点核验方法（实测约束: 本 SQL 方言 `LAST` 忽略 WHERE，仅 rollup 聚合解析 WHERE；粒度仅支持 `1m/5m/15m/1h`）: 对每个确认时间戳执行
  `SELECT MIN(power_kw) FROM root.h1.dev WHERE time >= <ts> AND time <= <ts> GROUP BY TIME(1m)`，
  判定条件: 单一 bucket（仅 1 个 `bucket_ts`）、`count:1`、`min == max == 写入值`。

```
verify_total=74 verify_missing=0
verify_server_exit=0
```

- **74/74（Batch A 2 点 + writer 72 点）= 100% 可查、值精确匹配、无丢失**。✔
- 佐证: 全跨度 COUNT 汇总

```
{"bucket_ts":1765810800000,"count":2,"min":1,"max":2,...},{"bucket_ts":1765814400000,"count":72,"min":100,"max":149,...,"first_ts":1765814400000,"last_ts":1765814471000}
```

#### E2E-2: 宽限期内二次 SIGTERM 立即退出

- 启动于 19025 端口，持有 keep-alive 连接（`GET /health` + `Connection: keep-alive`，读回 `HTTP/1.1 200 OK`）。
- 发送第一次 SIGTERM，150ms 后发送第二次 SIGTERM。

```
keepalive_status=HTTP/1.1 200 OK
second_signal_exit_code=0 elapsed_after_second_ms=1850
```

- **退出码 0，第二次信号后 1850ms 退出**（< 4s 断言上限；graceful_shutdown 集成测试同场景断言 < 4s / 总时长 < 6s）。✔
- 实测事实补充: 1850ms ≈ 服务器空闲连接 2s 超时清尾（该场景下 keep-alive 连接需经 2s idle timeout 排空；graceful_shutdown.rs 同款场景同量级耗时）。二者为实测对照，非猜测。

## 3. 缺陷与遗留

- **缺陷: 无。** 未发现任何 Linux 平台缺陷，无阻塞项。
- 备注（方法学，非缺陷）: 逐点核验期间实测确认两点查询语义 —— ① `SELECT LAST(col) ... WHERE time 范围` 的 WHERE 被忽略、恒返回全序列最后一点（`rexdb-query/src/lib.rs` LAST 分支只调 `query_last`，不解析 WHERE）；② `GROUP BY TIME(...)` 仅支持 `1m/5m/15m/1h`。首次核验脚本因①报 71/72 MISS，修正方法后 74/74 全命中。此为 SQL 方言既有设计边界，与 H1~H10 改动无关（实测区分: 归档代码路径可见，且非本次改动引入项）。
- 测试机残留: 验证后所有 server 进程均已 TERM 退出（`no_stray_servers`）；VM 目录 `/root/rexdb-verify/` 保留全部原始日志（`check.log` / `test.log` / `gs.log` / `run_all.log` / `e2e/`）供复查。

## 4. 结论

`review/prod-hardening-round1-docs` @ `876ff70` 在干净 Linux 机上 **全部验收项 PASS**（check 0 err/0 warn、84/84、3/3、SIGTERM 189ms 退出码 0、74/74 确认写入重启后 100% 可查、二次信号立即退出），**可流转合入**（合入由 SHIPPER 执行）。
