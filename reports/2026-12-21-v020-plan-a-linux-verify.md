# v0.2.0 方案 A（`feat/v020-plan-a` @ `48e1258`）干净 Linux 机全量复验报告

- 日期：2026-12-21
- 执行人：TESTER（RexDB Orca 工作组）
- 任务来源：PM 消息 msg_d3b4221d7088
- 结论：**全部验收项 PASS**——构建 0 警告、全量单测 **110/110**（21 套件全 ok）、`graceful_shutdown` release 3/3；A1.1/A1.2/A2.1/A2.2/A2.3 端到端逐项达标；常驻 `rexdb-v0.1.0` 全程未受影响、测后健康 200。测试中发现并修复了两处**验证 harness 自身的 shell 引用 bug**（详见 §9，首轮出现的 "Device not registered" 假象经三轮定位确认为 harness 问题，非产品缺陷）。

## 1. 测试对象与环境

| 项 | 值 |
|---|---|
| 被测版本 | `feat/v020-plan-a` @ `48e1258`（git archive 上传，4 commit：6d313ff A1.1/A1.2 → 18ae33c A2.1 → 1a9369c A2.2 → 48e1258 A2.3） |
| 测试机 | 干净 Linux VM（CentOS 7，cargo 1.100.1，Docker Engine 26.1.4，SELinux Enforcing） |
| 目录纪律 | 全部临时文件位于 `/home/tests/RexDB/verify-v020-48e1258/`；服务端绑定 `127.0.0.1:16655`；测后整目录已删除（§8） |
| 红线遵守 | 常驻容器 `rexdb-v0.1.0`（6655 端口，数据 `/home/tests/RexDB/live-v0.1.0/data/`）全程未触碰（§8）；SSH 密码零回显 |
| 鉴权 | 全部端到端测试在 `--auth` 开启下进行（Basic 认证；admin=Admin global，rw_user=read+write global，tmp_u/hot_u=write global） |

## 2. 构建与全量单测（PASS）

| 验收项 | 命令 | 实测 | 判定 |
|---|---|---|---|
| 0 警告构建检查 | `RUSTFLAGS='-D warnings' cargo check --workspace --all-targets` | `CHECK_EXIT=0`，`Finished dev profile in 4.99s`（-D warnings 下 0 error 0 warning） | PASS |
| 全量单测 | `cargo test --workspace` | `TEST_EXIT=0`，**21 个测试套件全部 `test result: ok`，合计 110 passed / 0 failed** | PASS（预期 110/110） |
| Unix 专属关停测试 | `cargo test --release -p rexdb-server --test graceful_shutdown` | `GS_EXIT=0`，`3 passed; 0 failed`，2.22s | PASS |
| release 构建 | `cargo build --release -p rexdb-server` | `BUILD_EXIT=0`；SHA256 `1a22c28ff6b9d2da325529882eb77a2f184e7a3dc8b92b06c630581c364abacd`；2,292,264 字节 | PASS |

端到端全部使用该 release 二进制。

## 3. A1.1 — LAST 语义（PASS）

写入 `root.a1.dev` 11 点（temp=0.5..10.5，ts=`1765814400000` 起步长 10s，`rejected:[]` 核验）后逐一断言，另补两条重复时间戳单行：

| 断言 | 查询 | 实测 | 判定 |
|---|---|---|---|
| 无 WHERE | `SELECT LAST(temp) FROM root.a1.dev` | `{"timestamp":1765814600000,"value":9.9}`（dup 后最新点） | PASS |
| WHERE `time <= B+50000` | 同上 + WHERE | `{"timestamp":1765814450000,"value":5.5}`——**WHERE 过滤生效**（v0.1.0 会忽略 WHERE 返回 10.5） | PASS |
| 单点窗口 `>=B+50000 AND <=B+50000` | 同上 | `value=5.5` 精确 | PASS |
| 空范围 `time >= B+86400000`（无点） | 同上 | `{"timestamp":null,"value":null}`——**空结果，不补 0** | PASS |
| 重复 ts 取最新 | 写 `7.7` 后写 `9.9`（同 ts=B+200000），窗口查询 | `value=9.9`（后写覆盖） | PASS |
| 重启持久化 | graceful restart 后重查 | LAST 保持 9.9 | PASS |

## 4. A1.2 — 自定义 GROUP BY TIME 粒度（PASS）

写入 `root.a2.dev` 60 点（temp=0..59 整数，ts 10s 步长跨 10 分钟，`rejected:[]` 核验）：

| 断言 | 实测 | 判定 |
|---|---|---|
| `TIME(10s)` | 60 桶、每桶 count=1、avg=0,1,2,…（首桶 `{bucket_ts:1765814400000,count:1,avg:0}` 逐桶精确、桶 ts 10s 对齐） | PASS |
| `TIME(2m)` | 5 桶、每桶 count=12、avg=5.5/17.5/29.5/41.5/53.5（恰为 k·12+5.5）、min/max=0-11/12-23/24-35/36-47/48-59 | PASS |
| `TIME(1d)` | 1 桶 `count=60, min=0, max=59, avg=29.5, sum=1770` | PASS |
| `TIME(0m)` | HTTP **400** | PASS |
| `TIME(5x)` | HTTP **400** | PASS |
| 尾零小数批量旁证 | `a2f.dev` 60 点 temp=0.0..59.0（%.1f 格式）→ TIME(1d) count=60 avg=29.5 精确 | PASS |
| 重启持久化 | graceful restart 后 a2/a2f TIME(1d) 均保持 count=60 avg=29.5 | PASS |

（备注：`SELECT AVG(temp),COUNT(temp)` 逗号多列投影不支持，报 `Column not found`——与 v0.1.0 已知的投影限制一致，非本次新增缺陷；curve 响应每点自带 count/min/max/avg/sum，单列即可拿到全部统计。）

## 5. A2.1 — 用户 CLI 热管理（服务运行 + 并发写入期间，PASS）

并发写入（rw_user → `root.conc.dev`，80 batch × 50 行）全程运行中，外部 CLI 直接对同一 data-dir 执行：

| 步骤 | 实测 | 判定 |
|---|---|---|
| `list-users` | 4 用户 JSON（username/roles/disabled/status），**无 hash/salt/password 任何字段**（`grep -ciE 'hash\|salt'` = 0） | PASS |
| disable 前写入 | tmp_u 写入 200 | 基线 |
| `disable-user --username tmp_u` | `{"disabled":true,"already_disabled":false}`，**无需重启，下一次写入立即 401** | PASS（即时吊销） |
| `enable-user` | 恢复后写入 200 | PASS |
| `change-password` | 旧密码立即 401、新密码 200 | PASS |
| 并发写入不受影响 | 80 batch 全 200，错误 0，CLI 操作期间服务未中断；并发数据 LAST=3999 可查 | PASS |

（注：`create-user` 创建的新账号需一次重启生效——与任务书步骤一致，验收仅要求 disable/enable/change-password 热生效，均达标。）

## 6. A2.2 — Prometheus 暴露格式（PASS）

| 端点 | 实测 | 判定 |
|---|---|---|
| `GET /metrics`（admin） | `Content-Type: text/plain; version=0.0.4; charset=utf-8`；8 条 `# HELP` + 8 条 `# TYPE` + 23 行样本 | PASS |
| `GET /api/v1/metrics?format=prometheus` | 同 Content-Type；8 HELP + 8 TYPE | PASS |
| `GET /api/v1/metrics`（无参） | `Content-Type: application/json`，body 为原 JSON 指标 | PASS |
| write-only 账号 GET /metrics | **403**（鉴权对称：Read 权限门槛） | PASS |

## 7. A2.3 — 在线热备份 + 校验恢复（PASS）

并发写入进行中发起备份（`POST /api/v1/admin/backup {"target_dir":...}`）：

| 步骤 | 实测 | 判定 |
|---|---|---|
| Admin 备份 | 200：`files_copied:6, total_bytes:5849, duration_ms:12`；目录含 `backup_manifest.json`（v1，逐文件 sha256）+ MANIFEST/schema.wal/auth.wal/wal/tombstones.del/data | PASS |
| 非 Admin（rw_user） | **403** | PASS |
| 非空目标目录 | **409** | PASS |
| 备份时刻一致性（亮点） | 备份期间后台并发 20 batch（2000 行）写入 bk2：备份发起时恰完成 5 batch → 恢复库 bk2 **精确 count=500**（v=0..499，min/max/sum 全对），后 15 batch 正确地不在备份中 | PASS（快照语义精确） |
| 篡改检测 | 备份副本数据文件首字节改 1 字节 → `restore` 报 `Backup file SHA256 mismatch`（expected/actual 均打印），**退出码 1，目标目录零残留**（无半成品） | PASS |
| 正常 restore（目标目录不存在） | rc=0，files_restored=6 | PASS |
| 正常 restore（目标目录存在且为空） | rc=0，files_restored=6 | PASS |
| 恢复库 100% 可查 | 独立端口起恢复库：`root.bk.dev` 精确 count=500（备份前固定写入）；a1/a2 等备份时已落库数据可查；**账号随备份恢复**（admin /metrics 200） | PASS |

（注：恢复库上 hot_u 新密码写入 401 属预期——首轮 harness bug 致 change-password 未执行、密码未变，恢复库如实反映备份时刻的账号状态；A2.1 修复版重测已验证 change-password 全链路。）

## 8. 常驻容器保护与现场清理（确认）

- 红线遵守：全程未对 `rexdb-v0.1.0` 容器及其数据目录做任何操作；测试服务使用独立端口 16655。
- 测后确认：16655 无监听、verify 进程数 0；`/home/tests/RexDB/` 仅剩 `live-v0.1.0/`；`rexdb-v0.1.0` **Up，`0.0.0.0:6655`，`GET /health` = 200**；机器 load 0.16。

## 9. 验证 harness 事故披露（非产品缺陷，如实记录）

首轮端到端中 A1.1/A1.2 出现 `Schema mismatch: Device not registered` 假象。经三轮定位（变量矩阵 → 全新目录重放复现 → 触发条件隔离）确认**根因是验证脚本自身的 shell 引用 bug，与产品无关**：

1. 脚本生成 ILP body 的函数（位置参数 + awk 单引号拼接）在目标机 shell 下展开失败/产生空行，导致**写入请求本身被服务端拒绝**（`rejected: [{"error":"Invalid file format: Empty ..."}]`）；而我在首轮把写入响应重定向到了 `/dev/null`，未检查 `rejected` 数组。
2. 写入 200 但带 rejected 时，数据不落库、设备不注册——"Device not registered" 是**拒绝写入的自然结果**（铁证：向"a2"补写一条有效单行后 COUNT=1，原 60 点从未存在）。
3. 修复后 harness（python3 生成 body + 逐次写入核验 `rejected:[]`）在**全新 data 目录**上 A1.1/A1.2 全部 PASS（§3/§4），既有库对照矩阵 5/5 成功。
4. 次要 harness 问题：`"$X"`（整串引号变量）在远端当单命令名 → A2.1 首轮 CLI 全部未执行（已重测全绿，§5）。

**给后续测试的教训**（已记入个人 memory）：HTTP 200 不等于写入成功——每次写入必须核验响应体 `rejected:[]`；生成多行 ILP 一律用 python3，不用 shell 位置参数拼接。

## 附录：关键执行命令

- 构建/测试：`RUSTFLAGS='-D warnings' cargo check --workspace --all-targets`；`cargo test --workspace`；`cargo test --release -p rexdb-server --test graceful_shutdown`；`cargo build --release -p rexdb-server && sha256sum target/release/rexdb-server`
- 服务：`rexdb-server --data-dir <dir> --bind 127.0.0.1:16655 --max-memory-mb 512 --auth`
- 账号：`rexdb-server user --data-dir <dir> create-user|create-role|grant-role|grant|list-users|disable-user --username <u>|enable-user|change-password --username <u> --password <p>`
- 备份/恢复：`POST /api/v1/admin/backup {"target_dir":...}`；`rexdb-server restore --backup-dir <bk> --data-dir <dst>`
- A1 写入体由 python3 生成并逐次核验 `rejected:[]`；查询经由 Basic 认证 POST `/api/v1/query`
