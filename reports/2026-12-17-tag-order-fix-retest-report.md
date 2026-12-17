# RexDB 表模型 tag 顺序修复复测报告 — 2026-12-17

上一轮结果见 `reports/2026-12-17-m1-test-report.md` 第 21 节。

## 1. 结论

**通过：Windows 和 Linux 上两条命令都是 0 错误、0 警告，测试 42/42。** 上一轮失败的那个测试已修复，并且用户可见的问题（写入和查询的 tag 顺序不同会查不到设备）也确认解决。

| 命令 | Windows | Linux |
|---|---|---|
| `cargo check --workspace --all-targets` | 退出码 0，0 errors，0 warnings | 同左（强制全量，7 个 crate） |
| `cargo test --workspace -- --nocapture` | 退出码 0，**42 通过 / 0 失败** | 退出码 0，**42 通过 / 0 失败** |

实际执行时加了 `--no-fail-fast`，保证即使某个 crate 失败也能看到全部 crate 的结果。

## 2. 环境

| 项目 | Windows | Linux |
|---|---|---|
| 系统 | Windows 11 Home China 10.0.26300 | CentOS 7，内核 3.10.0-1160，8 vCPU，ext4 |
| rustc / cargo | 1.100.1 / 1.100.1 | 1.100.1 / 1.100.1 |
| 提交 | `67dbbc2` + 未提交改动 | 同左 |
| 测试临时目录 | 默认 | `TMPDIR=/root/rexdb_tmp`（ext4 本地盘） |

## 3. 测试分布（两个平台一致）

| crate | 通过 |
|---|---|
| `rexdb-common` | 2 |
| `rexdb-encoding` | 8 |
| `rexdb-file` | 2 |
| `rexdb-query` | 4 |
| `rexdb-schema` | 4 |
| `rexdb-server` | 9 |
| `rexdb-storage` | 13 |
| **合计** | **42** |

上一轮失败的 `test_m4_server_rbac_acl_enforcement` 单独连续跑 5 次，两个平台都是 5/5 通过。

## 4. 本轮代码改动

只改了 `crates/rexdb-schema/src/catalog.rs`（15:04）：`get_device` 先按原路径精确查找，查不到且路径是 `tbl::` 表模型路径时，按表的 `tag_columns` 顺序重排 tag 后再查一次（`canonicalize_table_path`）。其余文件与上一轮相同。

## 5. 用户可见行为的验证

测试只能说明那一条用例过了，所以我用一个临时 example 复现了上一轮的场景并补了几种边界情况（关闭 auth，跑完已删除）。Windows 上的结果：

| 操作 | 结果 |
|---|---|
| ILP 写入 `pv_plant,station=st01,inv=inv01` | 200，`written_points: 1`，`rejected: []` |
| 按输入顺序查询 `tbl::pv_plant/station=st01/inv=inv01` | **200**，value 55.5（上一轮是 400） |
| 按排序顺序查询 `tbl::pv_plant/inv=inv01/station=st01` | 200，value 55.5 |
| 查询含未知 tag 的路径 `tbl::pv_plant/line=x/inv=inv01` | 400 未注册（符合预期） |
| 查询缺一个 tag 的路径 `tbl::pv_plant/station=st01` | 400 未注册（符合预期） |
| 同一设备再写一条，按输入顺序查询 LAST | 200，返回第二条的值 66.6 |
| `/api/v1/schema` 里的设备数 | 1（两次写入没有产生重复设备） |

两种顺序都能查到，重复写入仍落在同一个设备上，未知或缺失的 tag 不会被错误匹配。

## 6. 遗留事项

以下来自上一轮报告，本轮代码没有涉及：

- ILP 写入接口在数据被拒绝时仍返回 200，只把被拒的行放进响应体的 `rejected` 数组。相关测试只断言状态码，发现不了“200 但全被拒绝”的情况。
- `admin/ttl` 接口接受请求体里的 `now_ms`，传一个很远的时间戳会立即删除全部过期数据（仅 Admin 可用）。
- 后台调度测试依赖真实时间（最多等 3 秒），在负载高的机器上可能偶发超时。
- `rexdb.conf.example` 里的优先级说明只在 `console` 一项上完整成立。

## 7. 说明

本轮没有改动任何项目代码。测试数与上一轮相同（42），没有新增测试专门覆盖“tag 顺序不同时查询”这个场景，目前靠原有测试和本次的手工验证。
