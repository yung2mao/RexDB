# RexDB 工作区测试与限流稳定性循环报告 — 2026-12-18

本报告独立成文，不追加 2026-12-17 的主报告。执行内容为用户指定的三条命令：全工作区编译检查、全工作区测试、`test_m4_server_tenant_rate_limiting` 连续 10 轮稳定性循环。

## 1. 结论

**通过。** 三项全部达标：

| 项 | 结果 | 判定 |
|---|---|---|
| `cargo check --workspace --all-targets` | 退出码 0，0 errors / 0 warnings（3.10 s） | 通过 |
| `cargo test --workspace` | 9 个测试二进制 **56 / 56** 通过，0 failed | 通过 |
| `test_m4_server_tenant_rate_limiting` × 10 | **10 / 10** 全部 PASS，每轮均稳定 `1 passed`，无 flaky | 通过 |

## 2. 基线

| 项目 | 值 |
|---|---|
| 系统 | Windows 11 Home China 10.0.26300（本机） |
| rustc / cargo | 1.100.1 / 1.100.1（`CARGO_HOME=D:\software\cargo`，`RUSTUP_HOME=D:\software\rustup`） |
| 提交 | `f41d7d7`（工作区 clean） |
| 备注 | 本会话 shell 默认 PATH 无 cargo，需显式注入上述两个环境变量 |

## 3. 编译检查

```
cargo check --workspace --all-targets
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 3.10s
```

0 errors、0 warnings。

## 4. 全工作区测试

`cargo test --workspace` 各二进制明细（0 failed，合计 56）：

| 测试目标 | 通过 / 总数 | 耗时 |
|---|---|---|
| `rexdb-common`（lib 单元） | 2 / 2 | <0.01 s |
| `rexdb-encoding`（lib 单元） | 8 / 8 | <0.01 s |
| `rexdb-file`（lib 单元） | 2 / 2 | 0.03 s |
| `rexdb-query`（lib 单元） | 4 / 4 | 0.05 s |
| `rexdb-schema`（lib 单元） | 4 / 4 | 1.15 s |
| `rexdb-server`（lib 单元） | 10 / 10 | 1.86 s |
| `rexdb-server`（bin） | 0 / 0 | — |
| `systematic_suite`（集成套件） | 13 / 13 | 2.58 s |
| `rexdb-storage`（lib 单元） | 13 / 13 | 0.23 s |
| Doc-tests（7 个 crate） | 0 / 0 | — |

与 2026-12-17 报告的 55 项相比多出 1 项：`rexdb-server` 单元测试 9 → 10，即 `test_m4_server_tenant_rate_limiting`（随 `13169cb` 确定性限流器引入）。集成套件 13 组用例全部通过（sys_01 ~ sys_13）。

## 5. 限流测试稳定性循环

用户指定命令（PowerShell 形式 `1..10 | ForEach-Object { ... }`）在本会话 bash 下等价执行为 10 次串行单测运行：

```
for i in $(seq 1 10); do cargo test -p rexdb-server test_m4_server_tenant_rate_limiting; done
```

结果：

| 轮次 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| 结果 | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS | PASS |

每轮输出均为 `test result: ok. 1 passed; 0 failed`，连续 10 轮无偶发失败，限流行为确定性可复现。

## 6. 环境注意事项

- 本机 cargo 未在默认 PATH 中，后续会话需 `export CARGO_HOME=/d/software/cargo RUSTUP_HOME=/d/software/rustup PATH=/d/software/cargo/bin:$PATH`（Git Bash）或等效 PowerShell 设置。
- 本轮仅覆盖 Windows 本机；未在本轮重复 Linux/Alpine 侧验证（此前 2026-12-17 各轮报告已覆盖）。
