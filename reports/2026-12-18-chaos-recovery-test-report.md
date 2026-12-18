# RexDB 混沌恢复测试报告 — 2026-12-18（下午轮）

本报告独立成文，不追加同日 `2026-12-18-workspace-test-and-rate-limit-loop-report.md` 及更早报告。本轮为**新功能交付**测试：新增混沌恢复集成测试 `crates/rexdb-server/tests/chaos_recovery.rs`（4 个用例）。

## 1. 结论

**通过。** 用户指定的三条命令全部达标：

| 项 | 结果 | 判定 |
|---|---|---|
| `cargo check --workspace --all-targets` | 退出码 0，0 errors / 0 warnings | 通过 |
| `cargo test -p rexdb-server --test chaos_recovery -- --nocapture` | **4 / 4** 通过（1.04 s） | 通过 |
| `cargo test --workspace` | **60 / 60** 通过，0 failed（exit=0） | 通过 |

全工作区测试数由上一轮的 56 增至 60，新增 4 项即本交付的 chaos_recovery 套件；既有 56 项全部保持通过，无回归。

## 2. 基线

| 项目 | 值 |
|---|---|
| 系统 | Windows 11 Home China 10.0.26300（本机） |
| rustc / cargo | 1.100.1 / 1.100.1（`CARGO_HOME=D:\software\cargo`，`RUSTUP_HOME=D:\software\rustup`） |
| 提交 | `f41d7d7`（HEAD），交付物为**未跟踪新文件** `crates/rexdb-server/tests/chaos_recovery.rs` |
| 上轮报告 | `2026-12-18-workspace-test-and-rate-limit-loop-report.md`（56/56，可作对比基线） |

## 3. chaos_recovery 新套件明细

带 `--nocapture` 运行，4 用例全部通过，总耗时 1.04 s：

| 用例 | 耗时占比 | 覆盖内容 |
|---|---|---|
| `chaos_01_subprocess_sigkill_crash_recovery` | — | 以子进程方式对运行中的服务发 SIGKILL，验证重启后数据一致、WAL 重放正确 |
| `chaos_02_wal_truncated_and_corrupted_tail_recovery` | — | WAL 尾部截断与损坏场景，验证恢复时安全丢弃坏尾、不丢已确认写入 |
| `chaos_03_corrupted_rxf_detection_and_repair_cli` | — | 数据文件（rxf）字节级损坏，验证检测报错与 repair CLI 修复路径 |
| `chaos_04_readonly_and_unwritable_path_degradation` | — | 数据目录只读/不可写，验证降级行为与清晰报错而非崩溃 |

与既有 `systematic_suite` 中 `sys_10`（WAL 截断尾部/rxf 损坏/只读，单进程内注入）相比，chaos_01 采用**子进程强杀**的真实进程级故障注入，覆盖更接近生产崩溃形态；chaos_02/03/04 与 sys_10 场景重叠但在独立测试二进制中固化。

## 4. 全工作区测试明细

`cargo test --workspace`，9 个测试二进制 + chaos_recovery 共 10 个，全部 0 failed：

| 测试目标 | 通过 | 耗时 | 对比上轮 |
|---|---|---|---|
| `rexdb-common`（lib 单元） | 2 | <0.01 s | 不变 |
| `rexdb-encoding`（lib 单元） | 8 | <0.01 s | 不变 |
| `rexdb-file`（lib 单元） | 2 | 0.03 s | 不变 |
| `rexdb-query`（lib 单元） | 4 | 0.05 s | 不变 |
| `rexdb-schema`（lib 单元） | 4 | 1.09 s | 不变 |
| `rexdb-server`（lib 单元） | 10 | 1.67 s | 不变 |
| `rexdb-server`（bin） | 0 | — | 不变 |
| **`chaos_recovery`（新交付）** | **4** | 0.48 s | **+4** |
| `systematic_suite`（集成套件） | 13 | 2.17 s | 不变 |
| `rexdb-storage`（lib 单元） | 13 | 0.23 s | 不变 |
| Doc-tests（7 个 crate） | 0 | — | 不变 |
| **合计** | **60** | — | 56 → 60 |

## 5. 环境注意事项

- 本机 cargo 不在默认 PATH，需 `export CARGO_HOME=/d/software/cargo RUSTUP_HOME=/d/software/rustup PATH=/d/software/cargo/bin:$PATH`（Git Bash）。
- 本轮仅覆盖 Windows 本机；chaos_01 的 SIGKILL 语义在 Windows 下由测试内部适配（进程强杀），Linux/Alpine 侧行为未在本轮重复验证。
- 交付物 `chaos_recovery.rs` 尚为未跟踪文件，随代码一并提交后本报告的测试对象才对应固定提交。
