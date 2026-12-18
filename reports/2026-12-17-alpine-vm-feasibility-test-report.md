# RexDB Alpine 测试虚拟机可用性验证报告（2026-12-17）

目的：确认 `tmp/test_service.txt` 提供的 Linux 虚拟机能否用于 RexDB 测试，并确定可行的编译与执行方式。

## 1. 结论

**可以用。** 三条路都实测通过：

| 验证项 | 结果 |
|---|---|
| SSH 连接 | 通过（root，端口 2222） |
| VM 上安装工具链并原生编译 | 通过：`apk add build-base rust cargo` 成功，debug 构建 289 s，0 error，未用 swap |
| 本机交叉编译 musl 二进制，VM 上运行 | 通过：release 服务端 27 s 编出，冒烟测试全部成功 |
| 本机交叉编译测试，VM 上执行 | 通过：8 个测试二进制共 55 个用例，55/55 通过 |
| 本机经 SSH 隧道直连 VM 服务端口 | **不可用**：sshd 配置为 `AllowTcpForwarding no` |

推荐方式：**本机交叉编译（rust-lld + musl target），上传二进制到 VM 执行**。编译快，不占 VM 的 CPU 和内存。

## 2. 虚拟机环境

| 项目 | 值 |
|---|---|
| 连接 | `192.168.30.7:2222`，用户 `root`（凭据在 `tmp/test_service.txt`） |
| 操作系统 | Alpine Linux v3.22.8（musl libc） |
| 内核 | `6.12.122-0-lts`，x86_64 |
| 虚拟化 | QEMU i440FX（`Standard PC (i440FX + PIIX, 1996)`） |
| CPU | 2 vCPU |
| 内存 | 966 MB，另有两个 swap 共 1.9 GB |
| 磁盘 | `/dev/vda3` 5.6 GB；初始已用 154 MB，验证结束后已用 1010 MB，剩余 4.3 GB |
| `/tmp` | **tmpfs，482 MB（占内存）** |
| `ulimit -n` | soft 1024 / hard 4096 |
| 网络 | NAT，`eth0 10.0.2.15/24`；仅 22 端口映射到宿主 2222；可访问外网（apk、crates.io 均正常） |
| 初始已装工具 | 仅 `wget`、`tar`；无 gcc、git、python3、curl、docker |
| sshd | `AllowTcpForwarding no`，`GatewayPorts no` |

## 3. 验证过程与结果

### 3.1 VM 上安装工具链并原生编译

- `apk add build-base rust cargo`：33 个包，安装后系统共 793 MB。
- 版本：`rustc 1.87.0 (17067e9ac 2025-05-09) (Alpine Linux 1.87.0-r1)`、`cargo 1.87.0`、`gcc 14.2.0`。
- 源码以 tar 包上传到 `/root/rexdb`，执行 `cargo build -p rexdb-server`（debug）。
- 结果：`EXIT=0 ELAPSED=289s`，`Finished dev profile in 4m 49s`，0 error。编译过程中 rustc 单进程 RSS 约 200~310 MB，系统最高已用 375 MB，swap 使用为 0。
- 产物：`/root/rexdb/target/debug/rexdb-server`，19.7 MB。`target/` 共 183 MB。

限制：apk 源里的 rust 是 **1.87.0**，本机是 **1.100.1**。当前代码在 1.87 下能编过（仅验证了 debug 服务端构建，未在 VM 上跑原生 `cargo test`）。要用 1.100 需在 VM 上另装 rustup，本次未做。

### 3.2 本机交叉编译（Windows → x86_64-unknown-linux-musl）

本机改动：`rustup target add x86_64-unknown-linux-musl`（仅新增一个 target，可用 `rustup target remove` 撤销）。

项目依赖全部为纯 Rust（`Cargo.lock` 共 20 个 crate，无 C 依赖），工具链自带 `rust-lld`，不需要额外安装交叉编译器：

```bash
export PATH="/d/software/cargo/bin:$PATH" CARGO_HOME=/d/software/cargo RUSTUP_HOME=/d/software/rustup
RUSTFLAGS="-Clinker=rust-lld" cargo build --release --target x86_64-unknown-linux-musl -p rexdb-server
RUSTFLAGS="-Clinker=rust-lld" cargo test --no-run --release --target x86_64-unknown-linux-musl
```

- 不加 `RUSTFLAGS` 时报 `linker cc not found`；加上后通过。
- 服务端 release 构建 27 s，产物 `rexdb-server` 2.0 MB，静态链接。
- 测试可执行文件构建 43 s，共 9 个（7 个 crate 单测 + `main.rs` 单测 + `systematic_suite`）。

### 3.3 冒烟测试（交叉编译二进制，VM 上运行）

启动：`/root/rexdb-server-musl --data-dir /root/rexdb-smoke --bind 127.0.0.1:6667`

| 步骤 | 请求 | 响应 |
|---|---|---|
| 健康检查 | `GET /health` | 200，`{"status":"ok",...,"disk_mode":"Normal"}` |
| 写入 | `POST /api/v1/write/ilp`，2 个点 | `{"written_points":2,"rejected":[]}` |
| 查询 | `POST /api/v1/query`，`SELECT LAST(value) FROM vm.test.metric` | `{"type":"last","timestamp":1765814405000,"value":43}` |
| 指标 | `GET /api/v1/metrics` | 200，`global_allocator_active:true` |
| 关停 | `SIGTERM` | 进程正常退出 |

数据目录生成了 `MANIFEST`、`schema.wal`、`auth.wal`、`tombstones.del`、`wal/wal_000001.wal`。

注意：`rexdb-server` 没有 `--help` 选项，传 `--help` 会直接启动服务（本次误启动过一次，已清理，默认数据目录 `/root/rexdb_data` 因此生成）。

### 3.4 测试套件（交叉编译二进制，VM 上执行）

执行时设置 `TMPDIR=/root/tmp`（磁盘），避免测试临时文件落到 tmpfs 占内存。使用 release profile。

| 测试二进制 | 结果 | 耗时 |
|---|---|---|
| `rexdb_common` | 2 passed / 0 failed | 0.02 s |
| `rexdb_encoding` | 8 passed / 0 failed | 0.05 s |
| `rexdb_file` | 2 passed / 0 failed | 0.09 s |
| `rexdb_schema` | 4 passed / 0 failed | 1.22 s |
| `rexdb_storage` | 13 passed / 0 failed | 1.70 s |
| `rexdb_query` | 4 passed / 0 failed | 0.34 s |
| `rexdb_server` | 9 passed / 0 failed | 4.27 s |
| `systematic_suite` | 13 passed / 0 failed | 4.52 s |
| **合计** | **55 passed / 0 failed** | — |

各二进制退出码均为 0，日志中无 `FAILED`、`panicked`。

## 4. 代码版本

- HEAD：`9c4c85d feat(schema,storage,server): backtick escaping, 65535 cols, ...`
- 上传的是**工作区现状**（含未提交、未跟踪文件），不是 `9c4c85d` 的干净检出。其中包含未跟踪的 `crates/rexdb-server/tests/systematic_suite.rs`。
- 测试期间未修改任何项目代码。

## 5. 这台机器的限制

1. **内存只有 966 MB**：1 GB 级别的 soak 或大数据量测试会受限，需要更大的内存或依靠 swap。
2. **`/tmp` 是 tmpfs**：写 `/tmp` 的测试数据实际占内存。跑测试必须设 `TMPDIR` 到磁盘目录。
3. **文件描述符上限 1024（soft）/ 4096（hard）**：多文件并发场景可能撞到，需要在报告里记录。
4. **SSH 不能做端口转发**：本机无法直连 VM 上的 RexDB 端口。访问方式只能是「在 VM 上用 `wget` 发请求」或「把测试程序上传到 VM 执行」。如需直连，要么改 sshd 的 `AllowTcpForwarding`，要么让虚拟化管理端加端口映射。
5. **apk 源的 rust 是 1.87**：与本机 1.100 有版本差。
6. **磁盘 5.6 GB**：装完工具链后剩 4.3 GB。
7. **没有 curl、python3、GNU time**：需要时用 `apk add curl python3 time`。本次未安装。

## 6. 本次留下的改动

本机：

- rustup 新增 target `x86_64-unknown-linux-musl`。
- 新增构建目录 `target/x86_64-unknown-linux-musl/`。
- `tmp/` 下新增：`vmssh.py`（SSH 执行 / 上传脚本，凭据从 `tmp/test_service.txt` 读取）、`rexdb-src.tar.gz`、`linux-tests/`、`linux-tests.tar.gz`。

VM（`/root`）：

- apk 包：`build-base`、`rust`、`cargo` 及其依赖。
- 文件：`rexdb/`（源码 + `target`，183 MB）、`rexdb-server-musl`、`linux-tests/`、`linux-tests.tar.gz`、`rexdb-src.tar.gz`、`rexdb-smoke/`、`rexdb-tunnel/`、`rexdb_data/`、`tmp/`、`build-debug.log`、`test-*.log`。

以上 VM 文件可用 `rm -rf` 删除，apk 包可用 `apk del rust cargo build-base` 卸载。

## 7. 建议的后续用法

- 日常测试：本机交叉编译测试二进制，上传后用 `TMPDIR=<磁盘目录>` 执行。
- `docs/LINUX_TEST_PLAN.md` 里依赖 `/usr/bin/time -v`、`curl` 的步骤，在这台机器上要先 `apk add time curl`。
- `systematic-test-plan.md` 中对内存或文件数有要求的用例，在这台机器上执行前先确认资源是否够。
