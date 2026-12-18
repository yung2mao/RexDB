# RexDB Alpine 测试虚拟机配置复查报告（2026-12-17）

目的：复查测试虚拟机的当前配置。上一份报告 `2026-12-17-alpine-vm-feasibility-test-report.md` 记录的是变更前的配置，本文件只记录复查结果，未重跑测试。

## 1. 结论

虚拟机在两次检查之间**被扩容并重启过**（复查时 uptime 8 分钟）。CPU、内存、磁盘都变了，以下三项**没有变**，之前的注意事项仍然成立：

- sshd 仍是 `AllowTcpForwarding no`，不能做端口转发。
- `ulimit -n` 仍是 soft 1024 / hard 4096。
- `/tmp` 仍是 tmpfs（随内存扩到 3.9 GB），跑测试仍需把 `TMPDIR` 指到磁盘目录。

之前装的工具链和 `/root` 下的文件都还在。

## 2. 变更对比

| 项目 | 首次检查 | 本次复查 |
|---|---|---|
| CPU | 2 vCPU | **4 vCPU** |
| 内存 | 966 MB | **7946 MB（约 7.8 GiB）** |
| 根分区 | 5.6 GB（ext4） | **47.0 GB（ext4）** |
| 磁盘总容量 | — | 50 GB（`/dev/vda`，virtio-blk） |
| swap | 1.9 GB | 1.9 GB（`/dev/vda2` 分区，未变） |
| `/tmp`（tmpfs） | 482 MB | 3.9 GB |
| 内核 | `6.12.122-0-lts` | 未变 |
| `ulimit -n` | 1024 / 4096 | 未变 |
| sshd 端口转发 | 禁用 | 未变 |
| apk 源的 rust | 1.87.0 | 未变 |

## 3. 当前完整配置

### 3.1 主机

| 项目 | 值 |
|---|---|
| 连接 | `192.168.30.7:2222`，用户 `root` |
| 操作系统 | Alpine Linux v3.22.8（musl libc） |
| 内核 | `6.12.122-0-lts` x86_64 |
| 虚拟化 | QEMU i440FX；设备为 `virtio-blk`、`virtio-net`、`virtio-pci` |
| 启动参数 | `quiet rootfstype=ext4 initrd=initramfs-lts` |
| 运行服务 | `sshd`、`crond`、`ntpd`、`acpid` |

### 3.2 CPU

| 项目 | 值 |
|---|---|
| 型号 | `QEMU Virtual CPU version 2.5+` |
| 数量 | 4 |
| 主频 | 2799.994 MHz（虚拟机内可见值） |
| 缓存 | 512 KB |
| 指令集 | 最高到 SSE3（`pni`）。**没有** SSSE3、SSE4.1、SSE4.2、AVX、AVX2、AES-NI |

这是 QEMU 的默认 CPU 型号（`qemu64` 一类），只暴露基础 x86-64 指令集。含义：

- 只能运行基线 x86-64 二进制。`x86_64-unknown-linux-musl` target 就是基线，所以交叉编译产物可以运行。
- CRC32、压缩、哈希等依赖 SSE4.2 / AVX / AES-NI 的路径都会走软件回退，**这台机器上的性能数据不能代表真实硬件**。

### 3.3 内存

| 项目 | 值 |
|---|---|
| 总量 | 8136556 kB（7946 MB） |
| 复查时可用 | 7684 MB |
| swap | 1978364 kB（`/dev/vda2`），未使用 |
| 透明大页 | `[always]` |
| `vm.overcommit_memory` | 0 |
| `vm.swappiness` | 60 |
| `vm.max_map_count` | 65530 |

### 3.4 磁盘

| 项目 | 值 |
|---|---|
| 磁盘 | `/dev/vda` 50 GB，virtio-blk，I/O 调度器 `none`，`rotational=1` |
| 分区 | `vda1` 300 MB `/boot` ext4；`vda2` 1.9 GB swap；`vda3` 47.8 GB `/` ext4（`rw,relatime`） |
| 根分区使用 | 已用 1.0 GB，可用 44.0 GB（2%） |
| inode | 3113024 个，已用 10390 |
| 挂载选项 | `relatime`，未启用 `noatime` |
| 写入实测 | `dd` 512 MB + `fsync`：**112.7 MB/s** |
| 读取实测 | `dd` 512 MB `iflag=direct`（缓存已热）：**1.4 GB/s** |

写入吞吐约 113 MB/s，对写密集的测试是比 CPU 更明显的瓶颈。读取值是缓存命中后的结果，不代表冷读性能。

### 3.5 tmpfs

| 挂载点 | 大小 | 用途 |
|---|---|---|
| `/tmp` | 3.9 GB | `nosuid,nodev`，写进去的数据占内存 |
| `/dev/shm` | 3.9 GB | 共享内存 |
| `/run` | 1.6 GB | 运行时状态 |

### 3.6 内核网络与文件限制

| 参数 | 值 |
|---|---|
| `fs.file-max` | 811046 |
| `net.core.somaxconn` | 4096 |
| `net.ipv4.tcp_max_syn_backlog` | 512 |
| `net.ipv4.ip_local_port_range` | 32768~60999 |
| `net.ipv4.tcp_congestion_control` | `cubic` |
| `net.core.rmem_max` / `wmem_max` | 212992 / 212992 |
| `kernel.pid_max` | 32768 |
| `kernel.threads-max` | 63391 |
| `fs.aio-max-nr` | 65536 |

### 3.7 用户态限制（root 登录 shell）

| 项目 | 值 |
|---|---|
| `ulimit -n` | soft **1024** / hard **4096** |
| `ulimit -u` | 31695 |
| `ulimit -c` | 0（不生成 core） |

`/etc/limits.conf` 没有自定义条目。通过 SSH 启动的 RexDB 服务会继承 soft 1024。

### 3.8 网络与时间

| 项目 | 值 |
|---|---|
| `eth0` | `10.0.2.15/24`，MTU 1500，NAT |
| 网关 / DNS | `10.0.2.2` / `10.0.2.3` |
| 时区 | **UTC**（`TZ` 为空，无 `/etc/timezone`） |
| 时间同步 | `ntpd -N -p pool.ntp.org -n` 在运行 |

本机是 UTC+8，VM 上所有时间戳和日志都比本机慢 8 小时，对照日志时要换算。

### 3.9 sshd

| 项目 | 值 |
|---|---|
| `Port` | 22（宿主映射 2222） |
| `PermitRootLogin` | yes |
| `AllowTcpForwarding` / `GatewayPorts` | no / no |
| `X11Forwarding` | no |
| `MaxSessions` / `MaxStartups` | 10 / `10:30:100` |
| SFTP | `internal-sftp`，可用 |

### 3.10 已安装软件

- 包总数 125。
- 首次检查时装的 `build-base`、`rust`、`cargo` 仍在：`rustc 1.87.0`、`cargo 1.87.0`、`gcc 14.2.0`。
- **未安装**：`git`、`curl`、`python3`、GNU `time`、`docker`。

## 4. 首次检查遗留的文件

`/root` 下全部还在：`rexdb/`（源码 + `target`）、`rexdb-server-musl`、`linux-tests/`、`linux-tests.tar.gz`、`rexdb-src.tar.gz`、`rexdb-smoke/`、`rexdb-tunnel/`、`rexdb_data/`、`tmp/`、`build-debug.log`、`test-*.log`。重启后没有残留的 RexDB 或 cargo 进程。

## 5. 对测试的影响

1. **内存不再是限制**：7.8 GB 可以跑之前受限的大内存用例和 soak 测试。首次报告里“内存只有 966 MB”的限制作废。
2. **文件描述符上限仍是 1024**：现在这是最可能先撞到的限制。跑多文件并发用例前要在启动命令里加 `ulimit -n 4096`（root 可提到 hard 上限；再高需要改 `/etc/limits.conf`）。
3. **CPU 没有现代指令集**：功能测试不受影响，性能和基准测试的结果只能做纵向对比，不能当真实硬件数据。
4. **磁盘写入约 113 MB/s**：写吞吐相关的用例会受它限制。
5. **仍不能做端口转发**：测试依然只能在 VM 上执行。
6. **时间是 UTC**：对照本机日志要加 8 小时。
7. **`/tmp` 是 tmpfs**：3.9 GB 以内的写入会直接吃内存，仍建议 `TMPDIR` 指到磁盘。

## 6. 本次操作

只做了只读检查，外加一次磁盘读写测试（在 `/root` 写入并删除了一个 512 MB 临时文件）。没有安装或卸载软件，没有改任何配置，没有重跑测试。首次报告里的 55/55 是在旧的 2 核 / 966 MB 配置下跑的，新配置下尚未重跑。
