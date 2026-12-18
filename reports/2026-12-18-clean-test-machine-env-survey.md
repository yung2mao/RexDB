# 干净测试机环境调查报告 — 2026-12-18

调查对象：本轮最小化生产验证（`docs/specs/2026-12-18-minimal-production-validation.md` 第 2 节）使用的干净测试机。
探测方式：`scripts/remote_exec.py`（paramiko 密码登录，S1 新增）执行只读命令；每条命令带超时。
**探测期间未安装任何软件、未写任何文件、未启停任何服务、未改动机器上任何已有内容。**
原始输出逐项归档在 `reports/perf-data/2026-12-18-clean-machine-env/`（该目录被 `.gitignore` 忽略，仅存本地；归档前已检查无密码、无带凭据的代理地址）。

## 登录用的用户名与端口

- 用户名 `root`，端口 `22`（首次登录即成功，符合「以首次登录成功为准」的约定）。
- 连接信息只从主工作区 `tmp/test-service.txt`（git-ignored）读取；密码不出现在本报告、脚本输出或任何归档文件中。

## 探测时间

- 2026-12-18 06:03:52Z ~ 06:05:45Z（UTC），即北京时间 14:03~14:05（与机器本地时区 Asia/Shanghai 一致，NTP 已同步）。
- 探测执行机：Windows 11 工作机（Git Bash + Python 3.9.21 + paramiko 5.0.0）。

## 环境调查表

以下除「对 S3、S4 的含义」一节外均为实测事实；单项原始输出见括号内的归档文件名。

| 项目 | 实测值 | 用的命令 |
|---|---|---|
| 主机名 / IP | `bert.localdomain`；`192.168.20.108`（ens18，/23，DHCP）；`172.17.0.1`（docker0） | `hostname; hostname -I`（17_identity.txt） |
| CPU 型号 | AMD EPYC 7543 32-Core Processor（宿主为 KVM 虚拟机，虚拟化类型：完全，AMD-V） | `lscpu`（01_cpu.txt） |
| vCPU 数 / 物理 / 超线程 | 16 vCPU，每核 1 线程（**无超线程**），1 插槽 16 物理核，主频 2799.998 MHz | `lscpu; nproc; grep -c ^processor /proc/cpuinfo` |
| 内存 | MemTotal 31 GiB（32,778,596 kB），MemAvailable ≈ 30.3 GiB，SwapTotal 15.7 GiB，SwapFree = SwapTotal（**未用**） | `free -h; egrep … /proc/meminfo`（02_memory.txt） |
| 磁盘（块设备） | `vda` 500G virtio 盘（MODEL 空），`rotational=1`（virtio 虚拟盘一律报 1，**不代表机械盘**）；`sr0` DVD | `lsblk -d -o NAME,SIZE,ROTA,TYPE,MODEL`（03_disk.txt） |
| 磁盘（分区与文件系统） | LVM：`/`（centos_bert-root，50G xfs，已用 5.3G / 余 45G）、`/home`（433G xfs，余 433G）、swap 15.8G；`/boot` 1G xfs。**根文件系统为 xfs（非 ext4）** | `lsblk; df -hT`（03_disk.txt） |
| 挂载选项 | `/` 与 `/home`：`rw,relatime,seclabel,attr2,inode64,noquota` | `findmnt; cat /proc/mounts`（04_mounts.txt） |
| `/dev/shm` | tmpfs 16G，**默认值 = 物理内存一半**，已用 0；选项 `rw,nosuid,nodev,seclabel` | `df -h /dev/shm; grep ' /dev/shm ' /proc/mounts`（05_shm.txt） |
| 当前负载 | load1/5/10 = 0.02 / 0.03 / 0.05，CPU 99.3% idle，`wa` 0%；**无常驻业务进程**（CPU 前列全部为内核线程） | `uptime; top -bn1; ps aux --sort=-%cpu`（06_load.txt） |
| 操作系统 / 内核 | CentOS Linux 7 (Core)；内核 `3.10.0-957.el7.x86_64`（2018-11-08 编译） | `cat /etc/os-release; uname -a`（07_os_kernel.txt） |
| Docker | 26.1.4（buildx v0.14.1、compose v2.27.1），`systemctl is-active docker` → active；overlay2 + xfs，**cgroup v1**，cgroupfs driver；容器 0 个（`docker ps` 空），镜像 1 个；Docker Root Dir `/home/docker-data` | `docker --version; docker info; docker ps`（08_docker.txt） |
| Docker registry-mirrors | `https://docker.1ms.run/`、`https://docker.m.daocloud.io/`、`https://dockerproxy.net/`（三个国内镜像） | `docker info`（08_docker.txt、14_proxy_pip.txt） |
| Rust 工具链 | cargo 1.100.1 / rustc 1.100.1（20ddd0171 2026-11-25）/ rustup 1.29.4；toolchain `stable-x86_64-unknown-linux-gnu`；**已装 target 仅 `x86_64-unknown-linux-gnu`，无 musl**；`~/.cargo/bin` 完整（含 rust-analyzer 等） | `cargo --version; rustup target list --installed; ls`（09_rust.txt） |
| cargo 镜像配置 | `~/.cargo/config.toml`：crates-io 替换为 `sparse+https://rsproxy.cn/index/`，`git-fetch-with-cli = true` | `cat ~/.cargo/config.toml`（09_rust.txt） |
| Python | Python 3.10.13（miniconda，`/opt/miniconda3/bin/python3`），pip 23.3，OpenSSL 3.0.17；pip 源 = 清华镜像 | `python3 --version; pip3 --version`（10_python.txt） |
| 外网：crates 系 | `https://crates.io/` → HTTP 403（Cloudflare 拦 UA，**可达**）；`https://index.crates.io/config.json` → **200**；`https://static.crates.io/` → 404（根路径无对象，**可达**）。全部 `curl_rc=0`，`--max-time 15` | `curl -s -o /dev/null -w …`（11_net_crates.txt） |
| 外网：Docker Hub | `https://registry-1.docker.io/v2/` → **curl_rc=7（连接失败，不可达）**；`https://auth.docker.io/token…` → **curl_rc=7（不可达）** | `curl …`（12_net_docker.txt） |
| 外网：rustup | `https://sh.rustup.rs` → **200**；`https://static.rust-lang.org/dist/channel-rust-stable.toml.sha256` → **200** | `curl …`（13_net_rustup.txt） |
| 代理 / 镜像环境变量 | `GOPROXY=https://goproxy.cn,direct`；无 HTTP(S)_PROXY；pip 用清华源；Docker 用上述三个 registry mirror | `env \| grep -i proxy; pip3 config list`（14_proxy_pip.txt） |
| 工具可用性 | taskset ✓ / vmstat ✓ / git ✓（miniconda 版）/ tar ✓ / curl ✓ / gzip ✓ / sha256sum ✓ / systemd-analyze ✓ / timeout ✓；**mpstat ✗**（无 sysstat） | `which …`（15_tools.txt） |
| 资源限制 | `ulimit -n` = 1024；`ulimit -u` = 127946；`fs/file-max` = 3,247,154 | `ulimit; cat /proc/sys/fs/file-max`（16_limits_sys.txt） |
| 透明大页 | `/sys/kernel/mm/transparent_hugepage/enabled` = **`[always]`**（THP 常开） | `cat …/enabled`（16_limits_sys.txt） |
| 时间同步 | 时区 Asia/Shanghai（CST +0800），NTP enabled + synchronized（systemd timedatectl） | `timedatectl`（16_limits_sys.txt） |
| SELinux | **Enforcing**（uid=0 root，unconfined_u 上下文） | `getenforce; id`（16_limits_sys.txt） |
| 运行时长 | up 1:50（约 6,631 s），开机不久的干净机器 | `uptime; cat /proc/uptime`（06/16） |

## 对 S3 的含义（准入与部署冒烟）

实测事实直接支持的部分：

1. **S3-E0 准入**：16 核 / 31 GB / 空闲机器，Rust 1.100.1 已装且与本机同版本，cargo rsproxy 镜像 + `index.crates.io`/`static.crates.io` 可达 → 源码上传后远端编译的依赖拉取链路是通的。工具链齐全（tar/gzip/sha256sum/git）。
2. **musl 静态构建（S3 第 4 步）**：`rustup target add x86_64-unknown-linux-musl` 所需的 `static.rust-lang.org` 可达（200）。但 **musl target 未安装**，且机器上没有 musl-gcc（未实测，属推测：CentOS 7 默认无）；若 `deploy/build-linux-musl.sh` 依赖系统 musl-gcc 而非 rust-lld，需要先确认（本机 Alpine VM 经验是 rust-lld 可独立完成 musl 链接，供参考）。
3. **Docker（S3 第 5 步）**：Docker 26.1.4 运行中、cgroup v1 + overlay2 可用；**但 Docker Hub 直连不可达（rc=7）**，`docker build` 拉取 `FROM alpine` 等基础镜像只能走已配置的三个国内 mirror 或本地导入。mirror 可用性未实测（探测只确认了配置存在），S3 首轮应先做一次镜像拉取探测。
4. **systemd（S3 第 6 步）**：`systemd-analyze` 存在 ✓；systemd 为 CentOS 7 自带版本。
5. **风险项（S3 需注意）**：SELinux **Enforcing** —— Docker 挂载卷与 systemd 服务的文件上下文可能受限（影响程度未实测，属推测，遇 `Permission denied` 时先查 `audit.log`）；内核 3.10 较老，若 deploy 模板依赖新内核特性需在 S3 验证。

## 对 S4 的含义（性能基准与归因）

1. **核数与绑核**：16 vCPU ≥ 8 → 按 S4 前置沿用服务端 4 核 + 客户端 4 绑核；`taskset` 可用 ✓。`mpstat` 缺失但 runner 已有 `/proc/stat` 回退 ✓（`vmstat` 也在）。核数比 .200 的 8 vCPU 多一倍：`--max-load-delta-ratio` 的默认阈值随 ncpu 变大（16×0.5=8.0），B4 自身稳态负载（约 8~9）接近该阈值，**可能仍需沿用 0.9**（推测，待 E2 实测）。
2. **双介质**：`/dev/shm` 16G tmpfs（内存一半，默认配置）满足 B4 内存盘组；真实盘组落在 xfs（`/tmp` 在根分区）。**注意：xfs + virtio 虚拟盘与 .200 的 ext4 共享盘 fsync 行为不可直接横向对比**（实测差异：文件系统不同、虚拟盘 rotational 标志固定为 1 不代表真实介质类型）。
3. **机器空闲**：load 0.02、无常驻业务、无 swap 使用、THP `always`（这一项对延迟分布的影响无法关闭——`never` 需改系统设置，本次探测不动机器，S4 如需关闭须先征得用户同意）。与 .200 的「共享噪声」环境完全不同，CLEAN 率预期显著提高（推测）。
4. **ulimit -n 1024**：对 B2/B4（十来个连接）与 Docker B6 足够；若后续要做更高并发（数百连接）需调高（当前不改）。
5. **失败记录闭环**：D8 的读失败分类（S1 新增 `failures` 机制）在干净机上预期为全 0；如出现失败，逐条记录会直接给出 HTTP 状态 / 连接重置 / 超时的分类。

## 实测事实与推测的区分说明

- 上文标注「推测」的判断：mirror 实际可拉取、musl-gcc 是否存在、load-delta 阈值是否需 0.9、SELinux 对部署的实际影响、CLEAN 率预期、THP 对延迟的影响幅度。
- 其余均为单次实测值；除特别说明外，探测只读、未复测（负载类数值如 load/idle 只代表探测时刻）。
