# RexDB 共享高性能服务器（.200 / CentOS 7）去噪性能基准测试方案（v3）

> **编制日期**：2026-12-18  
> **适用环境**：共享物理机/高配服务器（例如 CentOS 7 `.200`），存在其他业务后台进程与共享磁盘 I/O 噪声。  
> **核心原则**：不追求“绝对零负载”，而是通过**物理分核隔离 + 双介质对照剥离磁盘噪声 + 负载门控与 `vmstat` 脏样本剔除 + A/B 交错多轮中位数/IQR**，输出公正、可复现、可归因的基准结论；同时用 `.200` 上的 **Docker cgroup 限资源容器**替代低算力 Alpine VM 完成 B5/B6 边缘小内存硬限验证。
>
> **配套自动化脚本**：
> - 去噪编排与统计脚本：`scripts/perf_shared_host_runner.py`（纯 Python 3 标准库，零外部依赖）
> - 底层压测驱动：`scripts/perf_http_bench.py`
> - 容器化边缘硬限浸泡脚本：`scripts/run_docker_edge_soak.sh`

---

## 1. 四维去噪方法论与实验设计

### 1.1 物理隔离 CPU 与调度优先级
- **分核绑定（`taskset -c`）**：压测前先探测宿主机空闲物理核，将 `rexdb-server` 与 `perf_http_bench.py` 分别绑定至**互不重叠**的核集合（例如服务端 `4-7`、客户端 `8-11`），消除客户端与服务端争抢同一核造成的上下文切换与尾延迟放大。
- **可选调度提权**：在具备权限时（`sudo` / `CAP_SYS_NICE`），对服务端进程附加 `nice -n -5 ionice -c 2 -n 0`，降低被宿主机低优先级后台任务抢占引发的 P99 毛刺（无权限时脚本自动降级，不影响运行）。

### 1.2 双介质对照（`/dev/shm` 内存盘 vs 真实磁盘）
同一组压测参数交替在两种存储介质上运行：
1. **内存盘基线（`--shm-dir /dev/shm/rexdb_bench`）**：彻底剥离共享盘 `fsync` 与块设备队列竞争，直接暴露纯引擎 + WAL 序列化 + HTTP 协议栈的真实吞吐上限与锁竞争。
2. **真实磁盘基线（`--disk-dir /data/rexdb_bench` 或最空闲磁盘挂载点）**：反映真实落盘成本与宿主机共享盘环境下的实际端到端表现。

两者相减即可量化归因：
- `磁盘 I/O 贡献延迟 ≈ Median(disk P99) - Median(shm P99)`
- 若 `shm` 下 B4 读 QPS 恢复高位而 `disk` 下下降，说明瓶颈在磁盘 I/O 争用；若两者均偏低，说明瓶颈在引擎锁或缓存命中率。

### 1.3 负载门控 + `vmstat` 脏样本剔除 + A/B 交错统计
- **启动前负载门控（Load-Gated）**：每轮启动前检查 `/proc/loadavg` 的 1 分钟负载，要求 `load1 <= ncpu * 0.25`（可通过 `--max-load-ratio` 调整）；若超限则自动等待回落，避免在宿主机业务高峰期强行开跑。
- **全程噪声采集与脏样本标记**：压测期间后台以 1 秒粒度运行 `vmstat 1`（无 `vmstat` 时自动回退 `/proc/stat`），记录 `r`（运行队列）与 `wa`（I/O 等待百分比）。满足以下任一条件即标记为 **DIRTY（脏样本）** 并从干净统计中剔除（原始数据仍完整保留审计）：
  - 压测期间峰值 `wa > 15%`（可通过 `--max-wa` 调整）；
  - 压测前后 `load1` 突增超过 `ncpu * 0.5`（可通过 `--max-load-delta` 调整）；
  - 压测返回 `errors > 0` 或 `rejected_items > 0`。
- **A/B 交错轮跑（Interleaved）**：采用 `shm → disk → shm → disk → ...`（共 5~7 轮，即每种介质 5~7 个独立样本）而非连续跑完 A 再跑 B，抵消宿主机随时间推移的慢速负载漂移。
- **稳健统计量**：汇总时报告 **中位数（Median）** 与 **四分位距（IQR = Q3 - Q1）**，同时给出有效样本数（`clean / total`），拒绝单次极值或脆弱均值。
- **固定预热 + 全新目录**：每轮使用全新空数据目录，正式计时前先执行固定预热（默认 5 秒 ILP 写入预热），消除首次建表/冷缓存抖动与上一轮残余文件干扰。

### 1.4 Docker cgroup 替代低算力 Alpine VM（B5 / B6）
在 `.200` 上使用仓库自带的 `deploy/Dockerfile` 构建静态 `musl` 镜像，并通过 Docker cgroup 精确限制资源：
- `--cpus=2 --memory=512m --memory-swap=512m`（禁止 Swap 掩盖内存超限）
- 既保留物理机真实指令集与合理算力（消除此前 Alpine VM SSE3 慢 CPU 失真），又能在严格内存硬限下验证 RexDB 64 MB / 128 MB 预算的 OOM 免疫性与 RSS 收敛。

---

## 2. 执行步骤（在 `.200` 上可直接复制运行）

### Step 0：编译准入与宿主机空闲资源探测

```bash
# 1. 编译与全量回归准入（要求 0 warnings、60/60 PASS）
cargo check --workspace --all-targets
cargo test --workspace
cargo build --release --workspace --examples

# 2. 查看 CPU 核数、最空闲物理核与磁盘/内存盘空间
nproc
mpstat -P ALL 1 3 2>/dev/null || top -bn1 | head -n 20
df -h /dev/shm /tmp /data 2>/dev/null || df -h /dev/shm /tmp
```

> **选核建议**：根据 `mpstat -P ALL 1 3` 挑选 `%idle` 最高的两组互不重叠核（例如 16 核机选服务端 `4-7`、客户端 `8-11`；8 核机选服务端 `0-3`、客户端 `4-7`）。也可直接传 `--auto-pin` 让脚本采样 `/proc/stat` 自动选核。

---

### 实验 1：B2 Keep-Alive 写入 — 双介质交错对照（5 轮）

每轮 8 进程 × 500 批 × 200 行 × 6 列 = 480 万点，交替跑 `shm` 与 `disk` 各 5 轮（共 10 次独立运行）：

```bash
python3 scripts/perf_shared_host_runner.py \
  --suite b2 \
  --mode dual-media \
  --rounds 5 \
  --server-bin ./target/release/rexdb-server \
  --server-cpus 4-7 \
  --client-cpus 8-11 \
  --shm-dir /dev/shm/rexdb_bench_b2 \
  --disk-dir /tmp/rexdb_bench_b2 \
  --max-memory-mb 256 \
  --warmup-sec 5 \
  --max-load-ratio 0.25 \
  --max-wa 15 \
  --out-dir reports/perf-data/2026-12-18-host200-b2-dual
```

> 若具备 `sudo` 免密或 root 权限，可附加 `--boost-server` 自动对服务端启用 `nice -n -5 ionice -c 2 -n 0`。

---

### 实验 2：B4 混合读写 — 双介质交错对照（5 轮）

每轮 6 写 + 4 读并发持续 120 秒（后台 15 秒周期 Compaction，`--step-ms 100`），交替跑 `shm` 与 `disk` 各 5 轮，精确剥离共享盘对 B4 写 P99 与读 QPS 的影响：

```bash
python3 scripts/perf_shared_host_runner.py \
  --suite b4 \
  --mode dual-media \
  --rounds 5 \
  --duration 120 \
  --server-bin ./target/release/rexdb-server \
  --server-cpus 4-7 \
  --client-cpus 8-11 \
  --shm-dir /dev/shm/rexdb_bench_b4 \
  --disk-dir /tmp/rexdb_bench_b4 \
  --max-memory-mb 256 \
  --warmup-sec 5 \
  --max-load-ratio 0.25 \
  --max-wa 15 \
  --out-dir reports/perf-data/2026-12-18-host200-b4-dual
```

> 快速预演验证（每轮 30 秒 × 3 轮）可将 `--rounds 3 --duration 30` 先跑通，确认选核与挂载点无误后再跑 5 轮 × 120 秒正式基线。

---

### 实验 3（可选）：版本或参数 A/B 交错对照

用于对比两个构建产物（如基线二进制 A vs 优化二进制 B）或两种服务端参数，固定在同一介质（推荐先在 `/dev/shm` 去噪验证纯代码收益）：

```bash
python3 scripts/perf_shared_host_runner.py \
  --suite b4 \
  --mode ab-bins \
  --rounds 5 \
  --duration 60 \
  --server-bin-a ./target/release/rexdb-server-baseline \
  --server-bin-b ./target/release/rexdb-server-candidate \
  --label-a baseline \
  --label-b candidate \
  --work-dir /dev/shm/rexdb_bench_ab \
  --server-cpus 4-7 \
  --client-cpus 8-11 \
  --out-dir reports/perf-data/2026-12-18-host200-ab
```

---

### 实验 4：Docker cgroup 边缘限流与小内存浸泡（替代 Alpine VM 的 B6）

```bash
# 构建静态 musl 镜像并运行 64 MB 引擎预算 + 512 MB 容器硬限（禁 Swap）的 180 秒 HTTP 持续浸泡
bash scripts/run_docker_edge_soak.sh \
  --cpus 2 \
  --mem 512m \
  --max-memory-mb 64 \
  --duration 180 \
  --out-dir reports/perf-data/2026-12-18-host200-docker-b6
```

---

## 3. 输出产物与验收判据

`perf_shared_host_runner.py` 执行完成后会在 `--out-dir` 自动生成：
1. `summary.json`：每轮原始指标、每轮 `vmstat` 采样统计、`dirty` 标记与原因、全量与干净样本的 Median/IQR 汇总。
2. `summary.md`：可直接归档至 `reports/YYYY-MM-DD-host200-denoised-perf-report.md` 的 Markdown 报告，包含：
   - 宿主机规格、分核映射与门控参数；
   - 逐轮原始明细表（含 `wa_max%`、`load1`、`VmHWM` 与 `CLEAN/DIRTY` 状态）；
   - Clean 样本 Median & IQR 汇总表；
   - **双介质归因拆解表（`disk - shm`）**：直接展示纯引擎延迟 vs 共享盘 I/O 延迟占比。

### 验收判定标准
- **样本有效性**：每组至少保留 **≥ 3 个 CLEAN 样本**（若脏样本过多，需错峰或更换磁盘挂载点重跑）。
- **零丢数硬门槛**：所有样本均须满足 `errors == 0` 且 `rejected_items == 0`（B2 同时校验 `verified_written_rows == expected_rows`）。
- **性能参考目标（Clean Median）**：
  - B2 Keep-Alive（`disk`）：吞吐 ≥ 300K pts/s、P99 < 50 ms；
  - B4 混合读写（`shm` 纯引擎）：写 P99 < 50 ms、读 P99 < 15 ms；
  - B4 混合读写（`disk` 真实盘）：写 P99 < 80 ms（若仅 `disk` 超标而 `shm` 达标，即可定性为共享盘 fsync 噪声而非引擎缺陷）；
  - Docker B6（`--memory=512m --memory-swap=512m` + `--max-memory-mb 64`）：180 秒无 OOM Kill、零报错、RSS 锯齿收敛。
