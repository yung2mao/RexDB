# RexDB 性能压测与边缘长稳浸泡测试方案（v2）

> **配套脚本与基准**：
> - HTTP/ILP 综合压测驱动：`scripts/perf_http_bench.py`（纯 Python 3 标准库，支持 `--multiprocess` 绕开 GIL，且逐批严格校验 `written_points == expected_rows` 与 `rejected == []`）
> - 内核列存与压缩基准：`cargo run --release -p rexdb-file --example energy_bench`
> - 边缘低内存多轮浸泡基准：`cargo run --release -p rexdb-storage --example edge_memory_soak`（同时支持位置参数与 `REXDB_MAX_MEM_MB` / `REXDB_SOAK_ROUNDS` / `REXDB_SOAK_TTL_KEEP_ROUNDS`）

---

## 0. 开跑前强制准入回归（Step 0）

在启动任何性能基准前，必须在两台 Linux 机器上针对**当前最新代码（含 F1/F2/F3 HTTP 加固与 `edge_memory_soak` 参数化）**先跑通一遍准入复测（约 3~5 分钟）：

```bash
cargo check --workspace --all-targets   # 要求: 0 errors, 0 warnings
cargo test --workspace -- --nocapture   # 要求: 55/55 PASS（Alpine 可用交叉编译测试二进制执行）
```

---

## 1. 测试主机分工与硬件口径

| 主机角色 | 当前实际规格 | 承担测试模块 | 注意事项与口径说明 |
| :--- | :--- | :--- | :--- |
| **主机 A：云端基准机**（CentOS 7） | 8 vCPU / 31 GB / ext4（共享机器，基线 loadavg 约 1.5~2.2） | **B1** 内核吞吐与压缩比<br>**B2** HTTP/ILP 高并发写入（Keep-Alive vs 短连接同条件对照）<br>**B3** 能源查询延迟基准（冷/热态，`--multiprocess`）<br>**B4** 混合读写压测（120 秒） | **B1/B2/B3 重复跑 3 次取中位数**，并记录压测前后 `uptime` 负载；未装 GNU `time` 时使用 Python `getrusage` 或 `/proc/$PID/status` 的 `VmHWM` 采集峰值 RSS |
| **主机 B：Alpine 静态二进制机**（Alpine VM） | 4 vCPU / 7.8 GB / 50 GB（SSE3，磁盘约 113 MB/s，musl 静态链接） | **B5** 引擎低内存预算多轮浸泡（16 / 64 / 128 MB × 5 轮 + TTL）<br>**B6** 静态二进制 64 MB 预算 HTTP 持续浸泡（180 秒） | 已扩容，**无需缩回**；B5/B6 验证的是**引擎自身硬预算控制与 RSS 收敛**（报告中注明不代表 1 GB 小内存 OS OOM 压力）；CPU 仅 SSE3 且磁盘约 113 MB/s，数值仅作纵向对比；**必须**设 `TMPDIR=/root/tmp`（避开 tmpfs）并设 `ulimit -n 4096` |

---

## 2. 核心压测场景与执行命令

### 前置：构建 Release 产物

- **主机 A（CentOS 7 原生 Release）**：
  ```bash
  cargo build --release --workspace --examples
  ```
- **主机 B（Windows 交叉编译 musl 静态二进制上传，Alpine 上安装 `apk add python3`）**：
  ```bash
  RUSTFLAGS="-Clinker=rust-lld" cargo build --release --target x86_64-unknown-linux-musl -p rexdb-server
  RUSTFLAGS="-Clinker=rust-lld" cargo build --release --target x86_64-unknown-linux-musl -p rexdb-storage --example edge_memory_soak
  ```

---

### B1：内核 `.rxf` 吞吐与压缩比基线（主机 A，重复 3 次）

```bash
for r in 1 2 3; do
  echo "=== B1 Round $r ($(cat /proc/loadavg)) ==="
  ./target/release/examples/energy_bench
done
```

> 若已安装 GNU `time` 可加 `/usr/bin/time -v`；否则用 `getrusage` 脚本包装采集峰值 RSS。

---

### B2：HTTP/ILP 高并发写入 — Keep-Alive vs 短连接**严格同条件**对照（主机 A）

两组均使用**全新干净的数据目录 + 重启后的服务端 + 相同批次数**（8 进程 × 500 批 × 200 行 × 6 列 = **480 万点**，开启 `--multiprocess` 消除 GIL 干扰）：

```bash
# --- B2-a: Keep-Alive 开启 ---
rm -rf /root/rexdb_perf_b2_ka
./target/release/rexdb-server \
  --data-dir /root/rexdb_perf_b2_ka \
  --bind 127.0.0.1:16667 \
  --max-memory-mb 256 \
  --compact-interval-secs 30 &
SERVER_PID=$!
sleep 1

cat /proc/loadavg
python3 scripts/perf_http_bench.py ingest \
  --host 127.0.0.1 --port 16667 \
  --clients 8 --devices 100 --batch-rows 200 --batches 500 --fields 6 \
  --multiprocess --flush-after \
  --json-out /root/rexdb_tmp/b2_ingest_ka.json
grep -E "VmHWM|VmRSS" /proc/$SERVER_PID/status
cat /proc/loadavg
kill $SERVER_PID && wait $SERVER_PID 2>/dev/null || true

# --- B2-b: 短连接对照（全新数据目录 + 同等 500 批） ---
rm -rf /root/rexdb_perf_b2_close
./target/release/rexdb-server \
  --data-dir /root/rexdb_perf_b2_close \
  --bind 127.0.0.1:16667 \
  --max-memory-mb 256 \
  --compact-interval-secs 30 &
SERVER_PID=$!
sleep 1

cat /proc/loadavg
python3 scripts/perf_http_bench.py ingest \
  --host 127.0.0.1 --port 16667 \
  --clients 8 --devices 100 --batch-rows 200 --batches 500 --fields 6 \
  --multiprocess --no-keep-alive --flush-after \
  --json-out /root/rexdb_tmp/b2_ingest_close.json
grep -E "VmHWM|VmRSS" /proc/$SERVER_PID/status
cat /proc/loadavg
kill $SERVER_PID && wait $SERVER_PID 2>/dev/null || true
```

---

### B3：能源查询延迟基准 — 热态 vs 冷重启态（主机 A，`--multiprocess`）

复用 `B2-a` 落盘后的 `/root/rexdb_perf_b2_ka` 数据目录，开启 `--multiprocess` 避免单进程 GIL 成为微秒级 `LAST` 查询的瓶颈：

```bash
# B3-a: 冷重启态首次启动
./target/release/rexdb-server \
  --data-dir /root/rexdb_perf_b2_ka \
  --bind 127.0.0.1:16667 \
  --max-memory-mb 256 &
SERVER_PID=$!
sleep 1

python3 scripts/perf_http_bench.py query \
  --host 127.0.0.1 --port 16667 \
  --devices 100 --concurrency 8 --iterations 800 \
  --multiprocess \
  --json-out /root/rexdb_tmp/b3_query_cold.json

# B3-b: 热态（ReaderCache + LastValueCache 已预热）
python3 scripts/perf_http_bench.py query \
  --host 127.0.0.1 --port 16667 \
  --devices 100 --concurrency 8 --iterations 1600 \
  --multiprocess \
  --json-out /root/rexdb_tmp/b3_query_hot.json

kill $SERVER_PID && wait $SERVER_PID 2>/dev/null || true
```

---

### B4：高并发混合读写压测（主机 A，120 秒）

6 写并发 + 4 读并发 + 后台每 15 秒自动 Compaction；脚本会对**每一批写入严格校验 `written_points == 100` 且 `rejected == []`**：

```bash
rm -rf /root/rexdb_perf_b4
./target/release/rexdb-server \
  --data-dir /root/rexdb_perf_b4 \
  --bind 127.0.0.1:16667 \
  --max-memory-mb 256 \
  --compact-interval-secs 15 &
SERVER_PID=$!
sleep 1

python3 scripts/perf_http_bench.py mixed \
  --host 127.0.0.1 --port 16667 \
  --writers 6 --readers 4 --devices 100 --batch-rows 100 --fields 6 \
  --duration 120 \
  --json-out /root/rexdb_tmp/b4_mixed.json

grep -E "VmHWM|VmRSS" /proc/$SERVER_PID/status
kill $SERVER_PID && wait $SERVER_PID 2>/dev/null || true
```

---

### B5：边缘低内存多轮真浸泡（主机 B — Alpine VM）

每档跑 **5 轮**（1,080 万点 = 5 轮 × 216 万点）并开启 **TTL 滚动保留最近 2 轮**（`REXDB_SOAK_TTL_KEEP_ROUNDS=2`），每轮打印 `heap_live` / `heap_peak` / `active_files` / `ttl_dropped`，观测内存与文件数收敛：

```bash
export TMPDIR=/root/tmp
mkdir -p "$TMPDIR"
ulimit -n 4096

for mb in 16 64 128; do
  echo "=== Edge Multi-Round Soak: ${mb} MB (5 rounds, TTL keep 2) ==="
  REXDB_MAX_MEM_MB=$mb REXDB_SOAK_ROUNDS=5 REXDB_SOAK_TTL_KEEP_ROUNDS=2 ./edge_memory_soak
done
```

---

### B6：静态二进制 HTTP 持续浸泡（主机 B — Alpine VM，180 秒）

```bash
rm -rf /root/rexdb_perf_b6
./rexdb-server-musl \
  --data-dir /root/rexdb_perf_b6 \
  --bind 127.0.0.1:16667 \
  --max-memory-mb 64 \
  --compact-interval-secs 20 &
SERVER_PID=$!
sleep 1

python3 scripts/perf_http_bench.py soak-http \
  --host 127.0.0.1 --port 16667 \
  --clients 4 --devices 50 --batch-rows 100 --fields 6 \
  --duration 180 --sample-interval 5 \
  --json-out /root/tmp/b6_soak_64mb.json

grep -E "VmHWM|VmRSS" /proc/$SERVER_PID/status
kill $SERVER_PID && wait $SERVER_PID 2>/dev/null || true
```

---

## 3. 性能验收量化门槛（PASS / FAIL 标准）

将指标分为**硬门槛（任一不达标判 FAIL）**与**HTTP 观测基线（记录数据并作为下轮调优参照）**：

### 3.1 硬门槛（必须全部通过）

| 模块 | 验收项 | 量化门槛 |
| :--- | :--- | :--- |
| **Step 0** | 准入复测（双平台） | `cargo check` 0 errors / 0 warnings；`cargo test` **55/55 PASS** |
| **B1** | 内核单核写入吞吐（`energy_bench`） | **≥ 1.0 M pts/sec**（实测基线 10~17 M pts/sec） |
| **B1** | 能源数据集压缩比（LZ4） | 总压缩比 **≥ 10.0x**，纯数据压缩比 **≥ 15.0x** |
| **B1** | 50 设备 24h `15m` Rollup 查询 | **< 5.0 ms**；零解码 `LAST` **< 1.0 ms** |
| **B2 / B4 / B6** | 数据完整性与零静默丢数 | `errors == 0` 且 `rejected_items == 0` 且 `verified_written_rows == expected_rows`（B2） |
| **B5** | 边缘硬内存预算守卫（16 / 64 / 128 MB × 5 轮） | `Global Allocator Heap` 稳态 `live` 严格 **≤ 配置预算**，每轮 Compaction+TTL 后 `active_files` 收敛不发散 |
| **B6** | 64 MB 预算 180 秒 HTTP 持续浸泡 | `errors == 0`、`rejected_items == 0`、无单调内存泄漏（后半段 `heap_allocated_mb` 呈锯齿平稳） |

### 3.2 HTTP 端到端参考目标（主机 A，Keep-Alive + `--multiprocess`）

| 场景 | 参考目标（达标为优，未达标记录瓶颈） |
| :--- | :--- |
| **B2-a** HTTP/ILP 批量写入吞吐（8 并发，200 行×6 列/批） | **≥ 300K pts/sec**（且显著优于短连接对照组） |
| **B2-a** HTTP/ILP 写入 P99 延迟 | **< 50 ms** |
| **B3-b** 热态 `LAST` 查询（HTTP 端到端） | P50 **< 2 ms**，P99 **< 10 ms**，QPS **≥ 2,000** |
| **B3-b** 热态 `15m` 96 点曲线 / `COUNTER_DELTA`（HTTP 端到端） | P50 **< 5 ms**，P99 **< 20 ms** |
| **B4** 混合读写（Compaction 期间） | 读/写均 **0 errors**，读 P99 **< 30 ms**，写 P99 **< 80 ms** |

---

## 4. 测试报告交付要求

请输出至 `reports/YYYY-MM-DD-perf-benchmark-report.md`，包含：
1. **总体结论**（硬门槛逐项 PASS/FAIL 判定 + HTTP 参考目标达成情况）。
2. **双机环境与负载基线**（含压测前后 `loadavg`、主机 B 扩容说明及 SSE3/磁盘限制标注）。
3. **B1 ~ B6 实测数据汇总表**（B1/B2/B3 附 3 次重复中位数与范围，B2 附 Keep-Alive vs 短连接对比，B5/B6 附轮次/时间点内存与文件数收敛摘要）。
4. **发现的瓶颈与下一阶段优化建议**。
