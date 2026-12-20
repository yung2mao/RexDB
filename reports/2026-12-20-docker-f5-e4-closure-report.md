# Docker 闭环验证报告 — F5 部署冒烟 + E4/D6 边缘浸泡（基线 v0.1.0 @ `211bee5`）

- 日期：2026-12-20
- 执行人：TESTER（RexDB Orca 工作组）
- 任务来源：PM 消息 msg_d675e7de6c72（补跑 v0.1.0 遗留的 F5 / E4-D6 两项 Docker 验证）
- 结论：**F5 PASS（构建、持久化重启、受限写入三项全绿）；E4/D6 PASS（180s 全程零 OOM、零错误、RSS 收敛稳定）**。前轮 F5 SKIP 的根因（docker pull 停滞）经离线镜像导入 + 容器内网络探测确认已解除。

## 1. 测试对象与环境

| 项 | 值 |
|---|---|
| 被测基线 | `v0.1.0` @ `211bee5`（git archive 上传，未改 `crates/`、`deploy/`、`README.md`） |
| 分支 | `test/docker-f5-e4-closure`（仅提交本报告与数据） |
| 测试机 | 干净 Linux VM（CentOS 7，8 CPU，50G/434G 盘）；Docker Engine **26.1.4**；**SELinux Enforcing** |
| 目录规范 | 全部产物位于 `/home/tests/RexDB/docker-closure/`；`/root`、`/tmp` 零散落（符合 `docs/specs/test-machine-conventions.md`） |
| 基础镜像 | 本机离线 tar `rust-1.100-alpine-amd64.tar`（354,222,080 字节，逐字节完整）→ `docker load` → `rust:1.100-alpine`（1.04GB，id `8d6483d7ec41`） |
| 共存租户 | 机器上有一个无关的 `twin-gateway` 容器（node 网关）全程运行；各阶段前 load1：构建前 0.31、浸泡前 1.54（如实记录，容器负载已被 `--cpus` 封顶隔离） |

## 2. F5 — Docker 部署冒烟（PASS）

### 2.1 镜像导入
- 上传 354,222,080 字节 tar（与本地文件大小逐字节一致）→ `docker load` 成功 → `docker images` 确认 `rust:1.100-alpine` 就绪。

### 2.2 容器内网络探测（前轮 SKIP 根因复核，均在 `rust:1.100-alpine` 容器内实测）

| 探测目标 | 结果 |
|---|---|
| `apk update`（Alpine CDN） | **OK**（RC=0，28649 包可见，<21s） |
| `index.crates.io` | **OK**（RC=0） |
| `rsproxy.cn` | **OK**（RC=0） |
| `static.rust-lang.org`（rustup） | **OK**（RC=0） |

前轮 F5 因 `docker pull` 停滞而 SKIP；本轮以离线导入解决镜像获取，且容器内 egress 全部畅通，**阻塞已解除**。

### 2.3 构建（`docker build -f deploy/Dockerfile -t rexdb:latest .`）
- **BUILD_EXIT=0，耗时 50s**（cargo `--release --locked --target x86_64-unknown-linux-musl` 实测 `Finished in 43.95s`；BuildKit 缓存命中 **0**，全量真实构建：apk add musl-dev → rustup target add → 下载 crates → 编译 7 个 rexdb crate）
- 最终镜像 **1.85MB**（scratch + 静态 musl 二进制，id `14102346c8a5`）
- 未修改 `deploy/Dockerfile`；构建日志存档 `reports/perf-data/2026-12-20-docker-f5-e4/f5_build.log`

### 2.4 命名卷持久化 + `docker restart` 读回一致
- 以命名卷 `rexdb_smoke_data` 启动（非绑定挂载，SELinux Enforcing 下无需 `:z`）；容器内**非特权用户 65532:65532**（`Config.User` 实测）
- 写入 3 设备 × 600 行（ILP，含 count=600 的真实数据校验，非空确认）→ 保存 9 份查询快照（COUNT/LAST/AVG × 3 设备）→ `docker restart` → 健康恢复 <1s → 重跑同查询
- **9/9 快照逐字节一致（cmp 全等），restart_compare_bad=0 → PERSISTENCE_OK**

### 2.5 资源受限持续写入（`--memory 256m --cpus 2`，60s）
| 指标 | 实测值 |
|---|---|
| 写入 | **2,191,700 行 / 13,150,200 点**（吞吐 218,225 pts/s） |
| 错误 | **write_errors=0，rejected=0** → 零报错门槛 PASS |
| OOM | **OOMKilled=false** |
| RSS | 峰值 **76.63MiB / 256MiB（29.9%）**，10 个采样点全程稳定 |
| CPU | 稳定 ~200%（2 核封顶） |

数据：`reports/perf-data/2026-12-20-docker-f5-e4/{f5_write60.json,f5_lim_stats.csv}`

## 3. E4/D6 — Docker 边缘浸泡（PASS）

执行 `scripts/run_docker_edge_soak.sh --cpus 2 --mem 512m --max-memory-mb 64 --duration 180 --image rexdb:latest --skip-build --port 16655`（soak-http：4 客户端 / 50 设备 / batch 100 / 6 字段，引擎 `--max-memory-mb 64 --compact-interval-secs 20`）：

| 判据 | 实测 | 判定 |
|---|---|---|
| 180s 全程无 OOM | **OOMKilled=false** | PASS |
| 零报错 | **errors=0，rejected=0**；36 个周期采样累计错误恒为 0；读失败全类目 0（timeout/conn_reset/conn_refused/http_4xx/http_5xx/other 全 0） | PASS |
| 吞吐 | 写入 **4,936,600 行 / 29,619,600 点**，平均 **164,119 pts/s**（180.5s 实测时长） | — |
| RSS 收敛 | 容器 RSS：6.8 → **峰值 62.40 MiB** → 末值 40.1 MiB；后半程收敛带 31.3–62.4 MiB（中位 42.9）——峰值贴合并受控于引擎 64MB 上限，**无失控增长** | PASS（收敛稳定） |

数据：`reports/perf-data/2026-12-20-docker-f5-e4/{b6_docker_soak.json,docker_stats.csv}`（28 个 docker stats 采样，5s 间隔）

## 4. 结论与遗留

1. **F5 与 E4/D6 全部 PASS**：v0.1.0 的 Docker 部署链路（构建 50s → 1.85MB 镜像 → 命名卷持久化 restart 一致 → 256m/2cpu 受限写入零 OOM 零错误）与边缘浸泡（180s、64MB 引擎水位、512m cgroup、零 OOM 零错误、RSS 收敛）均达标。
2. v0.1.0 遗留验证项至此**全部闭环**（F5、E4/D6 补跑完成）。
3. 说明与披露：
   - 基础镜像按主人安排走离线导入，本轮未重测 `docker pull` 本身；容器内对 Alpine CDN / crates.io / rsproxy / rust-lang.org 的 egress 实测畅通。
   - 浸泡期间机器上有无关共存容器 `twin-gateway`，load1 已如实记录（1.54）；被测容器 CPU 被 `--cpus 2` 封顶，指标不受其波动影响，但非整机独占口径。
   - 测试脚本一处 `$BODYroot` 变量名 bug 导致首次冒烟中止，修正为 `${BODY}root` 后重跑（harness 问题，非产品问题）。

## 5. 测试机清理确认（按 `/home/tests` 规范）

| 项 | 终态 |
|---|---|
| 测试容器 | `rexdb_smoke`、`rexdb_lim` 已删除；soak 容器 `--rm` 自清；`docker ps -a` 仅剩无关的 `twin-gateway`（Up）与 `dws-login2`（Exited） |
| 卷 | `rexdb_smoke_data`、`rexdb_lim_data` 已删；soak 遗留匿名卷（CreatedAt=11:17:02，与 soak 启动秒级吻合）已定位并删除；`docker volume ls` **空** |
| 镜像 | `rexdb:latest` 已删（可 50s 重建）；`rust:1.100-alpine` 按 PM 允许保留 |
| 文件 | 镜像 tar 已删；`/home/tests/RexDB/docker-closure/` 整目录已删；`/home/tests/RexDB/` 保留为空目录待下轮使用；`/root`、`/tmp` 零散落 |
| 进程 | 无 rexdb 进程；load 0.41 |

## 附录：执行命令

- 导入：`docker load -i /home/tests/RexDB/rust-1.100-alpine-amd64.tar`
- 构建：`cd /home/tests/RexDB/docker-closure/src && docker build -f deploy/Dockerfile -t rexdb:latest .`
- 冒烟/受限写入：`bash /home/tests/RexDB/docker-closure/f5_smoke.sh smoke|write60`（脚本逻辑：命名卷启动 → ILP 写入 → 快照 → restart → cmp 一致；256m/2cpu + mixed writers=4 readers=0 duration=60）
- 浸泡：`bash scripts/run_docker_edge_soak.sh --cpus 2 --mem 512m --max-memory-mb 64 --duration 180 --image rexdb:latest --skip-build --port 16655 --out-dir /home/tests/RexDB/docker-closure/e4_soak`
- 原始数据：`reports/perf-data/2026-12-20-docker-f5-e4/`（soak JSON、docker_stats.csv、write60 JSON、受限写入 stats、构建日志）
