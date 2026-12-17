# RexDB 技术架构方案

> **版本**：v0.3（补充用户权限、服务化高并发接入、查询全景与能源场景多粒度预聚合优化）  
> **定位**：原生无虚拟机（Rust）、极致低内存、边云一体的高性能时序数据库  
> **核心理念**：参考 Apache IoTDB 的工业物联网数据模型与查询语义，彻底摒弃 JVM 与高内存常驻假设，通过 **Rust 原生零 GC + 全局硬内存预算 + 面向 SIMD/Arrow 的自研 `.rxf` 列存格式 + 磁盘化元数据** 实现从低配边缘网关到云端服务器的全场景覆盖，并针对能源场景的 `1m / 5m / 15m / 1h` 聚合做原生级存储与查询优化。

---

## 1. 背景与设计目标

### 1.1 针对性解决的痛点
传统基于 JVM 的时序数据库（如 IoTDB）在工业场景下具备优秀的树形/设备模型和压缩率，但受限于运行时底座，存在以下固有瓶颈：
1. **高内存基线**：64 位 JVM 对象头开销、指针碎片与 GC 内存冗余导致轻载也常驻数 GB 内存，难以在 256MB~1GB 内存的边缘设备上运行。
2. **元数据膨胀**：千万级测点在堆内建树极易触发 OOM 或长时间 Full GC。
3. **缓存多层冗余**：堆内缓存、堆外 DirectBuffer 与 OS Page Cache 并存，内存使用缺乏精确的字节级上限控制。
4. **编解码未充分面向现代硬件**：早期逐字节/逐 bit 的流式格式难以充分利用现代 CPU 的 SIMD（AVX2 / NEON）向量化吞吐，且与 Apache Arrow 生态存在转换损耗。

### 1.2 核心量化指标

| 维度 | 设计目标 |
| :--- | :--- |
| **部署形态** | 静态链接单二进制文件（< 20MB），零虚拟机与外部运行时依赖；同时支持嵌入式库（`rexdb-core`）与独立服务（`rexdb-server`） |
| **内存硬上限** | 支持 `--max-memory` 字节级强约束，最低可在 **128MB~256MB** 内存环境稳定读写；百万测点空载常驻内存 **< 64MB** |
| **写入吞吐** | 单核顺序写入 ≥ 50 万~100 万数据点/秒；乱序写入与顺序主链路物理隔离，支持上千远程连接高并发同时写入 |
| **查询延迟** | 最新点查询（Last Query）亚毫秒级；能源场景 `1m/5m/15m/1h` 聚合查询毫秒级返回 |
| **压缩比目标** | 能源混合测点相对原始二进制达 **6x~12x（热 LZ4）** / **10x~20x（冷 Zstd）**，相对 CSV/文本达 **20x~50x** |
| **生态互通** | 核心采用自研 `.rxf` 格式，外围提供 `.tsfile` 与 `.parquet` 导入/导出插件 |

---

## 2. 总体五层架构

RexDB 采用自顶向下的五层模块化架构：

1. **协议与接入层（`rexdb-server`）**
   - 主力协议：**Arrow Flight SQL / gRPC**（HTTP/2 多路复用，零拷贝批量写入与列式结果返回）。
   - 兼容协议：HTTP/REST API、InfluxDB Line Protocol（直接对接 Telegraf、Grafana 与工业采集网关）。
   - 安全与治理：统一认证鉴权（RBAC + 路径/表/Tag 级 ACL）、TLS/mTLS、连接上限与单租户写入限流。
2. **查询与优化层（`rexdb-query`）**
   - 基于 `sqlparser-rs` + **Apache DataFusion** 构建向量化执行引擎。
   - 扩展时序与能源专用算子：`GROUP BY TIME`（带时区 96 点对齐）、`FILL`、`LAST`、`ALIGN BY DEVICE`、`COUNTER_DELTA`（电表防翻零增量）、`INTEGRAL`（功率积分）。
   - 全链路以固定行数（默认 4096 行）的 **Arrow RecordBatch** 流式推进，配合内存池实现自动磁盘溢出（Spill-to-Disk）。
3. **元数据引擎（`rexdb-schema`）**
   - **树/表双模型统一**：对外同时兼容 IoTDB 风格的树形路径（`root.factory1.line2.dev01.temp`）与关系表模型（`TAG` 标识列 + `FIELD` 测点列），底层统一映射为内部紧凑整数 `TableID + DeviceID`。
   - **Device Template（设备模板）**：同类设备共享一份测点 Schema 定义，避免百万台同型号设备重复存储测点元数据。
   - **磁盘化存储**：路径映射采用 FST / 磁盘 KV 持久化，内存仅维护固定字节上限的 LRU 热元数据缓存。
4. **核心存储引擎（`rexdb-storage` & `rexdb-file`）**
   - **时间分区（TimePartition）**：按与 TTL 联动的固定时间跨度分目录组织，TTL 过期直接删除整个分区目录，实现零删除放大。
   - **LSM-TS 核心组件**：Group Commit WAL + 分片压缩态列式 MemTable（顺序/乱序分离）+ 不可变 `.rxf` 列存文件（内嵌预聚合 Rollup 区）+ `.del` 逻辑删除墓碑 + 受限资源的分层 Compaction。
5. **资源与存储底座（`rexdb-common`）**
   - **Global MemoryPool**：全局原子记账、分池配额与背压/溢出协调，辅以自定义 `#[global_allocator]` 真实 RSS 兜底。
   - **统一存储抽象（`object_store`）**：统一本地 POSIX / Direct I/O（Linux 优先 `io_uring`，Windows 平滑回退）与 S3/OSS 对象存储接口，原生支持冷热分层与边云文件级同步。

---

## 3. 核心设计一：自研列存格式 `.rxf`（RexFile）

保留 TsFile 最核心的三大基因——**设备对齐（Aligned）、Page/Chunk 预聚合统计（Statistics）、前缀压缩尾部索引**——同时面向 SIMD 向量化、Arrow 零拷贝、能源多粒度预聚合与对象存储单次预读进行重新设计。

### 3.1 文件二进制物理布局

```text
+-------------------------------------------------------------------+
| FileHeader (16B): Magic "RXF1" | Version | Flags | Reserved       |
+-------------------------------------------------------------------+
| DataRegion                                                        |
|   ├── DeviceGroup[0] (按 DeviceID 字典序排列)                      |
|   │     ├── TimeColumnChunk  -> [Page 0, Page 1, ...]             |
|   │     ├── ValueColumnChunk[0] -> [Page 0, Page 1, ...]          |
|   │     └── ValueColumnChunk[N] -> [Page 0, Page 1, ...]          |
|   └── DeviceGroup[K] ...                                          |
+-------------------------------------------------------------------+
| RollupRegion (可选，能源/高频聚合加速区，刷盘时顺手生成)           |
|   ├── Rollup1mBlocks  (压缩态 1m 时间桶摘要: count/sum/min/max/    |
|   │                    first/last/first_ts/last_ts)               |
|   └── Rollup15mBlocks (压缩态 15m 时间桶摘要，单日仅 96 桶)        |
+-------------------------------------------------------------------+
| IndexRegion (尾部集中存放，支持单次预读或 mmap)                    |
|   ├── ChunkIndex      (定长数组: device_id, col_id, offset, len,  |
|   │                    ChunkStatistics)                           |
|   ├── RollupIndex     (DeviceID -> RollupBlock 偏移范围)          |
|   ├── DeviceDirectory (FST 前缀压缩索引: DeviceKey -> ChunkRange) |
|   └── XorFilter       (文件级设备存在性过滤器，比 Bloom 省 30%)    |
+-------------------------------------------------------------------+
| FileFooter (定长 64B)                                             |
|   IndexOffset(8B) | IndexLen(8B) | MinTime(8B) | MaxTime(8B) |    |
|   TemplateVer(8B) | DeviceCount(4B) | Flags(4B) | Reserved(8B) |  |
|   FooterCRC32C(4B) | TailMagic "RXF1"(4B)                         |
+-------------------------------------------------------------------+
```

#### Page 内部结构与时间边界对齐
每个 `Page` 默认按固定行数（4096 行，或压缩后 16KB~64KB）切分，同时支持按表配置 **时间边界对齐切页（`page_align_interval = 1m | 15m`）**：
- **PageHeader**：`row_count`、`encoding_id`、`compression_id`、`null_count`、`uncompressed_size`、`compressed_size`、`crc32c`。
- **PageStatistics**：`min_t`、`max_t`、`min_v`、`max_v`、`first_v`、`last_v`、`sum`（数值列）、`count`。
- **NullBitmap**：仅当 `null_count > 0` 时存在；全非空页直接省略，节省空间与解码分支。
- **EncodedData**：按 SIMD 向量块（128/256 值）组织编码后的载荷，再叠加二级块压缩。

### 3.2 SIMD 友好的编解码矩阵

| 数据类型 | 首选主编码（SIMD 向量化） | 退化/备选编码 | 二级压缩（热/冷） |
| :--- | :--- | :--- | :--- |
| **时间戳（`i64`）** | `Delta-of-Delta` + `SIMD BitPacking`（128/256 值定长打包） | `RLE`（等间隔采样场景） | `LZ4` / `Zstd` |
| **浮点（`f32`/`f64`）** | **ALP（Adaptive Lossless floating-Point）** | `Chimp128`（高熵随机浮点） | `LZ4` / `Zstd` |
| **整数（`i32`/`i64`）** | `FOR (Frame-of-Reference)` + `SIMD BitPacking` | `Delta` + `RLE` | `LZ4` / `Zstd` |
| **字符串 / 枚举** | `Dictionary` + `FSST`（支持免全量解压做等值过滤） | `Plain` | `LZ4` / `Zstd` |
| **布尔（`bool`）** | `BitPack` + `RLE` | — | `LZ4` / `Zstd` |

- **设计依据**：工业与能源场景浮点数绝大多数为 1~3 位有效小数，ALP + SIMD BitPacking 在现代 x86（AVX2）与 ARM（NEON）上避免了传统 Gorilla 逐 bit 解码的分支预测失败，压缩率更优、解码吞吐高出数倍，且解码产物可直接构造 Arrow 内存数组。

---

## 4. 核心设计二：极致低内存控制模型

所有子系统的内存分配必须向全局 `MemoryPool` 申请配额（基于原子计数 `AtomicUsize` 的 Reservation 机制），杜绝无界增长。

### 4.1 全局内存池配额（以 `--max-memory=256MB` 为例）

| 内存池分区 | 默认占比 | 256MB 示例配额 | 触顶与淘汰策略 |
| :--- | :--- | :--- | :--- |
| **WriteBufferPool** | 40% | ~102 MB | 存放 Active + Flushing 压缩态 MemTable；达 **75%** 触发异步 Flush，达 **100%** 对写入实施背压等待 |
| **MetaAndIndexCache** | 20% | ~51 MB | 仅缓存热 `DeviceSchema`、`.rxf` Footer/FST 索引、热点 `LastValueCache` 及当日热桶微缓存，采用 LRU/S3-FIFO 淘汰 |
| **QueryExecutionPool** | 30% | ~77 MB | 供给 DataFusion 向量化算子；大聚合/排序触顶自动 **Spill-to-Disk** 到临时目录，绝不 OOM |
| **Compaction & Reserve** | 10% | ~26 MB | 后台合并严格采用流式 Page 归并（同时仅在内存保留少量活跃 Page），禁止整文件加载 |

### 4.2 关键降内存机制
1. **内存态流式压缩 MemTable**：
   - 写入按 `DeviceID` 进入紧凑的 `ColumnarArena`，每攒满 512~1024 个数据点即在内存中原地封包为压缩态 `MiniPage`（Delta/BitPack/ALP）。
   - 同等内存预算下可多容纳 3~5 倍数据，显著降低小文件刷盘频率与写放大。
2. **零双重数据缓存（OS Page Cache 优先）**：
   - 用户态**不自建庞大的 Data Page BlockCache**，热数据页直接交由操作系统 Page Cache 管理（配合 `pread` / `io_uring` 预读），彻底消除“用户态缓存 + OS 缓存”的双重内存占用。
   - 用户态只缓存体积小、命中率极高的 **Index / Footer / LastValue / 当日热桶环**。

---

## 5. 写入、乱序 Compaction 与查询加速链路

### 5.1 双轨写入路径
1. Client 批量提交 Tablet / Arrow RecordBatch。
2. 鉴权并校验（或按配置自动注册）Device Template，映射为 `TableID + DeviceID`。
3. 过滤早于 TTL 水位线的过期数据与异常时钟脏数据。
4. 写入 **Group Commit WAL**（顺序追加写，MemTable 刷盘后回收对应 WAL 段）。
5. 按每个设备维护的 `max_written_ts` 分流写入对应的分片：
   - $t \ge \text{max\_written\_ts}$：进入 `SeqMemTable`（$O(1)$ 顺序追加）。
   - $t < \text{max\_written\_ts}$：进入独立的 `UnseqMemTable`。
6. 同步更新 `LastValueCache`（仅当新写入时间戳大于当前缓存的最新时间戳时覆盖）。
7. `WriteBufferPool` 触发水位线后，异步冻结并刷盘为 L0 级 `Seq` 或 `Unseq` `.rxf` 文件（同步产出 `RollupRegion`）。

### 5.2 资源受控的分层 Compaction
- **Inner-Space Compaction（同层合并）**：将同一时间分区内的碎片 `Seq` 小文件合并为 64MB~256MB 的大文件，并重新生成更紧凑的 `RollupRegion`。
- **Cross-Space Compaction（乱序归并）**：按时间区间重叠度将 `Unseq` 文件流式归并入对应 `Seq` 文件，消除脏聚合桶并物理清理 `.del` 墓碑及过期数据。
- **隔离与限速**：Compaction 运行在独立的低优先级线程池中，并受令牌桶 I/O 限速（如默认 50MB/s）与 `CompactionPool` 内存硬限制，防止后台合并导致在线读写延迟毛刺。

### 5.3 四级查询剪枝与执行加速
1. **时间分区裁剪**：根据 `WHERE time` 与 TTL 水位线直接过滤无关的 `TimePartition` 目录。
2. **文件级裁剪**：读取 `FileFooter` 的 `[min_t, max_t]` 与 `XorFilter`，直接跳过不含目标设备或时间范围的 `.rxf` 文件。
3. **预聚合直通 / 统计裁剪**：
   - 命中 `1m/5m/15m/1h` 聚合查询且无行级值过滤时，直接读取 `RollupRegion`（零原始数据解码）。
   - 其余查询利用 `PageStatistics` 过滤不满足值谓词的 Page，并对完全落入时间窗的 Page 直接累加统计摘要。
4. **延迟物化（Late Materialization）**：先解码过滤列生成行选择位图（Selection Vector），仅对命中的行解码其余投影列。

---

## 6. 崩溃恢复（Crash Recovery）设计

通过 **不可变文件 + 原子重命名 + MANIFEST 状态机 + 受控内存重放**，确保断电、`kill -9` 或内核崩溃发生在任意时刻都不会导致元数据损坏或恢复期 OOM。

### 6.1 文件级原子提交协议
无论是 MemTable Flush 还是后台 Compaction，新列存文件的生效严格遵循四步协议：
1. 新文件先以 `*.rxf.tmp` 顺序写入 `DataRegion`、`RollupRegion`、`IndexRegion` 与 64B `FileFooter`（含 CRC32C 与尾 Magic `"RXF1"`）。
2. 对 `*.rxf.tmp` 执行 `fsync()`，再原子 `rename` 为正式 `.rxf` 文件，并对父目录执行 `fsync()`。
3. 向全局 **MANIFEST**（版本状态日志）追加一条原子 `VersionEdit`（记录新增文件、被替换旧文件、生效的 `.del` 墓碑以及已安全落盘的 `flushed_wal_seq` 水位线）并 `fsync(MANIFEST)`。
4. 仅在 `MANIFEST` 落盘后，后台才物理删除旧 `.rxf` 文件与旧 WAL 段。

**崩溃确定性**：
- 崩在 `rename` 之前：重启扫描清理孤儿 `.tmp` 文件，数据由 WAL 重放兜底。
- 崩在 `rename` 之后、`MANIFEST` 之前：重启后未在 `MANIFEST` 登记的孤儿 `.rxf` 直接删除，避免重复或脏数据。
- 崩在 `MANIFEST` 之后、删旧文件之前：重启后不在最新 `Version` 中的旧文件由后台 GC 自动清理。

### 6.2 WAL 帧格式、撕裂写容错与低内存重放
- **帧格式**：`Length(4B) | CRC32C(4B) | SeqNo(8B) | Type(1B) | Payload`。
- **可配持久化模式**：支持 `Sync`（每次 Group Commit 强 `fsync`，断电零丢数据）与 `Interval`（如每 200ms 周期 `fsync`，吞吐最高）。
- **尾部半写容错（Torn Write）**：重启从 `flushed_wal_seq` 之后逐条校验 CRC32C。若**文件末尾**最后一条记录因断电截断或 CRC 失败，自动 `truncate` 残缺尾部并记录告警；若**文件中间**损坏，默认拒绝启动并提示通过 `rexdb-cli repair` 显式修复，防止静默丢数。
- **受控内存重放（防恢复期 OOM）**：WAL 重放同样受 `WriteBufferPool` 硬上限约束。若重放积压 WAL 期间 MemTable 达到 75% 水位线，立即同步执行一次 Flush 并推进 `MANIFEST` 水位线，释放内存后再继续重放，保证恢复峰值内存永不超出 `--max-memory`。

### 6.3 元数据与缓存恢复
- **Schema / Auth 优先恢复**：设备、模板与权限变更先写独立元数据 WAL 并 `fsync`，启动时先于数据 WAL 重放，保证数据引用的 `DeviceID / TemplateID` 必然存在。
- **`LastValueCache` 懒重建**：不阻塞启动，重启后按需从最新时间分区 `.rxf` 尾部的 `PageStatistics.last_v` 零解码懒加载重建。

---

## 7. 安全保护与故障隔离机制

### 7.1 内存不足（OOM 防护：全局分配器兜底 + 三级水位线）
除业务级 `Global MemoryPool` 外，使用自定义 Rust `#[global_allocator]` 包装 `mimalloc`/`jemalloc` 实时统计进程真实内存占用，防止网络栈或第三方库绕过配额触发 OS OOM-Killer。

| 水位线 | 触发条件（相对 `--max-memory`） | 系统保护动作 |
| :--- | :--- | :--- |
| **L1 预警** | ≥ 75% | 加速异步 Flush；暂停非紧急的 Inner-Space Compaction；收紧 `MetaAndIndexCache` 的 LRU 淘汰 |
| **L2 限流与溢出** | ≥ 90% | **写入侧**触发自适应背压（Write Stall）或返回 `RESOURCE_EXHAUSTED`；**查询侧**强制开启 `Spill-to-Disk` 并限制新查询并发（Admission Control） |
| **L3 熔断自保** | ≥ 95% | 主动取消（Cancel）当前内存占用最大的非关键只读查询（返回 `MemoryLimitExceeded`），优先保住 WAL 写入与进程存活 |

### 7.2 磁盘不足（ENOSPC 防护：分层降级 + 环形淘汰 + 气囊预留）
后台定时探测数据盘可用空间（`statvfs` / `GetDiskFreeSpaceEx`），严禁把磁盘打满到 0 字节导致 `MANIFEST` 无法提交：
1. **软阈值降级（默认剩余 < 10% 或 < 1GB）**：进入 `DEGRADED` 模式。
   - 立即暂停所有 Compaction（避免合并期产生临时双倍空间放大）。
   - **边缘环形覆盖模式（可选）**：开启 `auto_evict_oldest_partition = true` 时，自动删除最老的 `TimePartition` 目录释放空间，保证新采集数据不断流，并在监控表中记录 `evicted_before_ttl` 告警。
2. **硬阈值只读保护（默认剩余 < 3% 或 < 256MB）**：进入 `READ_ONLY` 模式。
   - 拒绝所有新写入与 Flush（返回明确的 `DiskFull / ReadOnly` 错误），仅保留查询、TTL 清理与运维删除接口，预留余量确保元数据与优雅关机可执行。
3. **紧急气囊文件（Ballast File，可选）**：初始化时在数据目录预分配 32MB~64MB 占位文件；若因宿主机其他进程占满磁盘意外触发 `ENOSPC`，临时删除气囊文件腾出空间以安全完成当前 `MANIFEST` 提交与降级切换。

### 7.3 工业时序场景关键护栏
- **异常时间戳防呆（Clock Skew Guard）**：支持可配写入时间窗（如拒绝超出 `[now - ttl, now + 1h]` 的脏数据），防止终端 RTC 掉电上报 `1970` 或 `2099` 年数据裂变出海量空分区目录。
- **高基数爆炸熔断（Cardinality Limit）**：限制单实例最大活跃设备数与单表最大列数，防止错误上报随机 UUID 撑爆元数据。
- **静默损坏检测（Bit-Rot Protection）**：WAL Record、`.rxf` Page 及 Footer 强制校验硬件加速的 `CRC32C`，读取校验失败立即隔离坏文件并告警。
- **文件句柄池（FD Limit）**：所有 `.rxf` 打开句柄经由定长 LRU `FileHandleCache` 复用与回收，防止触发 OS `EMFILE`。

---

## 8. TTL 生命周期与淘汰设计

### 8.1 多级粒度与分区联动
- **层级继承与优先级**：支持 `Global < Table / Database < Path / Device` 三级 TTL，遵循**最长前缀 / 最具体规则优先**。
- **主力 Table 级物理隔离**：不同 Table 物理目录隔离、独立维护 `TimePartition`，实现 $O(1)$ 整目录删除、零写放大。
- **分区跨度与 TTL 自动联动**：按 `partition_interval ≤ TTL / 7` 自动推算分区跨度（如 TTL ≤ 24h 用 1h~6h 分区；TTL ≤ 30d 用 1d 分区；TTL > 30d 用 7d 分区），兼顾句柄数与空间及时回收。
- **细粒度 Device/Path 级 TTL**：走“查询逻辑过滤 + 后台 Compaction 顺带物理清理”，不单独触发高开销重写。

### 8.2 语义实时生效与三级物理回收
1. **写入侧拦截**：时间戳 $t < \text{now} - \text{TTL}$ 的历史补传数据在进 WAL 前直接过滤，并计入 `dropped_expired_rows` 指标。
2. **查询侧毫秒级生效**：查询优化器自动注入隐式时间下界 `time >= max(query_start, expired_watermark, now - ttl)`，修改 TTL 后业务侧立即生效。
3. **三级异步物理回收**：
   - **一级（Partition Drop）**：整个 `TimePartition` 最大时间过期时，经 `MANIFEST` 原子下线，待活跃查询引用计数归零后直接 `rm -rf` 整个目录。
   - **二级（File Drop）**：分区未整体过期但单个 `.rxf` 的 `FileFooter.max_t` 过期时，经 `MANIFEST` 整文件摘除。
   - **三级（Compaction Drop）**：临界混合文件或细粒度 Device TTL 在后台正常 Compaction 时顺带清理；整页过期的 Page 直接依据 `PageStatistics.max_t` 零解码丢弃，仅对横跨边界的单个 Page 做行级过滤。

### 8.3 动态调整 TTL 防“幽灵复活”
- 在 `MANIFEST` 中为每个策略持久化单调递增的 **`expired_watermark`（逻辑过期水位线）**。当运维将 TTL 动态调大（例如 7 天改为 30 天）时，查询与恢复仍受 `expired_watermark` 约束，确保已经对外宣称过期但尚未完成物理删除的数据**绝不会重新可见**。

---

## 9. 用户权限与读写控制（RBAC + 细粒度 ACL）

### 9.1 认证与传输安全
- **多方式认证**：支持 **用户名/密码（Argon2id 哈希存储）** 与 **API Token / JWT**（适配微服务与边缘网关免会话直连），传输层支持 **TLS / mTLS** 双向证书认证。
- **轻量开关**：纯边缘嵌入式或封闭内网允许配置 `auth_enabled = false`（零开销）；服务端生产模式默认开启强制认证。

### 9.2 授权模型（RBAC + 层次化作用域）
采用 `User → Role → Policy (Action + Scope)` 结构：
- **权限动作（Actions）**：
  - 数据面：`READ_DATA`（查询）、`WRITE_DATA`（写入，如采集端只写账号）、`DELETE_DATA`（删除）
  - 元数据面：`READ_SCHEMA`、`WRITE_SCHEMA`（建表/设备/模板）
  - 运维管理面：`MANAGE_TTL`、`MANAGE_USER`、`MANAGE_SYSTEM`
- **作用域粒度（Scope）**：
  - 全局级（`*`）、库/表级（`db1.*`、`db1.pv_inverter`）
  - **路径前缀 / 多租户 Tag 级**：树模型支持 `root.station1.**`；表模型支持绑定静态 Tag 条件（如 `tenant_id = 't_001'`），查询时自动注入隐式 `WHERE` 过滤，写入时校验 Tag 归属，原生支持云端多租户隔离。

### 9.3 零阻塞低内存鉴权
- 权限策略持久化在独立 `AuthStore` 中，内存中预编译为不可变的 **Prefix Trie + 表权限位图快照（`Arc<AuthSnapshot>`）**（内存占用仅 KB~MB 级）。
- 读写热路径**完全无锁（Lock-Free）**查快照鉴权；权限变更通过 `ArcSwap` 原子切换，实时生效且不影响高并发读写；支持对 DDL、权限变更与鉴权失败输出结构化审计日志。

---

## 10. 服务化、远程连接与高并发多客户端写入

### 10.1 远程连接与多协议接入
`rexdb-server` 基于 **Tokio 异步多线程运行时**，天然支持远程 TCP/TLS 长连接与高并发短连接：
- **Arrow Flight SQL / gRPC（主力推荐）**：基于 HTTP/2 多路复用，对接 Java / Go / Python / Rust / JDBC 客户端，零拷贝列式批量收发。
- **HTTP / REST API**：支持 JSON、Arrow IPC 与 CSV，方便 Web 后台、BI 与微服务集成。
- **InfluxDB Line Protocol（HTTP/TCP）**：开箱兼容 Telegraf、Grafana 及主流工业网关。
- **连接治理**：支持 `max_connections` 上限、空闲连接超时回收、以及单用户/单租户写入速率令牌桶限流。

### 10.2 多外部连接高并发写入架构（云业务核心）
针对云端成百上千个采集端或微服务同时并发写入的场景，避免全局大锁：
1. **按 `DeviceID` 哈希分片写入（Sharded MemTable）**：Active MemTable 按 `hash(DeviceID) % N`（默认 $N = 64$ 或 4 倍 CPU 核数）分片，跨设备并发写入几乎零锁竞争；同设备内极轻量串行化，确保时间戳有序性与 `LastValueCache` 一致。
2. **Group Commit WAL（微批次组提交）**：并发连接的写请求经无锁 MPSC 通道汇聚到 WAL Writer，按微批次（如每 1~5ms 或满 64KB~256KB）合并为**一次顺序 `write + fsync`**，完成后批量唤醒等待连接返回 ACK，在 `Sync` 模式下也能吃满 NVMe 顺序写带宽。
3. **读写无阻塞隔离（Snapshot Isolation）**：读请求获取当前 `Version`（活跃 `.rxf` 集合 + 当前 MemTable 只读视图）的轻量快照引用，写请求与后台 Flush/Compaction 互不阻塞读请求。

---

## 11. 查询能力、聚合全景与能源场景专项优化

### 11.1 基础与通用聚合查询
- **基础查询**：原始明细时间切片、多列值过滤（延迟物化）、树模型路径通配符、表模型 Tag 筛选、分页与列分页（`LIMIT / OFFSET / SLIMIT / SOFFSET`）、`ALIGN BY TIME` / `ALIGN BY DEVICE` 双视图、亚毫秒 `LAST` 最新点查询。
- **通用聚合**：
  - 预聚合基础统计：`COUNT`、`SUM`、`AVG`、`MIN`、`MAX`、`FIRST_VALUE`、`LAST_VALUE`、`MIN_TIME`、`MAX_TIME`。
  - 时间窗口与插值：`GROUP BY TIME(interval [, slide])`、`FILL(PREVIOUS | LINEAR | CONSTANT | NULL)`。
  - 维度分组与高级统计：`GROUP BY TAG`、`GROUP BY LEVEL`、`STDDEV`、`VARIANCE`、`SPREAD`、`APPROX_PERCENTILE`（t-digest 流式 $O(1)$ 内存）。

### 11.2 能源场景 `1m / 5m / 15m / 1h` 专项优化
针对光伏、风电、储能与配网对 **`1m`、`5m`、`15m`（电力 96 点曲线基准）、`1h`** 聚合的极高频需求，提供四项原生级优化：
1. **内嵌树状可加预聚合区（`RollupRegion`）**：
   - `.rxf` 在刷盘与 Compaction 阶段顺手计算并内嵌 **`1m` + `15m`** 两层基座预聚合块（单日 1m 压缩后约 10~20KB/测点，15m 仅 96 条）。
   - 利用可加性无损向上推导：`5m` = 归并 5 个 `1m` 桶；`1h` = 归并 4 个 `15m` 桶；`1d` = 归并 24 个 `1h` 桶。无需维护多份冗余物化表。
2. **时间边界对齐切页（Time-Aligned Page Splitting）**：
   - 支持配置 `page_align_interval = 1m | 15m`，在满足最小行数的前提下优先于整分钟/整 15 分钟边界切分 Page，使带过滤条件的回退查询也能最大化复用 `PageStatistics`。
3. **乱序补传一致性（Dirty Bucket 动态修正）**：
   - 顺序 `.rxf` 的 Rollup Block 标记为 `Clean`，乱序 `Unseq` 文件同样附带局部 Rollup Block。
   - 查询时对未与 `Unseq` 重叠的桶直接 100% 走 `Seq` 预聚合块；仅对被 `Unseq` 重叠的极少数“脏桶”动态归并（若有同时间戳覆盖写，仅对这几个脏桶回退原始 Page 精确去重）。后台 Cross-Space Compaction 完成后自动消脏。
4. **能源行业专属算子与热桶微缓存**：
   - **本地时区 96 点对齐**：原生支持显式时区偏移（如 `Asia/Shanghai`），保证日切与 96 点结算窗口完全对齐。
   - **电度表底差值算子（`COUNTER_DELTA` / `NON_NEGATIVE_DIFF`）**：基于预聚合桶的 `last_v - first_v` 直接计算区间发/用电量，内置**电表翻零或换表回退保护**。
   - **功率积分算子（`INTEGRAL`）**：支持瞬时功率（kW）桶内梯形/矩形积分换算电量（kWh）。
   - **当日热桶微缓存**：在 `MetaAndIndexCache` 中为活跃设备维护极小的当日 `1m/15m` 热桶环，支撑万级设备实时大屏 10ms 级刷新。

---

## 12. Rust 工程模块划分（Cargo Workspace）

```text
RexDB/
├── Cargo.toml                  # Workspace 定义与统一依赖版本
├── docs/
│   └── ARCHITECTURE.md         # 本文档
└── crates/
    ├── rexdb-common/           # 基础类型、错误码、全局 MemoryPool、Allocator 监控与护栏配置
    ├── rexdb-encoding/         # SIMD 编解码（Delta+BitPack, ALP, Chimp128, RLE, FSST）与 LZ4/Zstd
    ├── rexdb-file/             # .rxf 读写器、RollupRegion、Statistics、FST 索引、XorFilter 与 Arrow 桥接
    ├── rexdb-schema/           # 树/表双模型元数据、Device Template、AuthStore、Schema WAL 与 LRU 缓存
    ├── rexdb-storage/          # Group Commit WAL、MANIFEST、分片压缩 MemTable、TTL/磁盘守卫、Compaction
    ├── rexdb-query/            # DataFusion 集成、Rollup/统计下推、时序与能源专用算子
    └── rexdb-server/           # 单二进制 Server（Flight SQL / HTTP / ILP / RBAC / TLS）与 CLI 工具
```

---

## 13. 分阶段落地里程碑

1. **M1 — 存储格式与编解码内核**
   - 完成 `rexdb-common`、`rexdb-encoding`、`rexdb-file`（含时间对齐切页与 `RollupRegion` 预聚合区）。
   - 使用真实能源传感器数据集压测压缩比（目标 6x~20x）与 SIMD 解码吞吐，锁定 `.rxf` v1 二进制规范。
2. **M2 — 单机嵌入式引擎 MVP**
   - 完成 `rexdb-schema` 与 `rexdb-storage`（Group Commit WAL + MANIFEST + 分片压缩 MemTable + 顺序/乱序分离刷盘 + 基础范围查与最新点查）。
   - 在 **256MB 内存硬上限**下完成高并发写入、三级内存背压、磁盘降级保护与崩溃恢复验证。
3. **M3 — Compaction、TTL 与能源查询引擎**
   - 实现 Inner/Cross Compaction、`.del` 清理、三级 TTL 回收与 `expired_watermark` 防复活机制。
   - 接入 DataFusion，实现 `1m/5m/15m/1h` Rollup 直通、Dirty Bucket 融合、`GROUP BY TIME`、`FILL`、`COUNTER_DELTA`、`INTEGRAL` 与免解码统计下推。
4. **M4 — 服务化、权限与边云生态**
   - 交付 `rexdb-server`（Arrow Flight SQL / HTTP / ILP、RBAC/ACL、TLS/mTLS、租户限流）及 `rexdb-cli repair`。
   - 支持 S3/OSS 冷热分层、边缘到云端的文件级增量同步，以及 `.tsfile` / `.parquet` 导入导出工具。
