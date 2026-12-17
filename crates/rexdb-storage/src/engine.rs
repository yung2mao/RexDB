use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rexdb_common::{
    ColumnId, ColumnSchema, GlobalMemoryPool, MemoryPoolConfig, Result, RexError, TableId,
    Timestamp, WatermarkLevel,
};
use rexdb_file::format::{align_bucket, merge_rollup_buckets};
use rexdb_file::{
    ColumnData, DeviceBatch, RollupBucket, RollupGranularity, RxfReader, RxfWriteOptions, RxfWriter,
};
use rexdb_schema::{DeviceEntry, SchemaCatalog, SchemaConfig, TemplateId};

use crate::guard::{ClockSkewConfig, DiskGuard, DiskGuardConfig, DiskMode};
use crate::manifest::{FileMeta, Manifest, VersionEdit};
use crate::memtable::{ColumnDataPoint, ShardedMemTable};
use crate::wal::{GroupCommitWal, WalStats, WalSyncMode};

#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Hard global memory budget in bytes (default: 256MB).
    pub max_memory_bytes: usize,
    pub memtable_shards: usize,
    /// Time partition duration in ms (default: 1 day = 86_400_000 ms).
    pub partition_interval_ms: i64,
    pub tz_offset_ms: i64,
    pub wal_sync_mode: WalSyncMode,
    pub wal_max_segment_bytes: u64,
    pub schema_config: SchemaConfig,
    pub clock_skew: ClockSkewConfig,
    pub disk_guard: DiskGuardConfig,
    pub rxf_options: RxfWriteOptions,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            max_memory_bytes: 256 * 1024 * 1024,
            memtable_shards: 16,
            partition_interval_ms: 86_400_000,
            tz_offset_ms: 8 * 3_600_000,
            wal_sync_mode: WalSyncMode::Sync,
            wal_max_segment_bytes: 32 * 1024 * 1024,
            schema_config: SchemaConfig::default(),
            clock_skew: ClockSkewConfig::default(),
            disk_guard: DiskGuardConfig::default(),
            rxf_options: RxfWriteOptions::default(),
        }
    }
}

/// Single-node embedded RexDB storage engine (M2).
/// Combines Dual-Model SchemaCatalog + Multi-Producer GroupCommitWal + MANIFEST +
/// Sharded Dual-Track MemTable + 3-Tier Memory Backpressure + OS DiskGuard + `.rxf`.
pub struct RexEngine {
    data_dir: PathBuf,
    rxf_root: PathBuf,
    config: EngineConfig,
    memory_pool: Arc<GlobalMemoryPool>,
    catalog: Mutex<SchemaCatalog>,
    manifest: Mutex<Manifest>,
    wal: GroupCommitWal,
    memtable: ShardedMemTable,
    flush_lock: Mutex<()>,
    disk_guard: Mutex<DiskGuard>,
}

impl RexEngine {
    /// Opens or initializes a RexDB instance at `data_dir`, executing full crash recovery:
    /// 1. Replay Schema WAL first.
    /// 2. Replay MANIFEST & clean up orphan `.tmp` / unregistered `.rxf` files.
    /// 3. Memory-bounded replay of Data WAL (auto-flushes if MemTable hits 75% watermark).
    pub fn open(data_dir: impl AsRef<Path>, config: EngineConfig) -> Result<Self> {
        let data_dir = data_dir.as_ref().to_path_buf();
        let rxf_root = data_dir.join("data");
        let wal_dir = data_dir.join("wal");
        fs::create_dir_all(&rxf_root)?;
        fs::create_dir_all(&wal_dir)?;

        let memory_pool =
            GlobalMemoryPool::new(MemoryPoolConfig::with_max_bytes(config.max_memory_bytes));

        // Step 1: Schema WAL recovery
        let catalog = SchemaCatalog::open(&data_dir, config.schema_config.clone())?;

        // Step 2: MANIFEST recovery + orphan file cleanup
        let manifest = Manifest::open(&data_dir)?;
        let _orphans_removed = manifest.cleanup_orphan_files(&rxf_root)?;
        let flushed_wal_seq = manifest.state.flushed_wal_seq;

        // Step 3: Replay Data WAL after `flushed_wal_seq`
        let (wal_records, max_wal_seq) = GroupCommitWal::replay_after(&wal_dir, flushed_wal_seq)?;
        let wal = GroupCommitWal::open(
            &wal_dir,
            config.wal_sync_mode,
            config.wal_max_segment_bytes,
            max_wal_seq + 1,
        )?;

        let memtable = ShardedMemTable::new(config.memtable_shards, Arc::clone(&memory_pool));
        let disk_guard = DiskGuard::new(config.disk_guard);

        let engine = Self {
            data_dir,
            rxf_root,
            config,
            memory_pool,
            catalog: Mutex::new(catalog),
            manifest: Mutex::new(manifest),
            wal,
            memtable,
            flush_lock: Mutex::new(()),
            disk_guard: Mutex::new(disk_guard),
        };

        // Memory-bounded WAL replay: never exceeds `--max-memory` during crash recovery
        for rec in wal_records {
            if engine.memtable.should_flush() {
                engine.flush_with_wal_seq(rec.seq_no.saturating_sub(1))?;
            }
            if engine.memtable.insert_batch(&rec.batch).is_err() {
                engine.flush_with_wal_seq(rec.seq_no.saturating_sub(1))?;
                engine.memtable.insert_batch(&rec.batch)?;
            }
        }

        Ok(engine)
    }

    pub fn memory_pool(&self) -> &Arc<GlobalMemoryPool> {
        &self.memory_pool
    }

    pub fn wal_stats(&self) -> WalStats {
        self.wal.stats()
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn set_disk_mode(&self, mode: DiskMode) {
        self.disk_guard.lock().unwrap().set_manual_override(Some(mode));
    }

    pub fn clear_disk_mode_override(&self) {
        self.disk_guard.lock().unwrap().set_manual_override(None);
    }

    pub fn disk_mode(&self) -> DiskMode {
        self.disk_guard.lock().unwrap().current_mode(&self.data_dir)
    }

    pub fn register_template(
        &self,
        name: impl Into<String>,
        columns: Vec<ColumnSchema>,
    ) -> Result<TemplateId> {
        self.catalog.lock().unwrap().register_template(name, columns)
    }

    pub fn register_table(
        &self,
        name: impl Into<String>,
        tag_columns: Vec<String>,
        field_columns: Vec<ColumnSchema>,
    ) -> Result<TableId> {
        self.catalog
            .lock()
            .unwrap()
            .register_table(name, tag_columns, field_columns)
    }

    pub fn register_table_device(
        &self,
        table_name: &str,
        tags: &[(&str, &str)],
    ) -> Result<DeviceEntry> {
        self.catalog
            .lock()
            .unwrap()
            .register_table_device(table_name, tags)
    }

    pub fn query_devices_by_tag(
        &self,
        table_name: &str,
        tag_key: &str,
        tag_val: &str,
    ) -> Vec<DeviceEntry> {
        self.catalog
            .lock()
            .unwrap()
            .query_devices_by_tag(table_name, tag_key, tag_val)
    }

    pub fn register_device(
        &self,
        table_id: TableId,
        template_id: TemplateId,
        path: impl Into<String>,
    ) -> Result<DeviceEntry> {
        self.catalog
            .lock()
            .unwrap()
            .register_device(table_id, template_id, path)
    }

    /// Thread-safe batch write enforcing:
    /// - OS DiskGuard (`ReadOnly` rejects writes)
    /// - ClockSkewGuard
    /// - 3-Tier Memory Backpressure (`Warning75` flush, `Throttle90` backpressure/stall, `CircuitBreak95` reject)
    /// - Multi-producer Group Commit WAL
    /// - Sharded Dual-Track (Seq/Unseq) MemTable
    pub fn write_batch(
        &self,
        device_path: &str,
        timestamps: Vec<Timestamp>,
        columns: Vec<(ColumnId, ColumnData)>,
    ) -> Result<u64> {
        if self.disk_mode() == DiskMode::ReadOnly {
            return Err(RexError::InvalidArgument(
                "Engine is in ReadOnly mode (disk full protection)".into(),
            ));
        }

        let now_ms = current_unix_ms();
        self.config.clock_skew.validate(&timestamps, now_ms)?;

        let device_id = {
            let cat = self.catalog.lock().unwrap();
            cat.get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?
                .device_id
        };

        let batch = DeviceBatch {
            device_id,
            timestamps,
            columns,
        };

        // 3-Tier Memory Watermark Enforcement before accepting new write
        self.enforce_write_memory_backpressure(batch.raw_byte_size())?;

        // 1. Append to Group Commit WAL first (coalesces concurrent threads into 1 fsync!)
        let seq_no = self.wal.append_batch(&batch)?;

        // 2. Insert into Sharded Dual-Track MemTable (flush & retry once if pool full)
        if let Err(RexError::MemoryLimitExceeded { .. }) = self.memtable.insert_batch(&batch) {
            self.flush_with_wal_seq(seq_no.saturating_sub(1))?;
            self.memtable.insert_batch(&batch)?;
        }

        // 3. Post-insert L1 watermark check
        if self.memtable.should_flush()
            || self.memory_pool.watermark_level() >= WatermarkLevel::Warning75
        {
            let _ = self.flush();
        }

        Ok(seq_no)
    }

    fn enforce_write_memory_backpressure(&self, requested_bytes: usize) -> Result<()> {
        let level = self.memory_pool.watermark_level();
        match level {
            WatermarkLevel::Normal => {
                if self.memtable.should_flush() {
                    self.flush()?;
                }
                Ok(())
            }
            WatermarkLevel::Warning75 => {
                // L1: aggressively flush MemTable to reclaim memory
                self.flush()?;
                Ok(())
            }
            WatermarkLevel::Throttle90 => {
                // L2: force synchronous flush + adaptive backpressure stall (up to ~50ms)
                self.flush()?;
                for _ in 0..10 {
                    if self.memory_pool.watermark_level() < WatermarkLevel::Throttle90 {
                        return Ok(());
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                if self.memory_pool.watermark_level() >= WatermarkLevel::Throttle90 {
                    let avail = self
                        .memory_pool
                        .max_memory_bytes()
                        .saturating_sub(self.memory_pool.total_used_bytes());
                    return Err(RexError::MemoryLimitExceeded {
                        pool: format!("GlobalMemoryPool ({:?})", self.memory_pool.watermark_level()),
                        requested: requested_bytes,
                        available: avail,
                    });
                }
                Ok(())
            }
            WatermarkLevel::CircuitBreak95 => {
                // L3: force flush and fail fast if still above throttle threshold
                self.flush()?;
                if self.memory_pool.watermark_level() >= WatermarkLevel::Throttle90 {
                    let avail = self
                        .memory_pool
                        .max_memory_bytes()
                        .saturating_sub(self.memory_pool.total_used_bytes());
                    return Err(RexError::MemoryLimitExceeded {
                        pool: format!("GlobalMemoryPool ({:?})", self.memory_pool.watermark_level()),
                        requested: requested_bytes,
                        available: avail,
                    });
                }
                Ok(())
            }
        }
    }

    /// Checks L3 (`CircuitBreak95`) before executing heavy read queries so writes & process stay alive.
    fn check_read_circuit_breaker(&self) -> Result<()> {
        if self.memory_pool.watermark_level() >= WatermarkLevel::CircuitBreak95 {
            let avail = self
                .memory_pool
                .max_memory_bytes()
                .saturating_sub(self.memory_pool.total_used_bytes());
            return Err(RexError::MemoryLimitExceeded {
                pool: "QueryCircuitBreaker (L3 >= 95%)".into(),
                requested: 0,
                available: avail,
            });
        }
        Ok(())
    }

    /// Atomically flushes active MemTable (Seq & Unseq separately per TimePartition) into `.rxf` files,
    /// commits to `MANIFEST`, and purges obsolete WAL segments.
    pub fn flush(&self) -> Result<usize> {
        let last_seq = self.wal.last_seq();
        self.flush_with_wal_seq(last_seq)
    }

    fn flush_with_wal_seq(&self, wal_seq: u64) -> Result<usize> {
        let _guard = self.flush_lock.lock().unwrap();
        let drained = self.memtable.drain_for_flush();
        if drained.seq_batches.is_empty() && drained.unseq_batches.is_empty() {
            return Ok(0);
        }

        let mut edits = Vec::new();
        let mut files_written = 0usize;

        for (is_seq, batches) in [(true, drained.seq_batches), (false, drained.unseq_batches)] {
            if batches.is_empty() {
                continue;
            }
            let mut by_partition: BTreeMap<i64, Vec<DeviceBatch>> = BTreeMap::new();
            for b in batches {
                if b.timestamps.is_empty() {
                    continue;
                }
                let pid = align_bucket(
                    b.timestamps[0],
                    self.config.partition_interval_ms,
                    self.config.tz_offset_ms,
                );
                by_partition.entry(pid).or_default().push(b);
            }

            for (partition_id, part_batches) in by_partition {
                let file_id = self.manifest.lock().unwrap().allocate_file_id();
                let track = if is_seq { "seq" } else { "unseq" };
                let rel_path = format!("p_{partition_id}/{track}_{file_id:06}.rxf");
                let full_path = self.rxf_root.join(&rel_path);

                let mut min_t = i64::MAX;
                let mut max_t = i64::MIN;
                let mut writer =
                    RxfWriter::create_atomic(&full_path, self.config.rxf_options.clone())?;
                for b in &part_batches {
                    min_t = min_t.min(b.timestamps[0]);
                    max_t = max_t.max(*b.timestamps.last().unwrap());
                    writer.write_device_batch(b)?;
                }
                let stats = writer.finish()?;

                edits.push(VersionEdit::AddFile(FileMeta {
                    file_id,
                    partition_id,
                    is_seq,
                    min_time: min_t,
                    max_time: max_t,
                    file_size: stats.total_file_bytes as u64,
                    rel_path,
                }));
                files_written += 1;
            }
        }

        edits.push(VersionEdit::AdvanceWalSeq(wal_seq));
        self.manifest.lock().unwrap().commit_edits(edits)?;
        self.wal.rotate_and_purge()?;

        Ok(files_written)
    }

    /// Sub-microsecond `LAST(col)` query: hits in-memory `LastValueCache` first,
    /// falls back to zero-decode `.rxf` ChunkStatistics on cold restart.
    pub fn query_last(&self, device_path: &str, col_id: ColumnId) -> Result<Option<(Timestamp, f64)>> {
        let device_id = {
            let cat = self.catalog.lock().unwrap();
            cat.get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?
                .device_id
        };

        if let Some(hit) = self.memtable.get_last_value(device_id, col_id) {
            return Ok(Some(hit));
        }

        let mut files: Vec<FileMeta> = self
            .manifest
            .lock()
            .unwrap()
            .state
            .files
            .values()
            .cloned()
            .collect();
        files.sort_by(|a, b| b.max_time.cmp(&a.max_time));

        let mut best: Option<(Timestamp, f64)> = None;
        for f in files {
            if let Some((bt, _)) = best {
                if f.max_time < bt {
                    break;
                }
            }
            let full_path = self.rxf_root.join(&f.rel_path);
            let reader = RxfReader::open(&full_path)?;
            if let Some((t, v)) = reader.read_last_value(device_id, col_id) {
                match best {
                    Some((bt, _)) if t <= bt => {}
                    _ => best = Some((t, v)),
                }
            }
        }

        if let Some((t, v)) = best {
            self.memtable.update_last_value_cache(device_id, col_id, t, v);
        }
        Ok(best)
    }

    /// Queries raw `(timestamps, ColumnData)` across both persisted `.rxf` files and active MemTable.
    /// Subject to L3 (`CircuitBreak95`) read circuit-breaker under extreme memory pressure.
    pub fn query_range(
        &self,
        device_path: &str,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<(Vec<Timestamp>, ColumnData)> {
        self.check_read_circuit_breaker()?;

        let (device_id, col_dt) = {
            let cat = self.catalog.lock().unwrap();
            let dev = cat
                .get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?;
            let tpl = cat
                .get_template(dev.template_id)
                .ok_or_else(|| RexError::SchemaMismatch("Template missing".into()))?;
            let col = tpl
                .column_by_id(col_id)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Column {col_id} not in template")))?;
            (dev.device_id, col.data_type)
        };

        let files: Vec<FileMeta> = self
            .manifest
            .lock()
            .unwrap()
            .state
            .files
            .values()
            .filter(|f| f.max_time >= start_ts && f.min_time <= end_ts)
            .cloned()
            .collect();

        let mut merged: BTreeMap<Timestamp, ColumnDataPoint> = BTreeMap::new();

        for f in files {
            let full_path = self.rxf_root.join(&f.rel_path);
            let mut reader = RxfReader::open(&full_path)?;
            if let Ok((ts_vec, col_data)) =
                reader.read_device_range(device_id, col_id, start_ts, end_ts)
            {
                for (i, ts) in ts_vec.into_iter().enumerate() {
                    let pt = match &col_data {
                        ColumnData::Bool(v) => ColumnDataPoint::Bool(v[i]),
                        ColumnData::Int32(v) => ColumnDataPoint::Int32(v[i]),
                        ColumnData::Int64(v) => ColumnDataPoint::Int64(v[i]),
                        ColumnData::Float32(v) => ColumnDataPoint::Float32(v[i]),
                        ColumnData::Float64(v) => ColumnDataPoint::Float64(v[i]),
                        ColumnData::String(v) => ColumnDataPoint::String(v[i].clone()),
                    };
                    merged.insert(ts, pt);
                }
            }
        }

        let mem_pts = self
            .memtable
            .query_column_range(device_id, col_id, start_ts, end_ts);
        for (ts, pt) in mem_pts {
            merged.insert(ts, pt);
        }

        let mut out_ts = Vec::with_capacity(merged.len());
        let mut out_col = ColumnData::empty_of(col_dt);
        for (ts, pt) in merged {
            out_ts.push(ts);
            match (&mut out_col, pt) {
                (ColumnData::Bool(v), ColumnDataPoint::Bool(x)) => v.push(x),
                (ColumnData::Int32(v), ColumnDataPoint::Int32(x)) => v.push(x),
                (ColumnData::Int64(v), ColumnDataPoint::Int64(x)) => v.push(x),
                (ColumnData::Float32(v), ColumnDataPoint::Float32(x)) => v.push(x),
                (ColumnData::Float64(v), ColumnDataPoint::Float64(x)) => v.push(x),
                (ColumnData::String(v), ColumnDataPoint::String(x)) => v.push(x),
                _ => {}
            }
        }

        Ok((out_ts, out_col))
    }

    /// Energy-optimized `1m / 5m / 15m / 1h` rollup query:
    /// Merges disk `RollupRegion` blocks (Seq + Unseq) with live unflushed MemTable points.
    pub fn query_rollup(
        &self,
        device_path: &str,
        col_id: ColumnId,
        granularity: RollupGranularity,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<Vec<RollupBucket>> {
        self.check_read_circuit_breaker()?;

        let device_id = {
            let cat = self.catalog.lock().unwrap();
            cat.get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?
                .device_id
        };

        let base_gran = granularity.base_granularity();
        let files: Vec<FileMeta> = self
            .manifest
            .lock()
            .unwrap()
            .state
            .files
            .values()
            .filter(|f| f.max_time >= start_ts && f.min_time <= end_ts)
            .cloned()
            .collect();

        let mut merged_base: BTreeMap<Timestamp, RollupBucket> = BTreeMap::new();

        for f in files {
            let full_path = self.rxf_root.join(&f.rel_path);
            let mut reader = RxfReader::open(&full_path)?;
            let buckets = reader.read_rollup(
                device_id,
                col_id,
                base_gran,
                start_ts,
                end_ts,
                self.config.tz_offset_ms,
            )?;
            for b in buckets {
                merged_base
                    .entry(b.bucket_ts)
                    .and_modify(|cur| cur.merge(&b))
                    .or_insert(b);
            }
        }

        let mem_pts = self
            .memtable
            .query_column_range(device_id, col_id, start_ts, end_ts);
        for (ts, pt) in mem_pts {
            if let Some(val) = pt.as_f64() {
                let bts = align_bucket(ts, base_gran.as_ms(), self.config.tz_offset_ms);
                merged_base
                    .entry(bts)
                    .and_modify(|cur| cur.update(ts, val))
                    .or_insert_with(|| RollupBucket::new(bts, ts, val));
            }
        }

        let base_vec: Vec<RollupBucket> = merged_base.into_values().collect();
        if granularity == base_gran {
            Ok(base_vec)
        } else {
            Ok(merge_rollup_buckets(
                &base_vec,
                granularity.as_ms(),
                self.config.tz_offset_ms,
            ))
        }
    }

    pub fn active_file_count(&self) -> usize {
        self.manifest.lock().unwrap().state.files.len()
    }
}

fn current_unix_ms() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]
    use crate::guard::query_os_disk_space;
    use crate::guard::DiskSpaceInfo;
    use rexdb_common::{DataType, MemoryPoolKind};
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::sync::Barrier;

    fn test_template_cols() -> Vec<ColumnSchema> {
        vec![
            ColumnSchema::new(0, "power_kw", DataType::Float64),
            ColumnSchema::new(1, "total_kwh", DataType::Float64),
        ]
    }

    #[test]
    fn test_m2_write_unseq_flush_and_rollups() {
        let dir = std::env::temp_dir().join("rexdb_m2_write_flush");
        let _ = fs::remove_dir_all(&dir);

        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = engine.register_template("pv", test_template_cols()).unwrap();
        engine.register_device(1, tpl, "root.st1.inv01").unwrap();

        let base_ts: i64 = 1_765_843_200_000;
        let ts2: Vec<i64> = (180..360).map(|i| base_ts + i * 5_000).collect();
        let p2: Vec<f64> = (180..360).map(|_| 20.0).collect();
        let e2: Vec<f64> = (180..360).map(|i| 100.0 + i as f64 * 0.1).collect();
        engine
            .write_batch(
                "root.st1.inv01",
                ts2,
                vec![(0, ColumnData::Float64(p2)), (1, ColumnData::Float64(e2))],
            )
            .unwrap();

        let ts1: Vec<i64> = (0..180).map(|i| base_ts + i * 5_000).collect();
        let p1: Vec<f64> = (0..180).map(|_| 10.0).collect();
        let e1: Vec<f64> = (0..180).map(|i| 100.0 + i as f64 * 0.1).collect();
        engine
            .write_batch(
                "root.st1.inv01",
                ts1,
                vec![(0, ColumnData::Float64(p1)), (1, ColumnData::Float64(e1))],
            )
            .unwrap();

        let (rt_mem, _) = engine
            .query_range("root.st1.inv01", 0, base_ts, base_ts + 3_600_000)
            .unwrap();
        assert_eq!(rt_mem.len(), 360);

        let written = engine.flush().unwrap();
        assert_eq!(written, 2);
        assert_eq!(engine.active_file_count(), 2);

        let (rt_disk, _) = engine
            .query_range("root.st1.inv01", 0, base_ts, base_ts + 3_600_000)
            .unwrap();
        assert_eq!(rt_disk.len(), 360);

        let (lt, lv) = engine.query_last("root.st1.inv01", 0).unwrap().unwrap();
        assert_eq!(lt, base_ts + 359 * 5_000);
        assert_eq!(lv, 20.0);

        let r15 = engine
            .query_rollup(
                "root.st1.inv01",
                0,
                RollupGranularity::FifteenMin,
                base_ts,
                base_ts + 3_600_000,
            )
            .unwrap();
        assert_eq!(r15.len(), 2);
        assert!((r15[0].avg() - 10.0).abs() < 1e-6);
        assert!((r15[1].avg() - 20.0).abs() < 1e-6);

        let r1h = engine
            .query_rollup(
                "root.st1.inv01",
                0,
                RollupGranularity::OneHour,
                base_ts,
                base_ts + 3_600_000,
            )
            .unwrap();
        assert_eq!(r1h.len(), 1);
        assert!((r1h[0].avg() - 15.0).abs() < 1e-6);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m2_crash_recovery_torn_wal_and_orphan_cleanup() {
        let dir = std::env::temp_dir().join("rexdb_m2_crash_recovery");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;

        {
            let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
            let tpl = engine.register_template("pv", test_template_cols()).unwrap();
            engine.register_device(1, tpl, "root.st1.inv01").unwrap();

            let ts: Vec<i64> = (0..100).map(|i| base_ts + i * 5_000).collect();
            let pw: Vec<f64> = (0..100).map(|i| 50.0 + i as f64).collect();
            let en: Vec<f64> = (0..100).map(|i| 1000.0 + i as f64).collect();
            engine
                .write_batch(
                    "root.st1.inv01",
                    ts,
                    vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(en))],
                )
                .unwrap();
        }

        let wal_file = dir.join("wal").join("wal_000001.wal");
        let mut f = OpenOptions::new().append(true).open(&wal_file).unwrap();
        f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02]).unwrap();
        f.sync_all().unwrap();
        drop(f);

        let orphan_tmp = dir.join("data").join("orphan_crash.rxf.tmp");
        fs::write(&orphan_tmp, b"partial rxf data").unwrap();

        let recovered = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        assert!(!orphan_tmp.exists());

        let (rt, rc) = recovered
            .query_range("root.st1.inv01", 0, base_ts, base_ts + 1_000_000)
            .unwrap();
        assert_eq!(rt.len(), 100);
        if let ColumnData::Float64(vals) = rc {
            assert_eq!(vals[0], 50.0);
            assert_eq!(vals[99], 149.0);
        } else {
            panic!("Expected Float64");
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m2_memory_bounded_auto_flush() {
        let dir = std::env::temp_dir().join("rexdb_m2_low_mem");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;

        let cfg = EngineConfig {
            max_memory_bytes: 256 * 1024,
            ..Default::default()
        };
        let engine = RexEngine::open(&dir, cfg).unwrap();
        let tpl = engine.register_template("pv", test_template_cols()).unwrap();
        engine.register_device(1, tpl, "root.st1.inv01").unwrap();

        for b in 0..10 {
            let offset = b * 1000;
            let ts: Vec<i64> = (offset..offset + 1000)
                .map(|i| base_ts + (i as i64) * 5_000)
                .collect();
            let pw = vec![42.5; 1000];
            let en = vec![999.0; 1000];
            engine
                .write_batch(
                    "root.st1.inv01",
                    ts,
                    vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(en))],
                )
                .unwrap();
        }

        assert!(engine.active_file_count() >= 1);
        let (rt, _) = engine
            .query_range("root.st1.inv01", 0, base_ts, base_ts + 100_000_000)
            .unwrap();
        assert_eq!(rt.len(), 10_000);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m2_concurrent_multithreaded_writes_group_commit() {
        let dir = std::env::temp_dir().join("rexdb_m2_concurrent_writes");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let tpl = engine.register_template("pv", test_template_cols()).unwrap();

        let num_threads = 8usize;
        let batches_per_thread = 25usize;
        let rows_per_batch = 20usize;

        for t in 0..num_threads {
            engine
                .register_device(1, tpl, format!("root.st1.inv{t:02}"))
                .unwrap();
        }

        let barrier = Arc::new(Barrier::new(num_threads));
        let mut handles = Vec::new();
        for t in 0..num_threads {
            let eng = Arc::clone(&engine);
            let bar = Arc::clone(&barrier);
            let dev_path = format!("root.st1.inv{t:02}");
            handles.push(thread::spawn(move || {
                for b in 0..batches_per_thread {
                    let start = b * rows_per_batch;
                    let ts: Vec<i64> = (start..start + rows_per_batch)
                        .map(|i| base_ts + (i as i64) * 5_000)
                        .collect();
                    let pw = vec![(t as f64 + 1.0) * 10.0; rows_per_batch];
                    let en = vec![100.0; rows_per_batch];
                    // Synchronize writers so all 8 hit GroupCommitWal concurrently
                    bar.wait();
                    eng.write_batch(
                        &dev_path,
                        ts,
                        vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(en))],
                    )
                    .unwrap();
                }
            }));
        }

        // Concurrent reader thread polling LAST while writers are active
        let reader_eng = Arc::clone(&engine);
        let reader_handle = thread::spawn(move || {
            for _ in 0..30 {
                let _ = reader_eng.query_last("root.st1.inv00", 0);
                thread::sleep(Duration::from_millis(1));
            }
        });

        for h in handles {
            h.join().unwrap();
        }
        reader_handle.join().unwrap();

        let stats = engine.wal_stats();
        assert_eq!(stats.total_batches, (num_threads * batches_per_thread) as u64);
        println!(
            "GroupCommit WAL coalescing: {} batches in {} fsyncs ({:.2}x)",
            stats.total_batches,
            stats.total_fsyncs,
            stats.total_batches as f64 / stats.total_fsyncs.max(1) as f64
        );
        // Barrier-aligned 8 concurrent writers must coalesce into strictly fewer fsyncs than batches
        assert!(
            stats.total_fsyncs < stats.total_batches,
            "expected Group Commit coalescing: fsyncs={} batches={}",
            stats.total_fsyncs,
            stats.total_batches
        );

        engine.flush().unwrap();
        for t in 0..num_threads {
            let dev_path = format!("root.st1.inv{t:02}");
            let (rt, _) = engine
                .query_range(&dev_path, 0, base_ts, base_ts + 10_000_000)
                .unwrap();
            assert_eq!(rt.len(), batches_per_thread * rows_per_batch);
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m2_three_tier_memory_backpressure() {
        let dir = std::env::temp_dir().join("rexdb_m2_3tier_mem");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;

        let cfg = EngineConfig {
            max_memory_bytes: 1000,
            ..Default::default()
        };
        let engine = RexEngine::open(&dir, cfg).unwrap();
        let tpl = engine.register_template("pv", test_template_cols()).unwrap();
        engine.register_device(1, tpl, "root.st1.inv01").unwrap();

        let pool = engine.memory_pool();
        let _r_meta = pool.try_reserve(MemoryPoolKind::MetaAndIndex, 200).unwrap();
        let _r_query = pool.try_reserve(MemoryPoolKind::QueryExecution, 300).unwrap();
        let _r_comp = pool.try_reserve(MemoryPoolKind::Compaction, 100).unwrap();

        // --- L2 (Throttle90: 92%): reads still allowed; writer stalls then succeeds once memory frees ---
        let r_throttle = pool.try_reserve(MemoryPoolKind::WriteBuffer, 320).unwrap();
        assert_eq!(pool.watermark_level(), WatermarkLevel::Throttle90);
        assert!(engine
            .query_range("root.st1.inv01", 0, base_ts, base_ts + 10_000)
            .is_ok());

        let releaser = thread::spawn(move || {
            thread::sleep(Duration::from_millis(12));
            drop(r_throttle);
        });
        engine
            .write_batch(
                "root.st1.inv01",
                vec![base_ts],
                vec![(0, ColumnData::Float64(vec![7.7])), (1, ColumnData::Float64(vec![1.0]))],
            )
            .expect("L2 Throttle90 write should succeed after memory drops below 90%");
        releaser.join().unwrap();
        engine.flush().unwrap();
        assert_eq!(pool.watermark_level(), WatermarkLevel::Normal);

        // --- L3 (CircuitBreak95: 96%): heavy reads circuit-broken and writes fast-failed ---
        let r_write = pool.try_reserve(MemoryPoolKind::WriteBuffer, 360).unwrap();
        assert_eq!(pool.watermark_level(), WatermarkLevel::CircuitBreak95);

        assert!(engine
            .query_range("root.st1.inv01", 0, base_ts, base_ts + 10_000)
            .is_err());
        assert!(engine
            .query_rollup(
                "root.st1.inv01",
                0,
                RollupGranularity::OneMin,
                base_ts,
                base_ts + 10_000,
            )
            .is_err());
        assert!(engine
            .write_batch(
                "root.st1.inv01",
                vec![base_ts + 5_000],
                vec![(0, ColumnData::Float64(vec![1.0])), (1, ColumnData::Float64(vec![1.0]))],
            )
            .is_err());

        // Release pinned WriteBuffer reservation -> drops to 60% (Normal), reads & writes recover!
        drop(r_write);
        assert_eq!(pool.watermark_level(), WatermarkLevel::Normal);
        engine
            .write_batch(
                "root.st1.inv01",
                vec![base_ts + 5_000],
                vec![(0, ColumnData::Float64(vec![9.9])), (1, ColumnData::Float64(vec![1.0]))],
            )
            .unwrap();
        let (rt, _) = engine
            .query_range("root.st1.inv01", 0, base_ts, base_ts + 10_000)
            .unwrap();
        assert_eq!(rt.len(), 2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m2_disk_space_os_probe_and_degradation() {
        let dir = std::env::temp_dir().join("rexdb_m2_disk_guard");
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // Real OS probe on Windows (GetDiskFreeSpaceExW) and 64-bit Linux (statvfs)
        #[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]
        {
            let info = query_os_disk_space(&dir).expect("OS disk space probe failed");
            assert!(info.total_bytes > 0);
            assert!(info.available_bytes <= info.total_bytes);
            println!(
                "OS disk probe ({}): available={:.2} GB / total={:.2} GB",
                std::env::consts::OS,
                info.available_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
                info.total_bytes as f64 / (1024.0 * 1024.0 * 1024.0)
            );

            // End-to-end engine verification: real OS probe auto-triggers ReadOnly when threshold exceeds free space
            let ro_dir = dir.join("ro_engine");
            let ro_cfg = EngineConfig {
                disk_guard: DiskGuardConfig {
                    auto_probe: true,
                    hard_free_bytes: u64::MAX,
                    probe_interval_ms: 0,
                    ..Default::default()
                },
                ..Default::default()
            };
            let ro_engine = RexEngine::open(&ro_dir, ro_cfg).unwrap();
            let tpl = ro_engine.register_template("pv", test_template_cols()).unwrap();
            ro_engine.register_device(1, tpl, "root.st1.inv01").unwrap();
            assert_eq!(ro_engine.disk_mode(), DiskMode::ReadOnly);
            assert!(ro_engine
                .write_batch(
                    "root.st1.inv01",
                    vec![1_765_843_200_000],
                    vec![(0, ColumnData::Float64(vec![1.0])), (1, ColumnData::Float64(vec![1.0]))],
                )
                .is_err());
            assert!(ro_engine
                .query_range("root.st1.inv01", 0, 0, i64::MAX)
                .is_ok());
        }

        // Deterministic Normal -> Degraded -> ReadOnly threshold evaluation
        let guard = DiskGuard::new(DiskGuardConfig::default());
        let tb = 100 * 1024 * 1024 * 1024u64; // 100 GB
        assert_eq!(
            guard.evaluate(DiskSpaceInfo {
                total_bytes: tb,
                available_bytes: 50 * 1024 * 1024 * 1024,
            }),
            DiskMode::Normal
        );
        assert_eq!(
            guard.evaluate(DiskSpaceInfo {
                total_bytes: tb,
                available_bytes: 5 * 1024 * 1024 * 1024, // 5% < 10%
            }),
            DiskMode::Degraded
        );
        assert_eq!(
            guard.evaluate(DiskSpaceInfo {
                total_bytes: tb,
                available_bytes: 2 * 1024 * 1024 * 1024, // 2% < 3%
            }),
            DiskMode::ReadOnly
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m2_table_model_and_clock_skew_guard() {
        let dir = std::env::temp_dir().join("rexdb_m2_table_and_guards");
        let _ = fs::remove_dir_all(&dir);

        let cfg = EngineConfig {
            clock_skew: ClockSkewConfig {
                enabled: true,
                max_past_ms: 86_400_000,
                max_future_ms: 3_600_000,
            },
            ..Default::default()
        };
        let engine = RexEngine::open(&dir, cfg).unwrap();
        engine
            .register_table(
                "pv_plant",
                vec!["station".into(), "inv".into()],
                test_template_cols(),
            )
            .unwrap();
        let dev = engine
            .register_table_device("pv_plant", &[("station", "st01"), ("inv", "inv01")])
            .unwrap();

        // 1970 RTC battery-loss timestamp rejected
        assert!(engine
            .write_batch(
                &dev.path,
                vec![0],
                vec![(0, ColumnData::Float64(vec![1.0])), (1, ColumnData::Float64(vec![1.0]))],
            )
            .is_err());

        let now = current_unix_ms();
        engine
            .write_batch(
                &dev.path,
                vec![now],
                vec![(0, ColumnData::Float64(vec![12.3])), (1, ColumnData::Float64(vec![45.6]))],
            )
            .unwrap();

        assert_eq!(
            engine.query_devices_by_tag("pv_plant", "station", "st01").len(),
            1
        );

        // ReadOnly mode rejects writes while reads remain available
        engine.set_disk_mode(DiskMode::ReadOnly);
        assert!(engine
            .write_batch(
                &dev.path,
                vec![now + 5_000],
                vec![(0, ColumnData::Float64(vec![12.4])), (1, ColumnData::Float64(vec![45.7]))],
            )
            .is_err());
        let last = engine.query_last(&dev.path, 0).unwrap().unwrap();
        assert_eq!(last.1, 12.3);

        let _ = fs::remove_dir_all(&dir);
    }
}
