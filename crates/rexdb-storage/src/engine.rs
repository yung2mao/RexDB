use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rexdb_common::{
    ColumnId, ColumnSchema, DataType, DeviceId, GlobalMemoryPool, MemoryPoolConfig, MemoryPoolKind,
    MemoryReservation, Result, RexError, TableId, Timestamp, WatermarkLevel,
};
use rexdb_file::format::{align_bucket, merge_rollup_buckets};
use rexdb_file::{
    ColumnData, DeviceBatch, RollupBucket, RollupGranularity, RxfReader, RxfWriteOptions, RxfWriter,
};
use rexdb_schema::{DeviceEntry, SchemaCatalog, SchemaConfig, TemplateId};

use crate::backup::{
    copy_file_with_sha256, write_bytes_with_sha256, BackupFileEntry, BackupManifest, BackupReport,
    BACKUP_MANIFEST_FILENAME, BACKUP_MANIFEST_VERSION,
};
use crate::compaction::{
    execute_compaction_task, plan_compactions, plan_full_compactions, CompactionStats,
    CompactionTask,
};
use crate::guard::{ClockSkewConfig, DiskGuard, DiskGuardConfig, DiskMode};
use crate::manifest::{FileMeta, Manifest, VersionEdit};
use crate::memtable::{ColumnDataPoint, ShardedMemTable};
use crate::reader_cache::{FileGuard, PendingUnlinks, ReaderCache, Version};
use crate::tombstone::{Tombstone, TombstoneStore};
use crate::ttl::{TtlPolicy, TtlReclaimStats};
use crate::wal::{GroupCommitWal, WalStats, WalSyncMode};

/// Maximum number of adjacent dirty base buckets coalesced into a single `query_range` scan (F1).
const MAX_DIRTY_SPAN_BUCKETS: usize = 64;
/// Hard ceiling on estimated raw points per coalesced dirty-bucket span (~1 MiB at 16 B/point),
/// keeping `QueryExecutionPool` reservations bounded on 16–256 MB edge devices.
const MAX_DIRTY_SPAN_POINTS: u64 = 65_536;
/// Conservative byte estimate per numeric `(timestamp, value)` point for `QueryExecutionPool`.
const DIRTY_SPAN_BYTES_PER_POINT: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
struct DirtyBucketSpan {
    /// Strictly ascending, contiguous aligned base bucket timestamps (`step = base_step`).
    buckets: Vec<Timestamp>,
    /// Inclusive clamped scan start (`buckets[0].max(start_ts)`).
    span_start: Timestamp,
    /// Inclusive clamped scan end (`(buckets.last() + base_step - 1).min(end_ts)`).
    span_end: Timestamp,
    /// Estimated raw points across all sources contributing to this span.
    est_points: u64,
}

/// Coalesces sorted dirty base buckets into contiguous time intervals capped by both
/// `max_buckets` and `max_points` so each contiguous run issues a single `query_range`
/// without over-reserving `QueryExecutionPool`.
///
/// Returns `(coalesced_spans, out_of_range_buckets)` where `out_of_range_buckets` have
/// an empty intersection with `[start_ts, end_ts]` and should be removed from `merged_base`.
fn coalesce_dirty_buckets(
    dirty_buckets: &BTreeSet<Timestamp>,
    merged_base: &BTreeMap<Timestamp, RollupBucket>,
    base_step: i64,
    start_ts: Timestamp,
    end_ts: Timestamp,
    max_buckets: usize,
    max_points: u64,
) -> (Vec<DirtyBucketSpan>, Vec<Timestamp>) {
    let max_buckets = max_buckets.max(1);
    let max_points = max_points.max(1);
    let mut spans: Vec<DirtyBucketSpan> = Vec::new();
    let mut out_of_range: Vec<Timestamp> = Vec::new();

    for &bts in dirty_buckets {
        let b_start = bts.max(start_ts);
        let b_end = bts.saturating_add(base_step - 1).min(end_ts);
        if b_start > b_end {
            out_of_range.push(bts);
            continue;
        }
        let pts = merged_base.get(&bts).map_or(0, |b| b.count);

        let can_extend = spans.last().is_some_and(|last| {
            let is_adjacent = last
                .buckets
                .last()
                .and_then(|&prev| prev.checked_add(base_step))
                == Some(bts);
            is_adjacent
                && last.buckets.len() < max_buckets
                && last.est_points.saturating_add(pts) <= max_points
        });

        if can_extend {
            let last = spans.last_mut().unwrap();
            last.buckets.push(bts);
            last.span_end = b_end;
            last.est_points = last.est_points.saturating_add(pts);
        } else {
            spans.push(DirtyBucketSpan {
                buckets: vec![bts],
                span_start: b_start,
                span_end: b_end,
                est_points: pts,
            });
        }
    }

    (spans, out_of_range)
}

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

struct FlushSignal {
    requested: bool,
    in_flight: bool,
    completed_gen: u64,
    shutdown: bool,
}

/// Shared storage core accessed by both foreground operations and the background `rexdb-flusher` thread.
struct FlushCore {
    rxf_root: PathBuf,
    config: EngineConfig,
    manifest: Mutex<Manifest>,
    current_version: RwLock<Arc<Version>>,
    reader_cache: ReaderCache,
    pending_unlinks: Arc<PendingUnlinks>,
    wal: GroupCommitWal,
    memtable: ShardedMemTable,
    /// Shared read-lock on concurrent writes (`wal + memtable`), brief exclusive write-lock
    /// only during the microsecond Active -> Immutable freeze boundary in `flush`.
    write_freeze_lock: RwLock<()>,
    flush_lock: Mutex<()>,
}

impl FlushCore {
    fn current_version(&self) -> Arc<Version> {
        Arc::clone(&self.current_version.read().unwrap())
    }

    fn commit_version_edits_and_release_frozen(
        &self,
        edits: Vec<VersionEdit>,
        release_frozen_id: Option<u64>,
    ) -> Result<()> {
        // Hold `manifest` across the `current_version` swap so concurrent flushes and
        // compactions ALWAYS publish versions in exact MANIFEST commit order (eliminating
        // stale version overwrites that could lose flushed files or resurrect deleted ones).
        let (old_ver, retired_guards) = {
            let mut m = self.manifest.lock().unwrap();
            m.commit_edits(edits)?;

            let mut cur = self.current_version.write().unwrap();
            let mut new_files: BTreeMap<u64, Arc<FileGuard>> = BTreeMap::new();
            for (&fid, meta) in &m.state.files {
                if let Some(existing) = cur.files.get(&fid) {
                    new_files.insert(fid, Arc::clone(existing));
                } else {
                    let full_path = self.rxf_root.join(&meta.rel_path);
                    new_files.insert(
                        fid,
                        FileGuard::new(
                            meta.clone(),
                            full_path,
                            Arc::clone(&self.pending_unlinks),
                        ),
                    );
                }
            }

            let mut retired_guards = Vec::new();
            for (&fid, guard) in &cur.files {
                if !m.state.files.contains_key(&fid) {
                    guard.mark_retired();
                    retired_guards.push((fid, Arc::clone(guard)));
                }
            }

            // Atomically publish new Version AND remove the flushed FrozenMemTable under
            // the same `current_version` write-lock so concurrent readers taking a snapshot
            // under `current_version.read()` NEVER miss in-flight flushed rows (F1 fix).
            let new_ver = Version::new(new_files);
            let old = std::mem::replace(&mut *cur, new_ver);
            if let Some(fid) = release_frozen_id {
                self.memtable.release_frozen(fid);
            }
            (old, retired_guards)
        };

        // Invalidate retired files from ReaderCache AFTER `mark_retired()` and OUTSIDE
        // manifest/version locks so in-flight `get_or_open()` calls cannot re-cache them.
        for (fid, _) in &retired_guards {
            self.reader_cache.invalidate(*fid);
        }
        // Drop local references outside all locks: any retired file no longer pinned by
        // an older live `Version` or active `PinnedReader` is unlinked here.
        drop(retired_guards);
        drop(old_ver);
        self.pending_unlinks.retry_all();
        Ok(())
    }

    fn commit_version_edits(&self, edits: Vec<VersionEdit>) -> Result<()> {
        self.commit_version_edits_and_release_frozen(edits, None)
    }

    /// Atomically captures `(Arc<Version>, in-memory MemTable points)` under `current_version.read()`,
    /// guaranteeing linearizable read visibility across Active MemTable, ImmutableMemTables, and `.rxf` files.
    fn read_snapshot_for_column(
        &self,
        device_id: DeviceId,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> (Arc<Version>, BTreeMap<Timestamp, ColumnDataPoint>) {
        let ver_guard = self.current_version.read().unwrap();
        let ver = Arc::clone(&*ver_guard);
        let mem_pts = self
            .memtable
            .query_column_range(device_id, col_id, start_ts, end_ts);
        (ver, mem_pts)
    }

    fn flush_with_wal_cap(&self, wal_seq_cap: Option<u64>) -> Result<usize> {
        let _guard = self.flush_lock.lock().unwrap();

        // Microsecond freeze boundary: guarantee all writes <= frozen_wal_seq are in `frozen`
        let (frozen, frozen_wal_seq) = {
            let _freeze_guard = self.write_freeze_lock.write().unwrap();
            let seq = match wal_seq_cap {
                Some(cap) => self.wal.last_seq().min(cap),
                None => self.wal.last_seq(),
            };
            let Some(frozen) = self.memtable.freeze_active() else {
                return Ok(0);
            };
            (frozen, seq)
        };

        // Write `.rxf` files outside `write_freeze_lock` while concurrent reads see `frozen`!
        let write_res: Result<(Vec<VersionEdit>, usize)> = (|| {
            let mut edits = Vec::new();
            let mut files_written = 0usize;

            for (is_seq, batches) in [(true, &frozen.seq_batches), (false, &frozen.unseq_batches)] {
                if batches.is_empty() {
                    continue;
                }
                let mut by_partition: BTreeMap<i64, Vec<DeviceBatch>> = BTreeMap::new();
                for b in batches {
                    if b.timestamps.is_empty() {
                        continue;
                    }
                    for (pid, part_batch) in split_batch_by_partition(
                        b,
                        self.config.partition_interval_ms,
                        self.config.tz_offset_ms,
                    ) {
                        by_partition.entry(pid).or_default().push(part_batch);
                    }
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

            edits.push(VersionEdit::AdvanceWalSeq(frozen_wal_seq));
            self.commit_version_edits_and_release_frozen(edits.clone(), Some(frozen.id))?;
            Ok((edits, files_written))
        })();

        let (_, files_written) = write_res?;
        drop(frozen);

        // Safely purge ONLY WAL segments whose max_seq <= frozen_wal_seq
        self.wal.purge_up_to(frozen_wal_seq)?;

        Ok(files_written)
    }
}

/// Single-node embedded RexDB storage engine (M2).
/// Combines Dual-Model SchemaCatalog + Multi-Producer GroupCommitWal + MANIFEST +
/// Sharded Dual-Track MemTable + Background Async Flusher + 3-Tier Memory Backpressure + OS DiskGuard + `.rxf`.
pub struct RexEngine {
    data_dir: PathBuf,
    memory_pool: Arc<GlobalMemoryPool>,
    catalog: RwLock<SchemaCatalog>,
    core: Arc<FlushCore>,
    flush_sig: Arc<(Mutex<FlushSignal>, Condvar)>,
    flusher: Option<JoinHandle<()>>,
    compaction_lock: Mutex<()>,
    disk_guard: Mutex<DiskGuard>,
    tombstones: Mutex<TombstoneStore>,
    ttl_policy: Mutex<TtlPolicy>,
}

impl Drop for RexEngine {
    fn drop(&mut self) {
        {
            let (lock, cvar) = &*self.flush_sig;
            let mut sig = lock.lock().unwrap();
            sig.shutdown = true;
            cvar.notify_all();
        }
        if let Some(h) = self.flusher.take() {
            let _ = h.join();
        }
    }
}

impl RexEngine {
    /// Opens or initializes a RexDB instance at `data_dir`, executing full crash recovery:
    /// 1. Replay Schema WAL first.
    /// 2. Replay MANIFEST (including persisted TTL policy & watermarks) & clean up orphan files.
    /// 3. Streaming, memory-bounded replay of Data WAL (auto-flushes if MemTable hits watermark).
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
        let restored_ttl_policy = manifest.state.ttl_policy.clone();

        // Step 3: Streaming memory-bounded Data WAL replay (never loads entire WAL into RAM)
        let memtable = ShardedMemTable::new(config.memtable_shards, Arc::clone(&memory_pool));
        let disk_guard = DiskGuard::new(config.disk_guard);
        let tombstones = TombstoneStore::open(&data_dir)?;
        let reader_cache = ReaderCache::new(256, Arc::clone(&memory_pool));

        let mut manifest_for_replay = manifest;
        let max_wal_seq = GroupCommitWal::replay_each(&wal_dir, flushed_wal_seq, |rec| {
            let filtered_cols: Vec<(ColumnId, ColumnData)> =
                if let Some(dev) = catalog.get_device_by_id(rec.batch.device_id) {
                    if let Some(tpl) = catalog.get_template(dev.template_id) {
                        rec.batch
                            .columns
                            .into_iter()
                            .filter(|(cid, cd)| {
                                tpl.column_by_id(*cid)
                                    .map(|cs| cs.data_type == cd.data_type())
                                    .unwrap_or(false)
                            })
                            .collect()
                    } else {
                        Vec::new()
                    }
                } else {
                    rec.batch.columns
                };
            if filtered_cols.is_empty() {
                return Ok(());
            }
            let batch = DeviceBatch {
                device_id: rec.batch.device_id,
                timestamps: rec.batch.timestamps,
                columns: filtered_cols,
            };
            if memtable.should_flush() {
                flush_during_recovery(
                    &rxf_root,
                    &config,
                    &memtable,
                    &mut manifest_for_replay,
                    rec.seq_no.saturating_sub(1),
                )?;
            }
            if memtable.insert_batch(&batch).is_err() {
                flush_during_recovery(
                    &rxf_root,
                    &config,
                    &memtable,
                    &mut manifest_for_replay,
                    rec.seq_no.saturating_sub(1),
                )?;
                memtable.insert_batch(&batch)?;
            }
            Ok(())
        })?;

        let pending_unlinks = PendingUnlinks::new();
        let final_version = Version::from_manifest_files(
            &manifest_for_replay.state.files,
            &rxf_root,
            &pending_unlinks,
        );

        let wal = GroupCommitWal::open(
            &wal_dir,
            config.wal_sync_mode,
            config.wal_max_segment_bytes,
            max_wal_seq + 1,
        )?;

        let core = Arc::new(FlushCore {
            rxf_root,
            config,
            manifest: Mutex::new(manifest_for_replay),
            current_version: RwLock::new(final_version),
            reader_cache,
            pending_unlinks,
            wal,
            memtable,
            write_freeze_lock: RwLock::new(()),
            flush_lock: Mutex::new(()),
        });

        let flush_sig = Arc::new((
            Mutex::new(FlushSignal {
                requested: false,
                in_flight: false,
                completed_gen: 0,
                shutdown: false,
            }),
            Condvar::new(),
        ));

        let bg_core = Arc::clone(&core);
        let bg_sig = Arc::clone(&flush_sig);
        let flusher = thread::Builder::new()
            .name("rexdb-flusher".into())
            .spawn(move || {
                let (lock, cvar) = &*bg_sig;
                loop {
                    {
                        let mut sig = lock.lock().unwrap();
                        while !sig.requested && !sig.shutdown {
                            sig = cvar.wait(sig).unwrap();
                        }
                        if sig.shutdown {
                            break;
                        }
                        sig.requested = false;
                        sig.in_flight = true;
                    }
                    let _ = bg_core.flush_with_wal_cap(None);
                    {
                        let mut sig = lock.lock().unwrap();
                        sig.in_flight = false;
                        sig.completed_gen = sig.completed_gen.wrapping_add(1);
                        cvar.notify_all();
                    }
                }
            })?;

        Ok(Self {
            data_dir,
            memory_pool,
            catalog: RwLock::new(catalog),
            core,
            flush_sig,
            flusher: Some(flusher),
            compaction_lock: Mutex::new(()),
            disk_guard: Mutex::new(disk_guard),
            tombstones: Mutex::new(tombstones),
            ttl_policy: Mutex::new(restored_ttl_policy),
        })
    }

    /// Signals the background `rexdb-flusher` thread without blocking foreground writers.
    fn trigger_async_flush(&self) {
        let (lock, cvar) = &*self.flush_sig;
        let mut sig = lock.lock().unwrap();
        if !sig.requested {
            sig.requested = true;
            cvar.notify_one();
        }
    }

    /// Waits for an already in-flight background flush to finish (avoiding thundering-herd
    /// micro-flushes when multiple writers simultaneously hit WriteBuffer full).
    fn wait_in_flight_flush(&self) -> bool {
        let (lock, cvar) = &*self.flush_sig;
        let mut sig = lock.lock().unwrap();
        if !sig.in_flight {
            return false;
        }
        let target_gen = sig.completed_gen;
        while sig.in_flight && sig.completed_gen == target_gen && !sig.shutdown {
            sig = cvar.wait(sig).unwrap();
        }
        true
    }

    fn current_version(&self) -> Arc<Version> {
        self.core.current_version()
    }

    fn commit_version_edits(&self, edits: Vec<VersionEdit>) -> Result<()> {
        self.core.commit_version_edits(edits)
    }

    pub fn memory_pool(&self) -> &Arc<GlobalMemoryPool> {
        &self.memory_pool
    }

    pub fn wal_stats(&self) -> WalStats {
        self.core.wal.stats()
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn tz_offset_ms(&self) -> i64 {
        self.core.config.tz_offset_ms
    }

    pub fn device_exists(&self, device_path: &str) -> bool {
        self.catalog.read().unwrap().get_device(device_path).is_some()
    }

    pub fn resolve_column_id(&self, device_path: &str, col_name: &str) -> Result<ColumnId> {
        Ok(self.resolve_column_schema(device_path, col_name)?.id)
    }

    pub fn resolve_column_schema(&self, device_path: &str, col_name: &str) -> Result<ColumnSchema> {
        let cat = self.catalog.read().unwrap();
        let dev = cat
            .get_device(device_path)
            .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?;
        let tpl = cat
            .get_template(dev.template_id)
            .ok_or_else(|| RexError::SchemaMismatch("Template missing".into()))?;
        let col = tpl
            .column_by_name(col_name)
            .ok_or_else(|| RexError::SchemaMismatch(format!("Column '{col_name}' not found")))?;
        Ok(col.clone())
    }

    /// Dynamically appends new columns to the template bound to `device_path` (persisted in `schema.wal`).
    pub fn add_columns(
        &self,
        device_path: &str,
        new_columns: &[(String, DataType)],
    ) -> Result<Vec<ColumnSchema>> {
        let mut cat = self.catalog.write().unwrap();
        let tpl_id = cat
            .get_device(device_path)
            .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?
            .template_id;
        cat.add_columns_to_template(tpl_id, new_columns)
    }

    /// Replaces an existing column's data type:
    /// 1. Purges all in-memory buffered points & `LastValueCache` for `(device_id, col_id)`.
    /// 2. Flushes remaining MemTable data & rotates obsolete WAL segments so old-type WAL entries cannot resurrect.
    /// 3. Rewrites any active `.rxf` file containing `(device_id, col_id)` to physically strip the old-type values.
    /// 4. Persists the updated `DataType` in `SchemaCatalog` (`schema.wal`).
    pub fn replace_column_type(
        &self,
        device_path: &str,
        col_name: &str,
        new_type: DataType,
    ) -> Result<ColumnSchema> {
        let (device_id, template_id, col_id, old_type) = {
            let cat = self.catalog.read().unwrap();
            let dev = cat
                .get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?;
            let tpl = cat
                .get_template(dev.template_id)
                .ok_or_else(|| RexError::SchemaMismatch("Template missing".into()))?;
            let col = tpl
                .column_by_name(col_name)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Column '{col_name}' not found")))?;
            (dev.device_id, dev.template_id, col.id, col.data_type)
        };

        if old_type == new_type {
            return Ok(ColumnSchema::new(col_id, col_name, new_type));
        }

        // 1. Purge old-type column from MemTable & LastValueCache
        self.core.memtable.purge_column(device_id, col_id);
        // 2. Flush other pending writes & purge obsolete WAL segments
        self.flush()?;

        // 3. Rewrite only those active `.rxf` files that actually contain `(device_id, col_id)`
        {
            let _cguard = self.compaction_lock.lock().unwrap();
            let files_snapshot: Vec<Arc<FileGuard>> =
                self.current_version().files.values().cloned().collect();
            let tombstones_snapshot = self.tombstones.lock().unwrap().all().to_vec();

            for f in files_snapshot {
                let has_col = {
                    let reader = self.core.reader_cache.get_or_open(&f)?;
                    reader
                        .device_columns()
                        .into_iter()
                        .any(|(d, c, _)| d == device_id && c == col_id)
                };
                if !has_col {
                    continue;
                }
                let task = CompactionTask {
                    partition_id: f.meta.partition_id,
                    is_cross_space: false,
                    input_files: vec![f.meta.clone()],
                };
                let new_file_id = self.core.manifest.lock().unwrap().allocate_file_id();
                let (new_meta_opt, _dropped, _) = execute_compaction_task(
                    &self.core.rxf_root,
                    &task,
                    new_file_id,
                    self.core.config.rxf_options.clone(),
                    &self.memory_pool,
                    |d, c, ts| {
                        if d == device_id && c == col_id {
                            return false;
                        }
                        !tombstones_snapshot.iter().any(|t| t.matches_point(d, c, ts))
                    },
                )?;
                let mut edits = Vec::new();
                if let Some(meta) = new_meta_opt {
                    edits.push(VersionEdit::AddFile(meta));
                }
                edits.push(VersionEdit::RemoveFile(f.meta.file_id));
                self.commit_version_edits(edits)?;
            }
        }

        // 4. Persist schema type change in schema.wal
        self.catalog
            .write()
            .unwrap()
            .alter_column_type(template_id, col_id, new_type)?;

        Ok(ColumnSchema::new(col_id, col_name, new_type))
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

    pub fn set_global_ttl(&self, ttl_ms: Option<i64>) {
        self.ttl_policy.lock().unwrap().set_global_ttl(ttl_ms);
        let _ = self
            .core
            .manifest
            .lock()
            .unwrap()
            .commit_edits(vec![VersionEdit::SetGlobalTtl(ttl_ms)]);
    }

    pub fn set_table_ttl(&self, table_id: TableId, ttl_ms: i64) {
        self.ttl_policy
            .lock()
            .unwrap()
            .set_table_ttl(table_id, ttl_ms);
        let _ = self
            .core
            .manifest
            .lock()
            .unwrap()
            .commit_edits(vec![VersionEdit::SetTableTtl { table_id, ttl_ms }]);
    }

    pub fn set_device_ttl(&self, device_path: &str, ttl_ms: i64) -> Result<()> {
        let dev_id = {
            let cat = self.catalog.read().unwrap();
            cat.get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?
                .device_id
        };
        self.ttl_policy
            .lock()
            .unwrap()
            .set_device_ttl(dev_id, ttl_ms);
        self.core
            .manifest
            .lock()
            .unwrap()
            .commit_edits(vec![VersionEdit::SetDeviceTtl {
                device_id: dev_id,
                ttl_ms,
            }])?;
        Ok(())
    }

    /// Returns a snapshot of the current persisted TTL policy.
    pub fn ttl_policy_snapshot(&self) -> TtlPolicy {
        self.ttl_policy.lock().unwrap().clone()
    }

    pub fn expired_watermark(&self, table_id: TableId) -> Option<Timestamp> {
        self.core
            .manifest
            .lock()
            .unwrap()
            .state
            .expired_watermarks
            .get(&table_id)
            .copied()
    }

    /// Persists a logical deletion tombstone (`.del`) for `[start_ts, end_ts]`.
    /// Deleted points are immediately hidden from queries and physically stripped on next Compaction.
    pub fn delete_range(
        &self,
        device_path: &str,
        col_id: Option<ColumnId>,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<()> {
        let dev_id = {
            let cat = self.catalog.read().unwrap();
            cat.get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?
                .device_id
        };
        self.tombstones.lock().unwrap().add_tombstone(Tombstone {
            device_id: Some(dev_id),
            col_id,
            start_ts,
            end_ts,
        })
    }

    pub fn register_template(
        &self,
        name: impl Into<String>,
        columns: Vec<ColumnSchema>,
    ) -> Result<TemplateId> {
        self.catalog.write().unwrap().register_template(name, columns)
    }

    pub fn register_table(
        &self,
        name: impl Into<String>,
        tag_columns: Vec<String>,
        field_columns: Vec<ColumnSchema>,
    ) -> Result<TableId> {
        self.catalog
            .write()
            .unwrap()
            .register_table(name, tag_columns, field_columns)
    }

    pub fn register_table_device(
        &self,
        table_name: &str,
        tags: &[(&str, &str)],
    ) -> Result<DeviceEntry> {
        self.catalog
            .write()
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
            .read()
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
            .write()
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
        self.core.config.clock_skew.validate(&timestamps, now_ms)?;

        let (device_id, table_id) = {
            let cat = self.catalog.read().unwrap();
            let dev = cat
                .get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?;
            let tpl = cat
                .get_template(dev.template_id)
                .ok_or_else(|| RexError::SchemaMismatch("Template missing".into()))?;
            for (col_id, col_data) in &columns {
                if col_data.len() != timestamps.len() {
                    return Err(RexError::InvalidArgument(format!(
                        "Column id {col_id} length {} does not match timestamps length {}",
                        col_data.len(),
                        timestamps.len()
                    )));
                }
                let col_schema = tpl.column_by_id(*col_id).ok_or_else(|| {
                    RexError::SchemaMismatch(format!(
                        "Column id {col_id} not registered in template '{}' for device '{device_path}'",
                        tpl.name
                    ))
                })?;
                if col_data.data_type() != col_schema.data_type {
                    return Err(RexError::SchemaMismatch(format!(
                        "Type mismatch for column '{}' (id {}): expected {:?}, got {:?}",
                        col_schema.name,
                        col_id,
                        col_schema.data_type,
                        col_data.data_type()
                    )));
                }
            }
            (dev.device_id, dev.table_id)
        };

        // Anti-resurrection guard: reject timestamps at or before monotonic expired_watermark
        if let Some(wm) = self.expired_watermark(table_id) {
            for &ts in &timestamps {
                if ts <= wm {
                    return Err(RexError::InvalidArgument(format!(
                        "Timestamp {ts} is at or before expired_watermark {wm} for table {table_id}"
                    )));
                }
            }
        }

        let batch = DeviceBatch {
            device_id,
            timestamps,
            columns,
        };

        // 3-Tier Memory Watermark Enforcement before accepting new write
        self.enforce_write_memory_backpressure(batch.raw_byte_size())?;

        // Shared read-lock ensures no flush can freeze Active MemTable between WAL append and MemTable insert.
        let seq_no = {
            let wguard = self.core.write_freeze_lock.read().unwrap();
            // 1. Append to Group Commit WAL first (coalesces concurrent threads into 1 fsync!)
            let seq_no = self.core.wal.append_batch(&batch)?;

            // 2. Insert into Sharded Dual-Track MemTable (if pool full, wait for in-flight async flush
            //    first to prevent thundering-herd micro-flushes, then fall back to synchronous flush)
            if let Err(RexError::MemoryLimitExceeded { .. }) = self.core.memtable.insert_batch(&batch) {
                drop(wguard);
                let waited = self.wait_in_flight_flush();
                let wguard2 = self.core.write_freeze_lock.read().unwrap();
                if let Err(RexError::MemoryLimitExceeded { .. }) =
                    self.core.memtable.insert_batch(&batch)
                {
                    drop(wguard2);
                    if !waited || self.core.memtable.used_bytes() > 0 {
                        self.core.flush_with_wal_cap(Some(seq_no.saturating_sub(1)))?;
                    }
                    let _wguard3 = self.core.write_freeze_lock.read().unwrap();
                    self.core.memtable.insert_batch(&batch)?;
                }
            }
            seq_no
        };

        // 3. Post-insert non-blocking async flush trigger (zero foreground write stall!)
        if self.core.memtable.should_flush()
            || self.memory_pool.watermark_level() >= WatermarkLevel::Warning75
        {
            self.trigger_async_flush();
        }

        Ok(seq_no)
    }

    fn enforce_write_memory_backpressure(&self, requested_bytes: usize) -> Result<()> {
        let level = self.memory_pool.watermark_level();
        match level {
            WatermarkLevel::Normal => {
                if self.core.memtable.should_flush() {
                    self.trigger_async_flush();
                }
                Ok(())
            }
            WatermarkLevel::Warning75 => {
                // L1: wake background flusher without clearing ReaderCache (preserves hot read QPS)
                self.trigger_async_flush();
                Ok(())
            }
            WatermarkLevel::Throttle90 => {
                // L2: clear caches + force synchronous flush + adaptive backpressure stall (up to ~50ms)
                self.core.reader_cache.clear();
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
                // L3: clear caches + force flush and fail fast if still above throttle threshold
                self.core.reader_cache.clear();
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

    /// Atomically flushes active MemTable (Seq & Unseq separately, split strictly per TimePartition)
    /// via an `ImmutableMemTable` snapshot (zero read visibility gap), commits to `MANIFEST`,
    /// releases the immutable snapshot, and purges only WAL segments `<= flushed_wal_seq`.
    pub fn flush(&self) -> Result<usize> {
        self.core.flush_with_wal_cap(None)
    }

    /// Runs size-tiered Inner-Space / Cross-Space compaction (F6), preferring to merge smaller
    /// recent files together and folding into older large files only once the tier size-ratio
    /// threshold is met. Physically purges deleted (`.del`) and expired (`expired_watermark`)
    /// points from compacted files. Automatically pauses when `DiskGuard` is in `Degraded` or
    /// `ReadOnly` mode.
    pub fn compact(&self) -> Result<CompactionStats> {
        self.compact_with_planner(false)
    }

    /// Runs full-partition compaction (used by explicit manual `POST /api/v1/admin/compact`),
    /// compacting every partition with `>= 2` files or any Unseq file down to a single clean
    /// Seq `.rxf` file per partition. Automatically pauses when `DiskGuard` is in `Degraded` or
    /// `ReadOnly` mode.
    pub fn compact_full(&self) -> Result<CompactionStats> {
        self.compact_with_planner(true)
    }

    fn compact_with_planner(&self, full: bool) -> Result<CompactionStats> {
        if self.disk_mode() != DiskMode::Normal {
            return Ok(CompactionStats::default());
        }
        let _guard = self.compaction_lock.lock().unwrap();

        let files_snapshot = self.core.manifest.lock().unwrap().state.files.clone();
        let tasks = if full {
            plan_full_compactions(&files_snapshot, 2)
        } else {
            plan_compactions(&files_snapshot, 2)
        };
        if tasks.is_empty() {
            return Ok(CompactionStats::default());
        }

        let dev_tables: std::collections::HashMap<DeviceId, TableId> = self
            .catalog
            .read()
            .unwrap()
            .all_devices()
            .into_iter()
            .map(|d| (d.device_id, d.table_id))
            .collect();
        let watermarks = self
            .core
            .manifest
            .lock()
            .unwrap()
            .state
            .expired_watermarks
            .clone();
        let tombstones_snapshot = self.tombstones.lock().unwrap().all().to_vec();

        let mut stats = CompactionStats::default();
        for task in tasks {
            let new_file_id = self.core.manifest.lock().unwrap().allocate_file_id();
            let (new_meta_opt, dropped, task_peak_bytes) = execute_compaction_task(
                &self.core.rxf_root,
                &task,
                new_file_id,
                self.core.config.rxf_options.clone(),
                &self.memory_pool,
                |dev_id, col_id, ts| {
                    if let Some(&tid) = dev_tables.get(&dev_id) {
                        if let Some(&wm) = watermarks.get(&tid) {
                            if ts <= wm {
                                return false;
                            }
                        }
                    }
                    !tombstones_snapshot
                        .iter()
                        .any(|t| t.matches_point(dev_id, col_id, ts))
                },
            )?;

            let mut edits = Vec::new();
            if let Some(meta) = new_meta_opt {
                edits.push(VersionEdit::AddFile(meta));
                stats.output_files += 1;
            }
            for old in &task.input_files {
                edits.push(VersionEdit::RemoveFile(old.file_id));
            }
            self.commit_version_edits(edits)?;

            if task.is_cross_space {
                stats.cross_compactions += 1;
            } else {
                stats.inner_compactions += 1;
            }
            stats.input_files += task.input_files.len();
            stats.rows_dropped += dropped;
            stats.peak_memory_bytes = stats.peak_memory_bytes.max(task_peak_bytes);
        }

        let min_active = self
            .core
            .manifest
            .lock()
            .unwrap()
            .state
            .files
            .values()
            .map(|f| f.min_time)
            .min();
        if let Some(min_ts) = min_active {
            let _ = self.tombstones.lock().unwrap().prune_older_than(min_ts);
        }

        Ok(stats)
    }

    /// 3-tier TTL reclamation with monotonic `expired_watermark` persistence in `MANIFEST`:
    /// - Tier 1: Zero-IO whole-file drop for `.rxf` files strictly older than the effective cutoff.
    /// - Tier 2: Partial-file compaction rewrite stripping expired points from straddling files
    ///   (with zero-decode chunk-statistics pre-check to skip files with zero expired points).
    /// - Tier 3: Monotonic `expired_watermark` advance in `MANIFEST` preventing data resurrection.
    pub fn reclaim_expired(&self, now_ms: Timestamp) -> Result<TtlReclaimStats> {
        let _guard = self.compaction_lock.lock().unwrap();
        let policy = self.ttl_policy.lock().unwrap().clone();
        let devices = self.catalog.read().unwrap().all_devices();

        let mut stats = TtlReclaimStats::default();
        let mut dev_cutoffs: std::collections::HashMap<DeviceId, Timestamp> =
            std::collections::HashMap::new();
        let mut table_cutoffs: std::collections::HashMap<TableId, Timestamp> =
            std::collections::HashMap::new();

        for d in &devices {
            if let Some(cutoff) = policy.expired_cutoff(d.table_id, d.device_id, now_ms) {
                dev_cutoffs.insert(d.device_id, cutoff);
                table_cutoffs
                    .entry(d.table_id)
                    .and_modify(|cur| *cur = (*cur).min(cutoff))
                    .or_insert(cutoff);
            }
        }

        for (&tid, &ttl_ms) in &policy.table_ttls {
            let cutoff = now_ms.saturating_sub(ttl_ms);
            table_cutoffs.entry(tid).or_insert(cutoff);
        }

        if dev_cutoffs.is_empty() && table_cutoffs.is_empty() {
            return Ok(stats);
        }

        let max_cutoff = dev_cutoffs
            .values()
            .chain(table_cutoffs.values())
            .copied()
            .max()
            .unwrap_or(i64::MIN);
        let conservative_cutoff = dev_cutoffs
            .values()
            .chain(table_cutoffs.values())
            .copied()
            .min()
            .unwrap_or(i64::MIN);

        let files_snapshot: Vec<Arc<FileGuard>> =
            self.current_version().files.values().cloned().collect();
        let tombstones_snapshot = self.tombstones.lock().unwrap().all().to_vec();

        // Tier 1: Zero-IO whole-file drop (deferred unlink via per-file FileGuard refcount)
        let mut tier1_edits = Vec::new();
        let mut tier2_candidates = Vec::new();

        for f in files_snapshot {
            if f.meta.max_time <= conservative_cutoff {
                tier1_edits.push(VersionEdit::RemoveFile(f.meta.file_id));
                stats.files_dropped += 1;
            } else if f.meta.min_time <= max_cutoff {
                tier2_candidates.push(f);
            }
        }

        if !tier1_edits.is_empty() {
            self.commit_version_edits(tier1_edits)?;
        }

        // Tier 2: Rewrite partial-overlap files to physically strip expired rows
        for f in tier2_candidates {
            // Fast zero-decode pre-check: skip files that have no expired chunks or overlapping tombstones
            let has_work = {
                match self.core.reader_cache.get_or_open(&f) {
                    Ok(reader) => reader.device_columns().into_iter().any(|(dev_id, col_id, _)| {
                        if let Some(st) = reader.chunk_statistics(dev_id, col_id) {
                            let expired = dev_cutoffs.get(&dev_id).is_some_and(|&c| st.min_t <= c);
                            let tomb = tombstones_snapshot
                                .iter()
                                .any(|t| t.overlaps_series(dev_id, col_id, st.min_t, st.max_t));
                            expired || tomb
                        } else {
                            false
                        }
                    }),
                    Err(_) => true,
                }
            };
            if !has_work {
                continue;
            }

            let task = CompactionTask {
                partition_id: f.meta.partition_id,
                is_cross_space: false,
                input_files: vec![f.meta.clone()],
            };
            let new_file_id = self.core.manifest.lock().unwrap().allocate_file_id();
            let (new_meta_opt, dropped, _) = execute_compaction_task(
                &self.core.rxf_root,
                &task,
                new_file_id,
                self.core.config.rxf_options.clone(),
                &self.memory_pool,
                |dev_id, col_id, ts| {
                    if let Some(&cutoff) = dev_cutoffs.get(&dev_id) {
                        if ts <= cutoff {
                            return false;
                        }
                    }
                    !tombstones_snapshot
                        .iter()
                        .any(|t| t.matches_point(dev_id, col_id, ts))
                },
            )?;
            if dropped > 0 {
                let mut edits = Vec::new();
                if let Some(meta) = new_meta_opt {
                    edits.push(VersionEdit::AddFile(meta));
                }
                edits.push(VersionEdit::RemoveFile(f.meta.file_id));
                self.commit_version_edits(edits)?;
                stats.files_compacted += 1;
                stats.rows_purged += dropped;
            } else if let Some(unused_meta) = new_meta_opt {
                let _ = fs::remove_file(self.core.rxf_root.join(&unused_meta.rel_path));
            }
        }

        // Tier 3: Persist monotonic expired_watermark updates to MANIFEST
        let mut wm_edits = Vec::new();
        {
            let manifest = self.core.manifest.lock().unwrap();
            for (tid, cutoff) in table_cutoffs {
                let prev = manifest.state.expired_watermarks.get(&tid).copied();
                if prev.map_or(true, |p| cutoff > p) {
                    wm_edits.push(VersionEdit::UpdateExpiredWatermark {
                        table_id: tid,
                        watermark: cutoff,
                    });
                }
            }
        }
        if !wm_edits.is_empty() {
            stats.watermarks_updated = wm_edits.len();
            self.core.manifest.lock().unwrap().commit_edits(wm_edits)?;
        }

        Ok(stats)
    }

    /// Sub-microsecond `LAST(col)` query: hits in-memory `LastValueCache` first,
    /// falls back to zero-decode `.rxf` ChunkStatistics on cold restart.
    /// Fast-path stays O(1) even when `expired_watermark` is set (only compares `last_ts > wm`);
    /// falls back to filtered scan only when `.del` tombstones actually overlap.
    pub fn query_last(&self, device_path: &str, col_id: ColumnId) -> Result<Option<(Timestamp, f64)>> {
        let (device_id, table_id) = {
            let cat = self.catalog.read().unwrap();
            let dev = cat
                .get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?;
            (dev.device_id, dev.table_id)
        };

        let has_tombstone = self
            .tombstones
            .lock()
            .unwrap()
            .has_overlap(device_id, col_id, i64::MIN, i64::MAX);

        if has_tombstone {
            let (ts, col) = self.query_range(device_path, col_id, i64::MIN, i64::MAX)?;
            if ts.is_empty() {
                return Ok(None);
            }
            let last_idx = ts.len() - 1;
            let last_val = match col {
                ColumnData::Float64(v) => Some(v[last_idx]),
                ColumnData::Float32(v) => Some(v[last_idx] as f64),
                ColumnData::Int64(v) => Some(v[last_idx] as f64),
                ColumnData::Int32(v) => Some(v[last_idx] as f64),
                _ => None,
            };
            return Ok(last_val.map(|v| (ts[last_idx], v)));
        }

        let watermark = self.expired_watermark(table_id);

        if let Some((t, v)) = self.core.memtable.get_last_value(device_id, col_id) {
            if watermark.map_or(true, |wm| t > wm) {
                return Ok(Some((t, v)));
            }
            return Ok(None);
        }

        let ver = self.current_version();
        let mut files: Vec<&Arc<FileGuard>> = ver.files.values().collect();
        files.sort_by(|a, b| b.meta.max_time.cmp(&a.meta.max_time));

        let mut best: Option<(Timestamp, f64)> = None;
        for f in files {
            if let Some(wm) = watermark {
                if f.meta.max_time <= wm {
                    break;
                }
            }
            if let Some((bt, _)) = best {
                if f.meta.max_time < bt {
                    break;
                }
            }
            let reader = self.core.reader_cache.get_or_open(f)?;
            if let Some((t, v)) = reader.read_last_value(device_id, col_id) {
                if watermark.map_or(true, |wm| t > wm) {
                    match best {
                        Some((bt, _)) if t <= bt => {}
                        _ => best = Some((t, v)),
                    }
                }
            }
        }

        if let Some((t, v)) = best {
            self.core.memtable.update_last_value_cache(device_id, col_id, t, v);
        }
        Ok(best)
    }

    /// Queries the latest numeric data point `(max_timestamp, value)` within `[start_ts, end_ts]`.
    /// Deduplicates identical timestamps with latest-write-wins semantics (matching `query_range`),
    /// respects tombstones and `expired_watermark`, and returns `Ok(None)` when no points match.
    pub fn query_last_in_range(
        &self,
        device_path: &str,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<Option<(Timestamp, f64)>> {
        if start_ts > end_ts {
            // Still validate device/column existence and read circuit breaker
            self.check_read_circuit_breaker()?;
            let cat = self.catalog.read().unwrap();
            let dev = cat
                .get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?;
            let tpl = cat
                .get_template(dev.template_id)
                .ok_or_else(|| RexError::SchemaMismatch("Template missing".into()))?;
            if tpl.column_by_id(col_id).is_none() {
                return Err(RexError::SchemaMismatch(format!(
                    "Column {col_id} not in template"
                )));
            }
            return Ok(None);
        }
        if start_ts == i64::MIN && end_ts == i64::MAX {
            return self.query_last(device_path, col_id);
        }
        let (ts, col) = self.query_range(device_path, col_id, start_ts, end_ts)?;
        if ts.is_empty() {
            return Ok(None);
        }
        let last_idx = ts.len() - 1;
        let last_val = match col {
            ColumnData::Float64(v) => Some(v[last_idx]),
            ColumnData::Float32(v) => Some(v[last_idx] as f64),
            ColumnData::Int64(v) => Some(v[last_idx] as f64),
            ColumnData::Int32(v) => Some(v[last_idx] as f64),
            _ => None,
        };
        Ok(last_val.map(|v| (ts[last_idx], v)))
    }

    /// Queries raw `(timestamps, ColumnData)` across both persisted `.rxf` files (pinned via `Arc<Version>`)
    /// and in-memory MemTable (Immutable + Active), accounting memory against `QueryExecutionPool`
    /// and filtering out `.del` tombstones and points at/before monotonic `expired_watermark`.
    pub fn query_range(
        &self,
        device_path: &str,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<(Vec<Timestamp>, ColumnData)> {
        self.check_read_circuit_breaker()?;

        let (device_id, table_id, col_dt) = {
            let cat = self.catalog.read().unwrap();
            let dev = cat
                .get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?;
            let tpl = cat
                .get_template(dev.template_id)
                .ok_or_else(|| RexError::SchemaMismatch("Template missing".into()))?;
            let col = tpl
                .column_by_id(col_id)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Column {col_id} not in template")))?;
            (dev.device_id, dev.table_id, col.data_type)
        };

        let watermark = self.expired_watermark(table_id);
        let eff_start = match watermark {
            Some(wm) => start_ts.max(wm.saturating_add(1)),
            None => start_ts,
        };
        if eff_start > end_ts {
            return Ok((Vec::new(), ColumnData::empty_of(col_dt)));
        }

        // Atomically capture Version + in-memory MemTable snapshot under `current_version.read()`
        // so concurrent background flushes can never create a read visibility gap (F1 fix).
        let (ver, mem_pts) =
            self.core
                .read_snapshot_for_column(device_id, col_id, eff_start, end_ts);
        let mut query_reservations: Vec<MemoryReservation> = Vec::new();
        let mut merged: BTreeMap<Timestamp, ColumnDataPoint> = BTreeMap::new();

        for f in ver.files.values() {
            if f.meta.max_time < eff_start || f.meta.min_time > end_ts {
                continue;
            }
            let reader = self.core.reader_cache.get_or_open(f)?;
            let (ts_vec, col_data) =
                match reader.read_device_range(device_id, col_id, eff_start, end_ts) {
                    Ok(v) => v,
                    // File does not contain this (device, column) series — skip cleanly.
                    Err(RexError::SchemaMismatch(_)) => continue,
                    // Never swallow real I/O, checksum, or format errors.
                    Err(e) => return Err(e),
                };
            if col_data.data_type() != col_dt {
                continue;
            }
            let est_bytes = ts_vec.len().saturating_mul(8) + col_data.raw_byte_size();
            if est_bytes > 0 {
                let res = self
                    .memory_pool
                    .try_reserve(MemoryPoolKind::QueryExecution, est_bytes)?;
                query_reservations.push(res);
            }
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

        if !mem_pts.is_empty() {
            let est_bytes = mem_pts.len().saturating_mul(16);
            let res = self
                .memory_pool
                .try_reserve(MemoryPoolKind::QueryExecution, est_bytes)?;
            query_reservations.push(res);
        }
        for (ts, pt) in mem_pts {
            merged.insert(ts, pt);
        }

        let tombstones = self.tombstones.lock().unwrap();
        let mut out_ts = Vec::with_capacity(merged.len());
        let mut out_col = ColumnData::empty_of(col_dt);
        for (ts, pt) in merged {
            if tombstones.is_deleted(device_id, col_id, ts) {
                continue;
            }
            match (&mut out_col, pt) {
                (ColumnData::Bool(v), ColumnDataPoint::Bool(x)) => {
                    out_ts.push(ts);
                    v.push(x);
                }
                (ColumnData::Int32(v), ColumnDataPoint::Int32(x)) => {
                    out_ts.push(ts);
                    v.push(x);
                }
                (ColumnData::Int64(v), ColumnDataPoint::Int64(x)) => {
                    out_ts.push(ts);
                    v.push(x);
                }
                (ColumnData::Float32(v), ColumnDataPoint::Float32(x)) => {
                    out_ts.push(ts);
                    v.push(x);
                }
                (ColumnData::Float64(v), ColumnDataPoint::Float64(x)) => {
                    out_ts.push(ts);
                    v.push(x);
                }
                (ColumnData::String(v), ColumnDataPoint::String(x)) => {
                    out_ts.push(ts);
                    v.push(x);
                }
                _ => {}
            }
        }

        drop(query_reservations);
        Ok((out_ts, out_col))
    }

    /// Energy-optimized `1m / 5m / 15m / 1h` rollup query:
    /// - Fast-path reads pre-aggregated `RollupRegion` blocks via cached `Arc<RxfReader>`.
    /// - Automatically detects **boundary-straddling buckets** (`b.first_ts < start_ts || b.last_ts > end_ts`)
    ///   and **overlapping dirty buckets** (same bucket present across overlapping sources where duplicate
    ///   timestamps could double-count), falling back to exact raw-page deduplication ONLY for those dirty buckets.
    pub fn query_rollup(
        &self,
        device_path: &str,
        col_id: ColumnId,
        granularity: RollupGranularity,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<Vec<RollupBucket>> {
        self.check_read_circuit_breaker()?;

        let (device_id, table_id) = {
            let cat = self.catalog.read().unwrap();
            let dev = cat
                .get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?;
            (dev.device_id, dev.table_id)
        };

        let needs_filter = self
            .tombstones
            .lock()
            .unwrap()
            .has_overlap(device_id, col_id, start_ts, end_ts)
            || self
                .expired_watermark(table_id)
                .is_some_and(|w| w >= start_ts);

        if needs_filter {
            return self.compute_exact_rollup(device_path, col_id, granularity, start_ts, end_ts);
        }

        let base_gran = granularity.base_granularity();
        let base_step = base_gran.as_ms();
        // Atomically capture Version + MemTable snapshot so async flush cannot drop rows mid-query (F1 fix).
        let (ver, mem_pts) =
            self.core
                .read_snapshot_for_column(device_id, col_id, start_ts, end_ts);

        let mut merged_base: BTreeMap<Timestamp, RollupBucket> = BTreeMap::new();
        let mut dirty_base_buckets: BTreeSet<Timestamp> = BTreeSet::new();

        for f in ver.files.values() {
            if f.meta.max_time < start_ts || f.meta.min_time > end_ts {
                continue;
            }
            let reader = self.core.reader_cache.get_or_open(f)?;
            let buckets = reader.read_rollup(
                device_id,
                col_id,
                base_gran,
                start_ts,
                end_ts,
                self.core.config.tz_offset_ms,
            )?;
            for b in buckets {
                // Boundary-straddling bucket: contains raw points outside [start_ts, end_ts]
                if b.first_ts < start_ts || b.last_ts > end_ts {
                    dirty_base_buckets.insert(b.bucket_ts);
                }
                if let Some(cur) = merged_base.get_mut(&b.bucket_ts) {
                    // Check whether time spans overlap across two sources (possible duplicate ts overwrite)
                    if b.first_ts <= cur.last_ts && b.last_ts >= cur.first_ts {
                        dirty_base_buckets.insert(b.bucket_ts);
                    }
                    cur.merge(&b);
                } else {
                    merged_base.insert(b.bucket_ts, b);
                }
            }
        }
        drop(ver);

        for (ts, pt) in mem_pts {
            if let Some(val) = pt.as_f64() {
                let bts = align_bucket(ts, base_step, self.core.config.tz_offset_ms);
                if let Some(cur) = merged_base.get_mut(&bts) {
                    if ts >= cur.first_ts && ts <= cur.last_ts {
                        dirty_base_buckets.insert(bts);
                    }
                    cur.update(ts, val);
                } else {
                    merged_base.insert(bts, RollupBucket::new(bts, ts, val));
                }
            }
        }

        // F1: Coalesce adjacent dirty / boundary buckets into bounded contiguous intervals,
        // issuing one `query_range` per span instead of re-scanning all overlapping files per bucket.
        if !dirty_base_buckets.is_empty() {
            let max_points = self.dirty_span_max_points();
            let (spans, out_of_range) = coalesce_dirty_buckets(
                &dirty_base_buckets,
                &merged_base,
                base_step,
                start_ts,
                end_ts,
                MAX_DIRTY_SPAN_BUCKETS,
                max_points,
            );
            for oob_bts in out_of_range {
                merged_base.remove(&oob_bts);
            }
            for span in spans {
                self.recompute_dirty_span(
                    device_path,
                    col_id,
                    base_gran,
                    base_step,
                    start_ts,
                    end_ts,
                    span.span_start,
                    span.span_end,
                    &span.buckets,
                    &mut merged_base,
                )?;
            }
        }

        let base_vec: Vec<RollupBucket> = merged_base.into_values().collect();
        if granularity == base_gran {
            Ok(base_vec)
        } else {
            Ok(merge_rollup_buckets(
                &base_vec,
                granularity.as_ms(),
                self.core.config.tz_offset_ms,
            ))
        }
    }

    /// Computes the per-span point ceiling from `QueryExecutionPool` so coalesced dirty-bucket
    /// scans never over-reserve memory on 16–256 MB edge devices (or tight test budgets).
    fn dirty_span_max_points(&self) -> u64 {
        let query_pool_limit = self
            .memory_pool
            .pool_limit_bytes(MemoryPoolKind::QueryExecution);
        let budget_points = (query_pool_limit / 4 / DIRTY_SPAN_BYTES_PER_POINT) as u64;
        budget_points.clamp(1, MAX_DIRTY_SPAN_POINTS)
    }

    #[allow(clippy::too_many_arguments)]
    fn recompute_dirty_span(
        &self,
        device_path: &str,
        col_id: ColumnId,
        base_gran: RollupGranularity,
        base_step: i64,
        start_ts: Timestamp,
        end_ts: Timestamp,
        span_start: Timestamp,
        span_end: Timestamp,
        buckets: &[Timestamp],
        merged_base: &mut BTreeMap<Timestamp, RollupBucket>,
    ) -> Result<()> {
        debug_assert!(!buckets.is_empty());
        if span_start > span_end {
            for &bts in buckets {
                merged_base.remove(&bts);
            }
            return Ok(());
        }

        match self.compute_exact_rollup_map(device_path, col_id, base_gran, span_start, span_end) {
            Ok(exact_buckets) => {
                for &dirty_bts in buckets {
                    if let Some(clean_bucket) = exact_buckets.get(&dirty_bts) {
                        merged_base.insert(dirty_bts, *clean_bucket);
                    } else {
                        merged_base.remove(&dirty_bts);
                    }
                }
                Ok(())
            }
            Err(RexError::MemoryLimitExceeded { .. })
                if buckets.len() > 1
                    && self.memory_pool.watermark_level() < WatermarkLevel::CircuitBreak95 =>
            {
                // Under transient QueryExecutionPool contention, split the span in half so
                // coalescing never turns a feasible per-bucket scan into a spurious OOM error.
                let mid = buckets.len() / 2;
                let left = &buckets[..mid];
                let right = &buckets[mid..];
                let left_start = left[0].max(start_ts);
                let left_end = left[left.len() - 1]
                    .saturating_add(base_step - 1)
                    .min(end_ts);
                let right_start = right[0].max(start_ts);
                let right_end = right[right.len() - 1]
                    .saturating_add(base_step - 1)
                    .min(end_ts);
                self.recompute_dirty_span(
                    device_path,
                    col_id,
                    base_gran,
                    base_step,
                    start_ts,
                    end_ts,
                    left_start,
                    left_end,
                    left,
                    merged_base,
                )?;
                self.recompute_dirty_span(
                    device_path,
                    col_id,
                    base_gran,
                    base_step,
                    start_ts,
                    end_ts,
                    right_start,
                    right_end,
                    right,
                    merged_base,
                )
            }
            Err(e) => Err(e),
        }
    }

    /// Exact custom-window rollup query for any positive `step_ms` (e.g. `10s`, `30s`, `2m`, `6h`, `1d`).
    /// Backed by `query_range` so results are deduplicated, tombstone/watermark-filtered,
    /// and protected by `QueryExecutionPool` (returns `MemoryLimitExceeded` -> HTTP 503 if over budget).
    /// Empty buckets are never emitted or zero-filled.
    pub fn query_rollup_custom(
        &self,
        device_path: &str,
        col_id: ColumnId,
        step_ms: i64,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<Vec<RollupBucket>> {
        if step_ms <= 0 {
            return Err(RexError::InvalidArgument(format!(
                "Custom rollup window must be > 0 ms, got {step_ms}"
            )));
        }
        if start_ts > end_ts {
            self.check_read_circuit_breaker()?;
            let cat = self.catalog.read().unwrap();
            let dev = cat
                .get_device(device_path)
                .ok_or_else(|| RexError::SchemaMismatch(format!("Device '{device_path}' not registered")))?;
            let tpl = cat
                .get_template(dev.template_id)
                .ok_or_else(|| RexError::SchemaMismatch("Template missing".into()))?;
            if tpl.column_by_id(col_id).is_none() {
                return Err(RexError::SchemaMismatch(format!(
                    "Column {col_id} not in template"
                )));
            }
            return Ok(Vec::new());
        }
        Ok(self
            .compute_exact_rollup_map_ms(device_path, col_id, step_ms, start_ts, end_ts)?
            .into_values()
            .collect())
    }

    fn compute_exact_rollup_map(
        &self,
        device_path: &str,
        col_id: ColumnId,
        granularity: RollupGranularity,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<BTreeMap<Timestamp, RollupBucket>> {
        self.compute_exact_rollup_map_ms(device_path, col_id, granularity.as_ms(), start_ts, end_ts)
    }

    fn compute_exact_rollup_map_ms(
        &self,
        device_path: &str,
        col_id: ColumnId,
        step_ms: i64,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<BTreeMap<Timestamp, RollupBucket>> {
        let (ts_vec, col_data) = self.query_range(device_path, col_id, start_ts, end_ts)?;
        let mut exact: BTreeMap<Timestamp, RollupBucket> = BTreeMap::new();
        let mut bucket_reservations: Vec<MemoryReservation> = Vec::new();
        let mut unreserved_buckets: usize = 0;

        for (i, ts) in ts_vec.into_iter().enumerate() {
            let val_opt = match &col_data {
                ColumnData::Float64(v) => Some(v[i]),
                ColumnData::Float32(v) => Some(v[i] as f64),
                ColumnData::Int64(v) => Some(v[i] as f64),
                ColumnData::Int32(v) => Some(v[i] as f64),
                _ => None,
            };
            if let Some(val) = val_opt {
                let bts = align_bucket(ts, step_ms, self.core.config.tz_offset_ms);
                if let Some(cur) = exact.get_mut(&bts) {
                    cur.update(ts, val);
                } else {
                    unreserved_buckets += 1;
                    if unreserved_buckets >= 64 {
                        let res = self.memory_pool.try_reserve(
                            MemoryPoolKind::QueryExecution,
                            unreserved_buckets * (RollupBucket::BYTE_SIZE + 32),
                        )?;
                        bucket_reservations.push(res);
                        unreserved_buckets = 0;
                    }
                    exact.insert(bts, RollupBucket::new(bts, ts, val));
                }
            }
        }
        if unreserved_buckets > 0 {
            let res = self.memory_pool.try_reserve(
                MemoryPoolKind::QueryExecution,
                unreserved_buckets * (RollupBucket::BYTE_SIZE + 32),
            )?;
            bucket_reservations.push(res);
        }
        drop(bucket_reservations);
        Ok(exact)
    }

    fn compute_exact_rollup(
        &self,
        device_path: &str,
        col_id: ColumnId,
        granularity: RollupGranularity,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<Vec<RollupBucket>> {
        Ok(self
            .compute_exact_rollup_map(device_path, col_id, granularity, start_ts, end_ts)?
            .into_values()
            .collect())
    }

    pub fn active_file_count(&self) -> usize {
        self.current_version().files.len()
    }

    /// Returns a deterministic snapshot of all active `.rxf` files registered in `MANIFEST`.
    pub fn list_active_files(&self) -> Vec<FileMeta> {
        let ver = self.current_version();
        let mut files: Vec<FileMeta> = ver.files.values().map(|g| g.meta.clone()).collect();
        files.sort_by_key(|f| f.file_id);
        files
    }

    /// Returns a read-only snapshot of `(templates, tables, devices)` for console/API introspection.
    pub fn schema_snapshot(
        &self,
    ) -> (
        Vec<rexdb_schema::DeviceTemplate>,
        Vec<rexdb_schema::TableDef>,
        Vec<DeviceEntry>,
    ) {
        let cat = self.catalog.read().unwrap();
        (cat.all_templates(), cat.all_tables(), cat.all_devices())
    }

    pub fn wal_sync_mode(&self) -> WalSyncMode {
        self.core.config.wal_sync_mode
    }

    /// Probes current OS filesystem space for `data_dir` when supported.
    pub fn disk_space_info(&self) -> Option<crate::guard::DiskSpaceInfo> {
        crate::guard::query_os_disk_space(&self.data_dir)
    }

    /// Verifies every active `.rxf` file registered in `MANIFEST` by opening it
    /// and validating its Header, Footer CRC32, and IndexRegion CRC32.
    /// Pins the live `Version` snapshot so concurrent compaction cannot unlink files mid-verify.
    pub fn verify_all_files(&self) -> Result<VerifyReport> {
        let ver = self.current_version();
        let mut report = VerifyReport {
            total_files: ver.files.len(),
            ok_files: 0,
            corrupted_files: Vec::new(),
        };
        for f in ver.files.values() {
            match RxfReader::open(f.full_path()) {
                Ok(_) => report.ok_files += 1,
                Err(e) => report
                    .corrupted_files
                    .push((f.meta.rel_path.clone(), e.to_string())),
            }
        }
        Ok(report)
    }

    /// Performs a consistent, non-blocking online hot backup into `target_dir`:
    /// 1. Validates `target_dir` (must not be empty, inside `data_dir`, or already non-empty).
    /// 2. Flushes active MemTable data to `.rxf` + `MANIFEST`.
    /// 3. Captures an atomic `(MANIFEST snapshot bytes, Arc<Version>)` under `#F0-1` lock order
    ///    (`manifest -> current_version`), pinning all active `.rxf` `FileGuard`s, plus consistent
    ///    in-memory/WAL snapshots of `schema.wal`, `tombstones.del`, and optional `auth.wal`.
    /// 4. Releases all locks and stream-copies every pinned `.rxf` file + metadata with SHA-256
    ///    checksumming, writes `backup_manifest.json` atomically, and drops the `Version` pin.
    pub fn hot_backup(
        &self,
        target_dir: impl AsRef<Path>,
        auth_wal_bytes: Option<&[u8]>,
    ) -> Result<BackupReport> {
        let started = Instant::now();
        let target_dir = target_dir.as_ref();

        if target_dir.as_os_str().is_empty() {
            return Err(RexError::InvalidArgument("target_dir cannot be empty".into()));
        }

        // Reject target_dir equal to or nested inside data_dir
        let norm_data = fs::canonicalize(&self.data_dir).unwrap_or_else(|_| self.data_dir.clone());
        let norm_target = if target_dir.exists() {
            fs::canonicalize(target_dir).unwrap_or_else(|_| target_dir.to_path_buf())
        } else if let Some(parent) = target_dir.parent().filter(|p| !p.as_os_str().is_empty()) {
            let p_canon = fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf());
            match target_dir.file_name() {
                Some(name) => p_canon.join(name),
                None => target_dir.to_path_buf(),
            }
        } else {
            target_dir.to_path_buf()
        };
        if norm_target == norm_data || norm_target.starts_with(&norm_data) {
            return Err(RexError::InvalidArgument(
                "target_dir cannot be equal to or inside data_dir".into(),
            ));
        }

        let target_existed = target_dir.exists();
        if target_existed {
            if !target_dir.is_dir() {
                return Err(RexError::InvalidArgument(format!(
                    "target_dir exists and is not a directory: {}",
                    target_dir.display()
                )));
            }
            if fs::read_dir(target_dir)?.next().is_some() {
                return Err(RexError::InvalidArgument(format!(
                    "target_dir_not_empty: refusing to overwrite existing directory {}",
                    target_dir.display()
                )));
            }
        }

        // Step 1: Flush pending MemTable rows so the snapshot includes writes up to this point.
        self.flush()?;

        // Step 2: Capture consistent (MANIFEST bytes, Arc<Version>) strictly obeying
        // `#F0-1` lock order (`manifest -> current_version`) for ~microseconds.
        let (manifest_bytes, ver) = {
            let m = self.core.manifest.lock().unwrap();
            let v = Arc::clone(&*self.core.current_version.read().unwrap());
            (m.encode_snapshot_bytes(), v)
        };

        // Capture schema.wal & tombstones.del snapshots cleanly without blocking data reads.
        let schema_bytes = {
            let _cat_guard = self.catalog.read().unwrap();
            let schema_path = self.data_dir.join("schema.wal");
            if schema_path.exists() {
                fs::read(&schema_path)?
            } else {
                Vec::new()
            }
        };
        let tombstones_bytes = {
            let tombs = self.tombstones.lock().unwrap();
            tombs.encode_snapshot_bytes()
        };
        let auth_bytes = auth_wal_bytes.unwrap_or(&[]);

        // Step 3: Copy all pinned files outside ALL storage locks so concurrent reads/writes/
        // compactions proceed unblocked while `ver` pins every `FileGuard`.
        let copy_res: Result<(usize, u64)> = (|| {
            fs::create_dir_all(target_dir.join("data"))?;
            fs::create_dir_all(target_dir.join("wal"))?;

            let mut entries: Vec<BackupFileEntry> = Vec::with_capacity(4 + ver.files.len());
            let mut total_bytes = 0u64;

            for (name, bytes) in [
                ("MANIFEST", manifest_bytes.as_slice()),
                ("schema.wal", schema_bytes.as_slice()),
                ("tombstones.del", tombstones_bytes.as_slice()),
                ("auth.wal", auth_bytes),
            ] {
                let dst = target_dir.join(name);
                let (size, sha256) = write_bytes_with_sha256(&dst, bytes)?;
                total_bytes = total_bytes.saturating_add(size);
                entries.push(BackupFileEntry {
                    path: name.to_string(),
                    size,
                    sha256,
                });
            }

            for guard in ver.files.values() {
                let rel_normalized = format!("data/{}", guard.meta.rel_path.replace('\\', "/"));
                let mut dst = target_dir.to_path_buf();
                for seg in rel_normalized.split('/') {
                    dst.push(seg);
                }
                let (size, sha256) = copy_file_with_sha256(guard.full_path(), &dst)?;
                total_bytes = total_bytes.saturating_add(size);
                entries.push(BackupFileEntry {
                    path: rel_normalized,
                    size,
                    sha256,
                });
            }

            let files_copied = entries.len();
            let manifest = BackupManifest {
                version: BACKUP_MANIFEST_VERSION,
                created_at_ms: current_unix_ms(),
                file_count: files_copied,
                total_bytes,
                files: entries,
            };
            let manifest_json = manifest.to_json();
            let tmp_path = target_dir.join(format!("{BACKUP_MANIFEST_FILENAME}.tmp"));
            let final_path = target_dir.join(BACKUP_MANIFEST_FILENAME);
            {
                let mut f = fs::File::create(&tmp_path)?;
                use std::io::Write as _;
                f.write_all(manifest_json.as_bytes())?;
                f.sync_all()?;
            }
            fs::rename(&tmp_path, &final_path)?;

            Ok((files_copied, total_bytes))
        })();

        // Step 4: Release Version pin immediately after copy completes (or fails).
        drop(ver);

        match copy_res {
            Ok((files_copied, total_bytes)) => Ok(BackupReport {
                target_dir: target_dir.display().to_string(),
                files_copied,
                total_bytes,
                duration_ms: started.elapsed().as_millis() as u64,
            }),
            Err(e) => {
                // Avoid leaving half-written backup artifacts on failure.
                if !target_existed {
                    let _ = fs::remove_dir_all(target_dir);
                } else if let Ok(rd) = fs::read_dir(target_dir) {
                    for item in rd.flatten() {
                        let p = item.path();
                        if p.is_dir() {
                            let _ = fs::remove_dir_all(p);
                        } else {
                            let _ = fs::remove_file(p);
                        }
                    }
                }
                Err(e)
            }
        }
    }
}

/// Result of `RexEngine::verify_all_files()` used by offline `rexdb-server repair`.
#[derive(Debug, Clone)]
pub struct VerifyReport {
    pub total_files: usize,
    pub ok_files: usize,
    pub corrupted_files: Vec<(String, String)>,
}

fn current_unix_ms() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Splits a sorted `DeviceBatch` cleanly along `partition_interval_ms` boundaries so that
/// cross-midnight batches are routed to their exact `p_<partition_id>` directories.
fn split_batch_by_partition(
    batch: &DeviceBatch,
    partition_interval_ms: i64,
    tz_offset_ms: i64,
) -> Vec<(i64, DeviceBatch)> {
    let n = batch.timestamps.len();
    if n == 0 {
        return Vec::new();
    }
    let first_pid = align_bucket(batch.timestamps[0], partition_interval_ms, tz_offset_ms);
    let last_pid = align_bucket(batch.timestamps[n - 1], partition_interval_ms, tz_offset_ms);
    if first_pid == last_pid {
        return vec![(first_pid, batch.clone())];
    }

    let mut out = Vec::new();
    let mut start = 0usize;
    let mut cur_pid = first_pid;
    for i in 1..n {
        let pid = align_bucket(batch.timestamps[i], partition_interval_ms, tz_offset_ms);
        if pid != cur_pid {
            let sub_cols = batch
                .columns
                .iter()
                .map(|(cid, cd)| (*cid, cd.slice(start, i)))
                .collect();
            out.push((
                cur_pid,
                DeviceBatch {
                    device_id: batch.device_id,
                    timestamps: batch.timestamps[start..i].to_vec(),
                    columns: sub_cols,
                },
            ));
            start = i;
            cur_pid = pid;
        }
    }
    let sub_cols = batch
        .columns
        .iter()
        .map(|(cid, cd)| (*cid, cd.slice(start, n)))
        .collect();
    out.push((
        cur_pid,
        DeviceBatch {
            device_id: batch.device_id,
            timestamps: batch.timestamps[start..n].to_vec(),
            columns: sub_cols,
        },
    ));
    out
}

/// Memory-bounded flush helper used exclusively during single-threaded WAL crash recovery.
fn flush_during_recovery(
    rxf_root: &Path,
    config: &EngineConfig,
    memtable: &ShardedMemTable,
    manifest: &mut Manifest,
    wal_seq: u64,
) -> Result<()> {
    let drained = memtable.drain_for_flush();
    if drained.seq_batches.is_empty() && drained.unseq_batches.is_empty() {
        return Ok(());
    }
    let mut edits = Vec::new();
    for (is_seq, batches) in [(true, drained.seq_batches), (false, drained.unseq_batches)] {
        if batches.is_empty() {
            continue;
        }
        let mut by_partition: BTreeMap<i64, Vec<DeviceBatch>> = BTreeMap::new();
        for b in batches {
            for (pid, part_batch) in split_batch_by_partition(
                &b,
                config.partition_interval_ms,
                config.tz_offset_ms,
            ) {
                by_partition.entry(pid).or_default().push(part_batch);
            }
        }
        for (partition_id, part_batches) in by_partition {
            let file_id = manifest.allocate_file_id();
            let track = if is_seq { "seq" } else { "unseq" };
            let rel_path = format!("p_{partition_id}/{track}_{file_id:06}.rxf");
            let full_path = rxf_root.join(&rel_path);

            let mut min_t = i64::MAX;
            let mut max_t = i64::MIN;
            let mut writer = RxfWriter::create_atomic(&full_path, config.rxf_options.clone())?;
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
        }
    }
    edits.push(VersionEdit::AdvanceWalSeq(wal_seq));
    manifest.commit_edits(edits)?;
    Ok(())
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
        // Under a 256KB global budget (78KB QueryExecutionPool), verify all 10,000 rows via
        // rollup aggregation AND bounded-window raw range scans without exceeding QueryExecutionPool.
        let r1h = engine
            .query_rollup(
                "root.st1.inv01",
                0,
                RollupGranularity::OneHour,
                base_ts,
                base_ts + 100_000_000,
            )
            .unwrap();
        let total_rollup_rows: u64 = r1h.iter().map(|b| b.count).sum();
        assert_eq!(total_rollup_rows, 10_000);

        let mut raw_count = 0usize;
        for chunk in 0..5 {
            let s = base_ts + chunk * 2_000 * 5_000;
            let e = s + 2_000 * 5_000 - 1;
            let (rt, _) = engine.query_range("root.st1.inv01", 0, s, e).unwrap();
            raw_count += rt.len();
        }
        assert_eq!(raw_count, 10_000);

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
        let r_query = pool.try_reserve(MemoryPoolKind::QueryExecution, 300).unwrap();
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

        // Release pinned WriteBuffer reservation -> drops to 60% (Normal), writes recover!
        drop(r_write);
        assert_eq!(pool.watermark_level(), WatermarkLevel::Normal);
        engine
            .write_batch(
                "root.st1.inv01",
                vec![base_ts + 5_000],
                vec![(0, ColumnData::Float64(vec![9.9])), (1, ColumnData::Float64(vec![1.0]))],
            )
            .unwrap();
        // QueryExecutionPool is still 100% pinned -> query_range enforces QueryExecutionPool cap
        assert!(engine
            .query_range("root.st1.inv01", 0, base_ts, base_ts + 10_000)
            .is_err());
        // Release QueryExecutionPool reservation -> reads recover cleanly!
        drop(r_query);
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

    #[test]
    fn test_m3_tombstone_delete_and_compaction_physical_purge() {
        let dir = std::env::temp_dir().join("rexdb_m3_tombstone_purge");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;

        {
            let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
            let tpl = engine.register_template("pv", test_template_cols()).unwrap();
            engine.register_device(1, tpl, "root.st1.inv01").unwrap();

            // Write two Seq files in the same partition
            for batch_idx in 0..2 {
                let start = batch_idx * 50;
                let ts: Vec<i64> = (start..start + 50).map(|i| base_ts + i * 5_000).collect();
                let pw: Vec<f64> = (start..start + 50).map(|i| i as f64).collect();
                let en: Vec<f64> = vec![100.0; 50];
                engine
                    .write_batch(
                        "root.st1.inv01",
                        ts,
                        vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(en))],
                    )
                    .unwrap();
                engine.flush().unwrap();
            }
            assert_eq!(engine.active_file_count(), 2);

            // Delete the last 20 points (indices 80..100)
            engine
                .delete_range(
                    "root.st1.inv01",
                    None,
                    base_ts + 80 * 5_000,
                    base_ts + 99 * 5_000,
                )
                .unwrap();

            let (rt, _) = engine
                .query_range("root.st1.inv01", 0, base_ts, base_ts + 1_000_000)
                .unwrap();
            assert_eq!(rt.len(), 80);
            let last = engine.query_last("root.st1.inv01", 0).unwrap().unwrap();
            assert_eq!(last.1, 79.0);
        }

        // Reopen: tombstones.del must persist across restart, and compact() must physically purge rows
        let recovered = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let (rt_reopen, _) = recovered
            .query_range("root.st1.inv01", 0, base_ts, base_ts + 1_000_000)
            .unwrap();
        assert_eq!(rt_reopen.len(), 80);

        let cstats = recovered.compact().unwrap();
        assert_eq!(cstats.inner_compactions, 1);
        assert_eq!(cstats.input_files, 2);
        assert_eq!(cstats.output_files, 1);
        // 20 rows * 2 columns = 40 data points physically stripped
        assert_eq!(cstats.rows_dropped, 40);
        assert_eq!(recovered.active_file_count(), 1);

        let (rt_after, _) = recovered
            .query_range("root.st1.inv01", 0, base_ts, base_ts + 1_000_000)
            .unwrap();
        assert_eq!(rt_after.len(), 80);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m3_cross_space_and_inner_space_compaction() {
        let dir = std::env::temp_dir().join("rexdb_m3_compaction");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;

        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = engine.register_template("pv", test_template_cols()).unwrap();
        engine.register_device(1, tpl, "root.st1.inv01").unwrap();

        // Batch 1 (later timestamps -> Seq)
        let ts2: Vec<i64> = (180..360).map(|i| base_ts + i * 5_000).collect();
        engine
            .write_batch(
                "root.st1.inv01",
                ts2,
                vec![
                    (0, ColumnData::Float64(vec![20.0; 180])),
                    (1, ColumnData::Float64(vec![200.0; 180])),
                ],
            )
            .unwrap();
        // Batch 2 (earlier timestamps -> Unseq)
        let ts1: Vec<i64> = (0..180).map(|i| base_ts + i * 5_000).collect();
        engine
            .write_batch(
                "root.st1.inv01",
                ts1,
                vec![
                    (0, ColumnData::Float64(vec![10.0; 180])),
                    (1, ColumnData::Float64(vec![100.0; 180])),
                ],
            )
            .unwrap();
        engine.flush().unwrap();
        assert_eq!(engine.active_file_count(), 2);

        // DiskMode::Degraded must pause compaction
        engine.set_disk_mode(DiskMode::Degraded);
        let paused = engine.compact().unwrap();
        assert_eq!(paused.cross_compactions, 0);
        assert_eq!(engine.active_file_count(), 2);

        // Restore Normal -> Cross-Space Compaction merges Unseq + Seq into 1 clean sorted Seq file
        engine.set_disk_mode(DiskMode::Normal);
        let cstats = engine.compact().unwrap();
        assert_eq!(cstats.cross_compactions, 1);
        assert_eq!(cstats.input_files, 2);
        assert_eq!(cstats.output_files, 1);
        assert_eq!(engine.active_file_count(), 1);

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
    fn test_m3_multilevel_ttl_reclamation_and_monotonic_watermark() {
        let dir = std::env::temp_dir().join("rexdb_m3_ttl_watermark");
        let _ = fs::remove_dir_all(&dir);
        let day_ms: i64 = 86_400_000;
        let t_day1: i64 = 1_765_814_400_000;
        let t_day2: i64 = t_day1 + day_ms;
        let t_day3: i64 = t_day1 + 2 * day_ms;
        let expected_cutoff = t_day2 + 6 * 3_600_000;

        {
            let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
            let tpl = engine.register_template("pv", test_template_cols()).unwrap();
            engine.register_device(1, tpl, "root.st1.inv01").unwrap();

            // Partition 1 (day 1): completely <= cutoff -> Tier-1 zero-IO whole-file drop
            engine
                .write_batch(
                    "root.st1.inv01",
                    vec![t_day1 + 1_000, t_day1 + 2_000],
                    vec![
                        (0, ColumnData::Float64(vec![1.0, 2.0])),
                        (1, ColumnData::Float64(vec![10.0, 20.0])),
                    ],
                )
                .unwrap();
            engine.flush().unwrap();

            // Partition 2 (day 2): straddles cutoff (t_day2+1s <= cutoff < t_day2+12h) -> Tier-2 partial drop
            engine
                .write_batch(
                    "root.st1.inv01",
                    vec![t_day2 + 1_000, t_day2 + 12 * 3_600_000],
                    vec![
                        (0, ColumnData::Float64(vec![3.0, 4.0])),
                        (1, ColumnData::Float64(vec![30.0, 40.0])),
                    ],
                )
                .unwrap();
            engine.flush().unwrap();
            assert_eq!(engine.active_file_count(), 2);

            // Global TTL = 10 days, Table 1 TTL = 1 day (Table overrides Global)
            engine.set_global_ttl(Some(10 * day_ms));
            engine.set_table_ttl(1, day_ms);

            // now = t_day3 + 6h -> cutoff = t_day2 + 6h
            let now_ms = t_day3 + 6 * 3_600_000;
            let rstats = engine.reclaim_expired(now_ms).unwrap();
            assert_eq!(rstats.files_dropped, 1);
            assert_eq!(rstats.files_compacted, 1);
            assert_eq!(rstats.watermarks_updated, 1);
            assert_eq!(engine.active_file_count(), 1);

            // Only the t_day2 + 12h point survives
            let (rt, _) = engine
                .query_range("root.st1.inv01", 0, 0, t_day3 + day_ms)
                .unwrap();
            assert_eq!(rt, vec![t_day2 + 12 * 3_600_000]);

            // Anti-resurrection: writing a point <= expired_watermark must be rejected
            assert!(engine
                .write_batch(
                    "root.st1.inv01",
                    vec![t_day1 + 5_000],
                    vec![
                        (0, ColumnData::Float64(vec![99.0])),
                        (1, ColumnData::Float64(vec![99.0])),
                    ],
                )
                .is_err());
        }

        // Reopen: monotonic expired_watermark must persist in MANIFEST
        let recovered = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        assert_eq!(recovered.expired_watermark(1), Some(expected_cutoff));
        assert!(recovered
            .write_batch(
                "root.st1.inv01",
                vec![t_day1 + 5_000],
                vec![
                    (0, ColumnData::Float64(vec![99.0])),
                    (1, ColumnData::Float64(vec![99.0])),
                ],
            )
            .is_err());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m4_repair_verify_all_files_and_corruption_detection() {
        let dir = std::env::temp_dir().join("rexdb_m4_repair_verify");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;

        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = engine.register_template("pv", test_template_cols()).unwrap();
        engine.register_device(1, tpl, "root.st1.inv01").unwrap();
        engine
            .write_batch(
                "root.st1.inv01",
                vec![base_ts, base_ts + 5_000],
                vec![
                    (0, ColumnData::Float64(vec![10.0, 20.0])),
                    (1, ColumnData::Float64(vec![100.0, 105.0])),
                ],
            )
            .unwrap();
        engine.flush().unwrap();

        let ok_report = engine.verify_all_files().unwrap();
        assert_eq!(ok_report.total_files, 1);
        assert_eq!(ok_report.ok_files, 1);
        assert!(ok_report.corrupted_files.is_empty());

        // Corrupt a byte near the end of the active .rxf file (Footer/CRC32)
        let rel_path = engine
            .core
            .manifest
            .lock()
            .unwrap()
            .state
            .files
            .values()
            .next()
            .unwrap()
            .rel_path
            .clone();
        let full_path = engine.core.rxf_root.join(&rel_path);
        let mut bytes = fs::read(&full_path).unwrap();
        let flip_idx = bytes.len() - 6;
        bytes[flip_idx] ^= 0xFF;
        fs::write(&full_path, bytes).unwrap();

        let bad_report = engine.verify_all_files().unwrap();
        assert_eq!(bad_report.total_files, 1);
        assert_eq!(bad_report.ok_files, 0);
        assert_eq!(bad_report.corrupted_files.len(), 1);
        assert_eq!(bad_report.corrupted_files[0].0, rel_path);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m4_compaction_memory_pool_accounting() {
        let dir = std::env::temp_dir().join("rexdb_m4_compaction_mempool");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;

        // Case 1: Normal budget tracks real peak_memory_bytes and releases CompactionPool back to 0
        {
            let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
            let tpl = engine.register_template("pv", test_template_cols()).unwrap();
            engine.register_device(1, tpl, "root.st1.inv01").unwrap();

            for b in 0..2 {
                let ts: Vec<i64> = (0..200).map(|i| base_ts + (b * 200 + i) * 5_000).collect();
                engine
                    .write_batch(
                        "root.st1.inv01",
                        ts,
                        vec![
                            (0, ColumnData::Float64(vec![42.0; 200])),
                            (1, ColumnData::Float64(vec![100.0; 200])),
                        ],
                    )
                    .unwrap();
                engine.flush().unwrap();
            }
            let stats = engine.compact().unwrap();
            assert_eq!(stats.inner_compactions, 1);
            assert!(stats.peak_memory_bytes > 0);
            assert_eq!(
                engine.memory_pool().pool_used_bytes(MemoryPoolKind::Compaction),
                0
            );
        }

        // Case 2: Ultra-tight CompactionPool rejects over-budget compaction instead of bypassing budget
        let tiny_dir = std::env::temp_dir().join("rexdb_m4_compaction_tiny_budget");
        let _ = fs::remove_dir_all(&tiny_dir);
        {
            let engine = RexEngine::open(&tiny_dir, EngineConfig::default()).unwrap();
            let tpl = engine.register_template("pv", test_template_cols()).unwrap();
            engine.register_device(1, tpl, "root.st1.inv01").unwrap();
            for b in 0..2 {
                let ts: Vec<i64> = (0..500).map(|i| base_ts + (b * 500 + i) * 5_000).collect();
                engine
                    .write_batch(
                        "root.st1.inv01",
                        ts,
                        vec![
                            (0, ColumnData::Float64(vec![42.0; 500])),
                            (1, ColumnData::Float64(vec![100.0; 500])),
                        ],
                    )
                    .unwrap();
                engine.flush().unwrap();
            }
        }
        // Reopen with 4 KB total budget (CompactionPool limit = 409 B) -> compact() must reject
        let tight_cfg = EngineConfig {
            max_memory_bytes: 4 * 1024,
            ..Default::default()
        };
        let tight_engine = RexEngine::open(&tiny_dir, tight_cfg).unwrap();
        let err = tight_engine.compact().unwrap_err();
        assert!(matches!(err, RexError::MemoryLimitExceeded { .. }));
        assert_eq!(
            tight_engine
                .memory_pool()
                .pool_used_bytes(MemoryPoolKind::Compaction),
            0
        );

        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&tiny_dir);
    }

    #[test]
    fn test_storage_sparse_no_zero_padding_strict_types_and_replace_column_type() {
        let dir = std::env::temp_dir().join("rexdb_storage_write_rules");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;
        let dev = "root.test01.`rt@1`";

        {
            let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
            let tpl = engine.register_template("edge", test_template_cols()).unwrap();
            engine.register_device(1, tpl, dev).unwrap();

            // Strict type check rejects mismatched ColumnData before WAL/MemTable
            let err = engine
                .write_batch(
                    dev,
                    vec![base_ts],
                    vec![(0, ColumnData::String(vec!["bad".into()]))],
                )
                .unwrap_err();
            assert!(matches!(err, RexError::SchemaMismatch(_)));

            // Sparse writes: col 0 at t0, t1; col 1 at t1, t2 (ZERO 0-padding!)
            engine
                .write_batch(dev, vec![base_ts], vec![(0, ColumnData::Float64(vec![1.5]))])
                .unwrap();
            engine
                .write_batch(
                    dev,
                    vec![base_ts + 1_000],
                    vec![
                        (0, ColumnData::Float64(vec![2.5])),
                        (1, ColumnData::Float64(vec![10.0])),
                    ],
                )
                .unwrap();
            engine.flush().unwrap();
            engine
                .write_batch(
                    dev,
                    vec![base_ts + 2_000],
                    vec![(1, ColumnData::Float64(vec![20.0]))],
                )
                .unwrap();
            engine.flush().unwrap();
            engine.compact().unwrap();

            let (ts0, col0) = engine.query_range(dev, 0, base_ts, base_ts + 5_000).unwrap();
            assert_eq!(ts0, vec![base_ts, base_ts + 1_000]);
            assert_eq!(col0, ColumnData::Float64(vec![1.5, 2.5]));

            let (ts1, col1) = engine.query_range(dev, 1, base_ts, base_ts + 5_000).unwrap();
            assert_eq!(ts1, vec![base_ts + 1_000, base_ts + 2_000]);
            assert_eq!(col1, ColumnData::Float64(vec![10.0, 20.0]));

            // Dynamic column append
            let added = engine
                .add_columns(dev, &[("msg".into(), DataType::String)])
                .unwrap();
            assert_eq!(added.len(), 1);
            assert_eq!(added[0].id, 2);
            engine
                .write_batch(
                    dev,
                    vec![base_ts + 3_000],
                    vec![(2, ColumnData::String(vec!["hello".into()]))],
                )
                .unwrap();

            // Replace col 0 type Float64 -> String: strips old Float64 from .rxf & MemTable
            engine
                .replace_column_type(dev, "power_kw", DataType::String)
                .unwrap();
            engine
                .write_batch(
                    dev,
                    vec![base_ts + 4_000],
                    vec![(0, ColumnData::String(vec!["str_val".into()]))],
                )
                .unwrap();
        }

        // Reopen and verify all changes persisted cleanly across restart
        let reopened = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        assert_eq!(
            reopened.resolve_column_schema(dev, "power_kw").unwrap().data_type,
            DataType::String
        );
        let (ts0, col0) = reopened.query_range(dev, 0, base_ts, base_ts + 10_000).unwrap();
        assert_eq!(ts0, vec![base_ts + 4_000]);
        assert_eq!(col0, ColumnData::String(vec!["str_val".into()]));

        let (ts1, col1) = reopened.query_range(dev, 1, base_ts, base_ts + 10_000).unwrap();
        assert_eq!(ts1, vec![base_ts + 1_000, base_ts + 2_000]);
        assert_eq!(col1, ColumnData::Float64(vec![10.0, 20.0]));

        let (ts2, col2) = reopened.query_range(dev, 2, base_ts, base_ts + 10_000).unwrap();
        assert_eq!(ts2, vec![base_ts + 3_000]);
        assert_eq!(col2, ColumnData::String(vec!["hello".into()]));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_f0_1_multi_version_chain_pins_retired_files_against_flush_plus_compaction() {
        let dir = std::env::temp_dir().join("rexdb_f0_1_multi_version_pin");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;

        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = engine.register_template("pv", test_template_cols()).unwrap();
        engine.register_device(1, tpl, "root.st1.inv01").unwrap();

        // Create V1 = {F1, F2}
        for b in 0..2i64 {
            let ts: Vec<i64> = (0..10).map(|i| base_ts + (b * 10 + i) * 5_000).collect();
            let pw: Vec<f64> = (0..10).map(|i| (b * 10 + i) as f64).collect();
            engine
                .write_batch(
                    "root.st1.inv01",
                    ts,
                    vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(vec![1.0; 10]))],
                )
                .unwrap();
            engine.flush().unwrap();
        }
        assert_eq!(engine.active_file_count(), 2);

        // Pin V1 BEFORE a subsequent flush advances current_version to V2 (and clear cache so V1 must open from disk)
        let v1 = engine.current_version();
        let v1_paths: Vec<PathBuf> = v1.files.values().map(|g| g.full_path().to_path_buf()).collect();
        assert_eq!(v1_paths.len(), 2);
        engine.core.reader_cache.clear();

        // Write + flush F3 -> advances current_version V1 -> V2 = {F1, F2, F3} (V2 has refcount 1!)
        let ts3: Vec<i64> = (20..30).map(|i| base_ts + i * 5_000).collect();
        let pw3: Vec<f64> = (20..30).map(|i| i as f64).collect();
        engine
            .write_batch(
                "root.st1.inv01",
                ts3,
                vec![(0, ColumnData::Float64(pw3)), (1, ColumnData::Float64(vec![1.0; 10]))],
            )
            .unwrap();
        engine.flush().unwrap();
        assert_eq!(engine.active_file_count(), 3);
        let f3_path = engine
            .current_version()
            .files
            .values()
            .find(|g| !v1.files.contains_key(&g.file_id()))
            .unwrap()
            .full_path()
            .to_path_buf();

        // Compaction merges {F1, F2, F3} -> F4, publishing V3 and dropping V2 (refcount 1 -> 0).
        // Previously V2::drop() immediately unlinked F1 and F2 even though V1 was still pinned!
        let cstats = engine.compact().unwrap();
        assert_eq!(cstats.inner_compactions, 1);
        assert_eq!(cstats.input_files, 3);
        assert_eq!(cstats.output_files, 1);
        assert_eq!(engine.active_file_count(), 1);

        // F3 was only in V2 (dropped) -> must already be unlinked.
        assert!(!f3_path.exists(), "F3 (unpinned by V1) should already be unlinked");

        // F1 & F2 are still pinned by V1 -> MUST still exist on disk and open cleanly with 0 ENOENT!
        let dev_id = engine.catalog.read().unwrap().get_device("root.st1.inv01").unwrap().device_id;
        let mut total_v1_rows = 0usize;
        for f in v1.files.values() {
            assert!(f.is_retired(), "V1 file {} should be marked retired", f.file_id());
            assert!(
                f.full_path().exists(),
                "V1-pinned file {:?} was prematurely unlinked!",
                f.full_path()
            );
            let reader = engine
                .core
                .reader_cache
                .get_or_open(f)
                .expect("opening V1-pinned retired file must not ENOENT");
            let (ts, _) = reader
                .read_device_range(dev_id, 0, base_ts, base_ts + 1_000_000)
                .unwrap();
            total_v1_rows += ts.len();
        }
        assert_eq!(total_v1_rows, 20);
        // Retired files opened via V1 must NOT be re-inserted into ReaderCache.
        assert_eq!(
            engine.core.reader_cache.len(),
            0,
            "retired files must never be re-cached after invalidation"
        );

        // Dropping V1 releases the final FileGuard refs -> F1 and F2 are now immediately unlinked.
        drop(v1);
        for p in &v1_paths {
            assert!(!p.exists(), "retired file {p:?} should be unlinked once V1 drops");
        }

        // Active compacted F4 remains completely intact and returns all 30 points.
        let (ts_all, col_all) = engine
            .query_range("root.st1.inv01", 0, base_ts, base_ts + 1_000_000)
            .unwrap();
        assert_eq!(ts_all.len(), 30);
        if let ColumnData::Float64(vals) = col_all {
            for i in 0..30 {
                assert_eq!(vals[i], i as f64);
            }
        } else {
            panic!("expected Float64");
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_f0_1_concurrent_reads_flush_compaction_and_verify_zero_enoent() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let dir = std::env::temp_dir().join("rexdb_f0_1_concurrent_rw_compact");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;
        let dev = "root.st1.inv01";

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let tpl = engine.register_template("pv", test_template_cols()).unwrap();
        engine.register_device(1, tpl, dev).unwrap();

        // Seed 100 committed baseline points across 5 segments
        let baseline_count = 100usize;
        for b in 0..5usize {
            let start = b * 20;
            let ts: Vec<i64> = (start..start + 20)
                .map(|i| base_ts + (i as i64) * 5_000)
                .collect();
            let pw: Vec<f64> = (start..start + 20).map(|i| i as f64).collect();
            let en: Vec<f64> = (start..start + 20).map(|i| 1000.0 + i as f64).collect();
            engine
                .write_batch(
                    dev,
                    ts,
                    vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(en))],
                )
                .unwrap();
            engine.flush().unwrap();
        }

        let stop = Arc::new(AtomicBool::new(false));
        let compactions_done = Arc::new(AtomicUsize::new(0));
        let reads_done = Arc::new(AtomicUsize::new(0));
        let writes_per_writer = 40usize;
        let pts_per_write = 10usize;
        let num_writers = 2usize;

        let barrier = Arc::new(Barrier::new(num_writers + 6));
        let mut handles = Vec::new();

        // 2 writers continuously writing disjoint timestamp ranges + flushing frequently
        for w in 0..num_writers {
            let eng = Arc::clone(&engine);
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                for step in 0..writes_per_writer {
                    let base_idx = baseline_count + (step * num_writers + w) * pts_per_write;
                    let ts: Vec<i64> = (base_idx..base_idx + pts_per_write)
                        .map(|i| base_ts + (i as i64) * 5_000)
                        .collect();
                    let pw: Vec<f64> = (base_idx..base_idx + pts_per_write)
                        .map(|i| i as f64)
                        .collect();
                    let en: Vec<f64> = (base_idx..base_idx + pts_per_write)
                        .map(|i| 1000.0 + i as f64)
                        .collect();
                    eng.write_batch(
                        dev,
                        ts,
                        vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(en))],
                    )
                    .unwrap();
                    eng.flush().unwrap();
                }
            }));
        }

        // 1 compactor continuously compacting segments while flushes and reads race
        {
            let eng = Arc::clone(&engine);
            let stop_f = Arc::clone(&stop);
            let cdone = Arc::clone(&compactions_done);
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                while !stop_f.load(Ordering::Relaxed) {
                    let st = eng.compact().expect("compaction must not fail");
                    if st.inner_compactions + st.cross_compactions > 0 {
                        cdone.fetch_add(1, Ordering::Relaxed);
                    }
                    thread::yield_now();
                }
            }));
        }

        // 1 cache-churn thread periodically clearing ReaderCache to force fresh File::open on every read
        {
            let eng = Arc::clone(&engine);
            let stop_f = Arc::clone(&stop);
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                while !stop_f.load(Ordering::Relaxed) {
                    eng.core.reader_cache.clear();
                    thread::yield_now();
                }
            }));
        }

        // 4 concurrent readers exercising query_range, query_rollup, query_last, and verify_all_files
        for r in 0..4usize {
            let eng = Arc::clone(&engine);
            let stop_f = Arc::clone(&stop);
            let rdone = Arc::clone(&reads_done);
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                let mut iter = 0usize;
                while !stop_f.load(Ordering::Relaxed) {
                    match (r + iter) % 4 {
                        0 => {
                            let (ts, col) = eng
                                .query_range(dev, 0, base_ts, base_ts + 50_000_000)
                                .expect("query_range must never ENOENT during compaction");
                            assert!(
                                ts.len() >= baseline_count,
                                "missing baseline points: got {}",
                                ts.len()
                            );
                            if let ColumnData::Float64(vals) = col {
                                assert_eq!(ts.len(), vals.len());
                                // Strictly monotonic timestamps and exact value consistency
                                for i in 1..ts.len() {
                                    assert!(ts[i] > ts[i - 1], "non-monotonic or duplicate ts");
                                }
                                for i in 0..baseline_count {
                                    assert_eq!(ts[i], base_ts + (i as i64) * 5_000);
                                    assert_eq!(vals[i], i as f64);
                                }
                            } else {
                                panic!("expected Float64");
                            }
                        }
                        1 => {
                            let buckets = eng
                                .query_rollup(
                                    dev,
                                    0,
                                    RollupGranularity::OneMin,
                                    base_ts,
                                    base_ts + 50_000_000,
                                )
                                .expect("query_rollup must never ENOENT during compaction");
                            let cnt: u64 = buckets.iter().map(|b| b.count).sum();
                            assert!(
                                cnt >= baseline_count as u64,
                                "rollup missed points: cnt={cnt}"
                            );
                        }
                        2 => {
                            let last = eng
                                .query_last(dev, 0)
                                .expect("query_last must never ENOENT during compaction");
                            assert!(last.is_some());
                            let (lt, lv) = last.unwrap();
                            assert!(lt >= base_ts + ((baseline_count - 1) as i64) * 5_000);
                            assert!(lv >= (baseline_count - 1) as f64);
                        }
                        _ => {
                            let rep = eng
                                .verify_all_files()
                                .expect("verify_all_files must not fail");
                            assert!(
                                rep.corrupted_files.is_empty(),
                                "verify_all_files hit transient ENOENT/error: {:?}",
                                rep.corrupted_files
                            );
                        }
                    }
                    rdone.fetch_add(1, Ordering::Relaxed);
                    iter += 1;
                }
            }));
        }

        // Wait for writers to finish, then signal readers/compactor/churner to stop
        let writer_handles: Vec<_> = handles.drain(0..num_writers).collect();
        for h in writer_handles {
            h.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        for h in handles {
            h.join().unwrap();
        }

        assert!(
            compactions_done.load(Ordering::Relaxed) >= 1,
            "expected at least one compaction to run concurrently"
        );
        assert!(
            reads_done.load(Ordering::Relaxed) >= 20,
            "expected concurrent reads to execute"
        );

        // Final consistency check: all baseline + written points present with zero loss or corruption
        engine.flush().unwrap();
        engine.compact().unwrap();
        let expected_total = baseline_count + num_writers * writes_per_writer * pts_per_write;
        let (ts_final, col_final) = engine
            .query_range(dev, 0, base_ts, base_ts + 50_000_000)
            .unwrap();
        assert_eq!(ts_final.len(), expected_total);
        if let ColumnData::Float64(vals) = col_final {
            for i in 0..expected_total {
                assert_eq!(ts_final[i], base_ts + (i as i64) * 5_000);
                assert_eq!(vals[i], i as f64);
            }
        } else {
            panic!("expected Float64");
        }

        // Verify zero leaked retired `.rxf` files remain on disk
        let active_paths: BTreeSet<PathBuf> = engine
            .list_active_files()
            .into_iter()
            .map(|f| engine.core.rxf_root.join(&f.rel_path))
            .collect();
        let mut disk_rxf_paths = BTreeSet::new();
        fn collect_rxf(dir: &Path, out: &mut BTreeSet<PathBuf>) {
            for entry in fs::read_dir(dir).unwrap() {
                let p = entry.unwrap().path();
                if p.is_dir() {
                    collect_rxf(&p, out);
                } else if p.extension().and_then(|s| s.to_str()) == Some("rxf") {
                    out.insert(p);
                }
            }
        }
        collect_rxf(&engine.core.rxf_root, &mut disk_rxf_paths);
        assert_eq!(
            disk_rxf_paths, active_paths,
            "retired .rxf files leaked on disk"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_f0_1_real_io_and_corruption_errors_not_swallowed() {
        let dir = std::env::temp_dir().join("rexdb_f0_1_real_io_err");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;
        let dev = "root.st1.inv01";

        // Case 1: Active `.rxf` deleted externally (real OS ENOENT, NOT compaction) must surface as RexError::Io
        let active_path = {
            let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
            let tpl = engine.register_template("pv", test_template_cols()).unwrap();
            engine.register_device(1, tpl, dev).unwrap();
            let ts: Vec<i64> = (0..10).map(|i| base_ts + i * 5_000).collect();
            engine
                .write_batch(
                    dev,
                    ts,
                    vec![
                        (0, ColumnData::Float64(vec![12.5; 10])),
                        (1, ColumnData::Float64(vec![100.0; 10])),
                    ],
                )
                .unwrap();
            engine.flush().unwrap();
            let meta = engine.list_active_files().pop().unwrap();
            engine.core.rxf_root.join(&meta.rel_path)
        };

        // Reopen with cold caches, then externally delete the active `.rxf` file
        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        fs::remove_file(&active_path).unwrap();

        match engine.query_range(dev, 0, base_ts, base_ts + 100_000) {
            Err(RexError::Io(e)) => assert_eq!(e.kind(), std::io::ErrorKind::NotFound),
            other => panic!("expected RexError::Io(NotFound) from query_range, got {other:?}"),
        }
        match engine.query_rollup(dev, 0, RollupGranularity::OneMin, base_ts, base_ts + 100_000) {
            Err(RexError::Io(e)) => assert_eq!(e.kind(), std::io::ErrorKind::NotFound),
            other => panic!("expected RexError::Io(NotFound) from query_rollup, got {other:?}"),
        }
        match engine.query_last(dev, 0) {
            Err(RexError::Io(e)) => assert_eq!(e.kind(), std::io::ErrorKind::NotFound),
            other => panic!("expected RexError::Io(NotFound) from query_last, got {other:?}"),
        }
        drop(engine);

        // Case 2: Corrupted DataRegion page (valid header/footer/index, bad data page CRC)
        // must propagate ChecksumMismatch from query_range instead of silently returning empty rows
        let dir2 = std::env::temp_dir().join("rexdb_f0_1_real_corrupt_page");
        let _ = fs::remove_dir_all(&dir2);
        let corrupt_path = {
            let eng2 = RexEngine::open(&dir2, EngineConfig::default()).unwrap();
            let tpl = eng2.register_template("pv", test_template_cols()).unwrap();
            eng2.register_device(1, tpl, dev).unwrap();
            let ts: Vec<i64> = (0..10).map(|i| base_ts + i * 5_000).collect();
            eng2.write_batch(
                dev,
                ts,
                vec![
                    (0, ColumnData::Float64(vec![42.0; 10])),
                    (1, ColumnData::Float64(vec![100.0; 10])),
                ],
            )
            .unwrap();
            eng2.flush().unwrap();
            let meta = eng2.list_active_files().pop().unwrap();
            eng2.core.rxf_root.join(&meta.rel_path)
        };
        // Flip a byte inside DataRegion (offset 16 = first page header/payload area; byte 16+16+PAGE_STATS_SIZE+1)
        let mut raw = fs::read(&corrupt_path).unwrap();
        let data_payload_off = 16 + 16 + 64;
        assert!(raw.len() > data_payload_off + 1);
        raw[data_payload_off] ^= 0xFF;
        fs::write(&corrupt_path, raw).unwrap();

        let eng2 = RexEngine::open(&dir2, EngineConfig::default()).unwrap();
        match eng2.query_range(dev, 0, base_ts, base_ts + 100_000) {
            Err(RexError::ChecksumMismatch { .. } | RexError::InvalidFormat(_)) => {}
            other => panic!(
                "expected ChecksumMismatch/InvalidFormat from corrupted page, got {other:?}"
            ),
        }

        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&dir2);
    }

    fn assert_buckets_exact_eq(actual: &[RollupBucket], expected: &[RollupBucket], ctx: &str) {
        assert_eq!(
            actual.len(),
            expected.len(),
            "{ctx}: bucket count mismatch (actual={} expected={})",
            actual.len(),
            expected.len()
        );
        for (idx, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
            assert_eq!(a.bucket_ts, e.bucket_ts, "{ctx}[{idx}] bucket_ts");
            assert_eq!(a.count, e.count, "{ctx}[{idx}] count");
            assert_eq!(a.first_ts, e.first_ts, "{ctx}[{idx}] first_ts");
            assert_eq!(a.last_ts, e.last_ts, "{ctx}[{idx}] last_ts");
            assert_eq!(
                a.sum.to_bits(),
                e.sum.to_bits(),
                "{ctx}[{idx}] sum mismatch: actual={} expected={}",
                a.sum,
                e.sum
            );
            assert_eq!(
                a.min_v.to_bits(),
                e.min_v.to_bits(),
                "{ctx}[{idx}] min_v mismatch: actual={} expected={}",
                a.min_v,
                e.min_v
            );
            assert_eq!(
                a.max_v.to_bits(),
                e.max_v.to_bits(),
                "{ctx}[{idx}] max_v mismatch: actual={} expected={}",
                a.max_v,
                e.max_v
            );
            assert_eq!(
                a.avg().to_bits(),
                e.avg().to_bits(),
                "{ctx}[{idx}] avg mismatch: actual={} expected={}",
                a.avg(),
                e.avg()
            );
            assert_eq!(
                a.first_v.to_bits(),
                e.first_v.to_bits(),
                "{ctx}[{idx}] first_v mismatch: actual={} expected={}",
                a.first_v,
                e.first_v
            );
            assert_eq!(
                a.last_v.to_bits(),
                e.last_v.to_bits(),
                "{ctx}[{idx}] last_v mismatch: actual={} expected={}",
                a.last_v,
                e.last_v
            );
        }
    }

    #[test]
    fn test_f1_coalesce_dirty_buckets_splitting_and_boundaries() {
        let step = RollupGranularity::OneMin.as_ms(); // 60_000
        let base: i64 = 1_765_843_200_000; // aligned to 1m/15m/1h

        let mut merged_base: BTreeMap<Timestamp, RollupBucket> = BTreeMap::new();
        let mut dirty: BTreeSet<Timestamp> = BTreeSet::new();
        // Run 1: buckets 0, 1, 2, 3, 4 (5 adjacent buckets, 30 pts each)
        for i in 0..5i64 {
            let bts = base + i * step;
            let mut b = RollupBucket::new(bts, bts, 1.0);
            b.count = 30;
            merged_base.insert(bts, b);
            dirty.insert(bts);
        }
        // Gap at bucket 5 (clean bucket)
        // Run 2: buckets 6, 7 (bucket 6 has 120 pts > max_points=100, bucket 7 has 20 pts)
        let b6 = base + 6 * step;
        let mut rb6 = RollupBucket::new(b6, b6, 1.0);
        rb6.count = 120;
        merged_base.insert(b6, rb6);
        dirty.insert(b6);

        let b7 = base + 7 * step;
        let mut rb7 = RollupBucket::new(b7, b7, 1.0);
        rb7.count = 20;
        merged_base.insert(b7, rb7);
        dirty.insert(b7);

        // Out-of-range bucket 9 (starts after query end_ts)
        let b9 = base + 9 * step;
        merged_base.insert(b9, RollupBucket::new(b9, b9, 1.0));
        dirty.insert(b9);

        let start_ts = base + 15_000; // straddles bucket 0
        let end_ts = b7 + 40_000; // straddles bucket 7

        // max_buckets = 3, max_points = 100:
        // - Run 1 (5 buckets * 30 pts): [0, 1, 2] (90 pts, capped by max_buckets=3), then [3, 4] (60 pts)
        // - Gap at 5 separates Run 2
        // - Run 2: [6] (120 pts > 100 -> standalone single-bucket span), then [7] (20 pts)
        // - Bucket 9 is out-of-range
        let (spans, oob) =
            coalesce_dirty_buckets(&dirty, &merged_base, step, start_ts, end_ts, 3, 100);
        assert_eq!(oob, vec![b9]);
        assert_eq!(spans.len(), 4);

        assert_eq!(spans[0].buckets, vec![base, base + step, base + 2 * step]);
        assert_eq!(spans[0].span_start, start_ts);
        assert_eq!(spans[0].span_end, base + 3 * step - 1);
        assert_eq!(spans[0].est_points, 90);

        assert_eq!(spans[1].buckets, vec![base + 3 * step, base + 4 * step]);
        assert_eq!(spans[1].span_start, base + 3 * step);
        assert_eq!(spans[1].span_end, base + 5 * step - 1);
        assert_eq!(spans[1].est_points, 60);

        assert_eq!(spans[2].buckets, vec![b6]);
        assert_eq!(spans[2].span_start, b6);
        assert_eq!(spans[2].span_end, b6 + step - 1);
        assert_eq!(spans[2].est_points, 120);

        assert_eq!(spans[3].buckets, vec![b7]);
        assert_eq!(spans[3].span_start, b7);
        assert_eq!(spans[3].span_end, end_ts);
        assert_eq!(spans[3].est_points, 20);

        // Also test max_points splitting (max_buckets=64, max_points=65 -> splits 30+30=60, then 30+30=60, then 30)
        let (pt_spans, _) =
            coalesce_dirty_buckets(&dirty, &merged_base, step, start_ts, end_ts, 64, 65);
        assert_eq!(pt_spans.len(), 5);
        assert_eq!(pt_spans[0].buckets, vec![base, base + step]);
        assert_eq!(pt_spans[1].buckets, vec![base + 2 * step, base + 3 * step]);
        assert_eq!(pt_spans[2].buckets, vec![base + 4 * step]);
        assert_eq!(pt_spans[3].buckets, vec![b6]);
        assert_eq!(pt_spans[4].buckets, vec![b7]);
    }

    #[test]
    fn test_f1_dirty_bucket_coalesced_scan_exact_equivalence() {
        let dir = std::env::temp_dir().join("rexdb_f1_coalesced_exact_eq");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000; // aligned to 1h (also 1m, 5m, 15m)
        let dev = "root.f1.inv01";

        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = engine.register_template("pv", test_template_cols()).unwrap();
        engine.register_device(1, tpl, dev).unwrap();

        // File 1 (Seq): 90 minutes (minutes 0..90), 4 points per minute including exact bucket
        // boundaries (offset 0, 15s, 45s, 59_999ms).
        let mut ts_f1 = Vec::new();
        let mut pw_f1 = Vec::new();
        let mut en_f1 = Vec::new();
        for m in 0..90i64 {
            let b = base_ts + m * 60_000;
            for (k, off) in [0i64, 15_000, 45_000, 59_999].into_iter().enumerate() {
                ts_f1.push(b + off);
                pw_f1.push(10.0 + (m as f64) * 0.5 + (k as f64) * 1.25);
                en_f1.push(1000.0 + (m as f64) * 2.0 + (k as f64) * 0.1);
            }
        }
        engine
            .write_batch(
                dev,
                ts_f1,
                vec![(0, ColumnData::Float64(pw_f1)), (1, ColumnData::Float64(en_f1))],
            )
            .unwrap();
        engine.flush().unwrap();

        // File 2 (Unseq): overlaps minutes 0..75 (75 adjacent dirty 1m buckets > MAX_DIRTY_SPAN_BUCKETS=64!)
        // with BOTH duplicate-timestamp overwrites at bucket edges AND new interleaved timestamps.
        // Leaves minutes 75..80 completely clean, then creates a second dirty run at minutes 80..88.
        let mut ts_f2 = Vec::new();
        let mut pw_f2 = Vec::new();
        let mut en_f2 = Vec::new();
        for m in (0..75i64).chain(80..88i64) {
            let b = base_ts + m * 60_000;
            // Overwrite exact start (0ms), add new point (30s), overwrite exact end (59_999ms)
            for (off, val) in [
                (0i64, -5.0 - (m as f64) * 0.1),
                (30_000i64, 500.0 + (m as f64) * 0.3),
                (59_999i64, 99.5 + (m as f64) * 0.2),
            ] {
                ts_f2.push(b + off);
                pw_f2.push(val);
                en_f2.push(2000.0 + (m as f64));
            }
        }
        engine
            .write_batch(
                dev,
                ts_f2,
                vec![(0, ColumnData::Float64(pw_f2)), (1, ColumnData::Float64(en_f2))],
            )
            .unwrap();
        engine.flush().unwrap();

        // Active MemTable (unflushed): overwrites timestamps inside minutes 5..10 and 82..84,
        // plus adds a brand-new point inside clean minute 77.
        let mut ts_mem = Vec::new();
        let mut pw_mem = Vec::new();
        let mut en_mem = Vec::new();
        for m in (5..10i64).chain(82..84i64) {
            let b = base_ts + m * 60_000;
            ts_mem.push(b + 15_000);
            pw_mem.push(-100.25 + (m as f64));
            en_mem.push(3000.0 + (m as f64));
            ts_mem.push(b + 59_999);
            pw_mem.push(777.75 + (m as f64));
            en_mem.push(3100.0 + (m as f64));
        }
        ts_mem.push(base_ts + 77 * 60_000 + 20_000);
        pw_mem.push(42.42);
        en_mem.push(3200.0);
        engine
            .write_batch(
                dev,
                ts_mem,
                vec![
                    (0, ColumnData::Float64(pw_mem)),
                    (1, ColumnData::Float64(en_mem)),
                ],
            )
            .unwrap();

        // Query with boundary-straddling start_ts and end_ts across all 4 granularities.
        // Also test a window where the trailing straddling bucket has NO points inside [q_start, q_end].
        let windows = [
            (base_ts, base_ts + 90 * 60_000),
            (base_ts + 10_000, base_ts + 87 * 60_000 + 25_000),
            // Minute 0 has points at 0, 15s, 30s, 45s, 59_999ms; minute 89 has points at 0..59_999ms;
            // window starting at minute 0 + 59_999ms and ending at minute 88 + 10_000ms tests tight edges.
            (base_ts + 59_999, base_ts + 88 * 60_000 + 10_000),
        ];

        for &(q_start, q_end) in &windows {
            for gran in [
                RollupGranularity::OneMin,
                RollupGranularity::FiveMin,
                RollupGranularity::FifteenMin,
                RollupGranularity::OneHour,
            ] {
                let actual = engine
                    .query_rollup(dev, 0, gran, q_start, q_end)
                    .expect("coalesced query_rollup must succeed");

                // 1. Exact bit-for-bit equivalence against per-bucket base recomputation
                //    (the exact pre-F1 per-bucket semantics).
                let base_gran = gran.base_granularity();
                let base_step = base_gran.as_ms();
                let first_b = align_bucket(q_start, base_step, engine.tz_offset_ms());
                let last_b = align_bucket(q_end, base_step, engine.tz_offset_ms());
                let mut per_bucket_base = Vec::new();
                let mut bts = first_b;
                while bts <= last_b {
                    let bs = bts.max(q_start);
                    let be = bts.saturating_add(base_step - 1).min(q_end);
                    if bs <= be {
                        per_bucket_base.extend(
                            engine
                                .compute_exact_rollup(dev, 0, base_gran, bs, be)
                                .unwrap(),
                        );
                    }
                    bts += base_step;
                }
                let expected_per_bucket = if gran == base_gran {
                    per_bucket_base
                } else {
                    merge_rollup_buckets(&per_bucket_base, gran.as_ms(), engine.tz_offset_ms())
                };
                assert_buckets_exact_eq(
                    &actual,
                    &expected_per_bucket,
                    &format!("per_bucket gran={gran:?} window=[{q_start},{q_end}]"),
                );

                // 2. Also cross-check against single-pass full-window compute_exact_rollup
                //    (bit-exact for base granularities; <= 1e-11 ULP drift on derived 5m/1h sums).
                let expected_direct = engine
                    .compute_exact_rollup(dev, 0, gran, q_start, q_end)
                    .expect("reference compute_exact_rollup must succeed");
                assert_eq!(actual.len(), expected_direct.len());
                for (a, e) in actual.iter().zip(expected_direct.iter()) {
                    assert_eq!(a.bucket_ts, e.bucket_ts);
                    assert_eq!(a.count, e.count);
                    assert_eq!(a.first_ts, e.first_ts);
                    assert_eq!(a.last_ts, e.last_ts);
                    assert_eq!(a.min_v.to_bits(), e.min_v.to_bits());
                    assert_eq!(a.max_v.to_bits(), e.max_v.to_bits());
                    assert_eq!(a.first_v.to_bits(), e.first_v.to_bits());
                    assert_eq!(a.last_v.to_bits(), e.last_v.to_bits());
                    assert!((a.sum - e.sum).abs() <= 1e-10, "sum drift: {} vs {}", a.sum, e.sum);
                    assert!(
                        (a.avg() - e.avg()).abs() <= 1e-10,
                        "avg drift: {} vs {}",
                        a.avg(),
                        e.avg()
                    );
                }
            }
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_f1_dirty_span_memory_bounded_splitting_under_tight_pool() {
        let dir = std::env::temp_dir().join("rexdb_f1_tight_mem_split");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;
        let dev = "root.f1.edge01";

        // 256 KB total budget -> QueryExecutionPool = 78 KB; dirty_span_max_points() ~ 1228 points.
        let cfg = EngineConfig {
            max_memory_bytes: 256 * 1024,
            ..Default::default()
        };
        let engine = RexEngine::open(&dir, cfg).unwrap();
        let tpl = engine.register_template("pv", test_template_cols()).unwrap();
        engine.register_device(1, tpl, dev).unwrap();

        // Create 2 overlapping files spanning 20 adjacent 1m buckets, 100 pts/bucket each
        // (total 4000 raw pts -> 64 KB if scanned all at once, well above 1/4 pool cap).
        for pass in 0..2i64 {
            let mut ts = Vec::with_capacity(2000);
            let mut pw = Vec::with_capacity(2000);
            let mut en = Vec::with_capacity(2000);
            for m in 0..20i64 {
                let b = base_ts + m * 60_000;
                for j in 0..100i64 {
                    ts.push(b + j * 500 + pass * 250);
                    pw.push((pass as f64) * 100.0 + (m as f64) + (j as f64) * 0.01);
                    en.push(1.0);
                }
            }
            engine
                .write_batch(
                    dev,
                    ts,
                    vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(en))],
                )
                .unwrap();
            engine.flush().unwrap();
        }

        // Hold 80% of QueryExecutionPool (~62 KB) so only ~16 KB remains available, forcing
        // both dynamic point-cap splitting AND recursive binary-split fallback under contention.
        let q_limit = engine
            .memory_pool()
            .pool_limit_bytes(MemoryPoolKind::QueryExecution);
        let pinned = engine
            .memory_pool()
            .try_reserve(MemoryPoolKind::QueryExecution, q_limit * 80 / 100)
            .unwrap();

        let actual = engine
            .query_rollup(
                dev,
                0,
                RollupGranularity::OneMin,
                base_ts,
                base_ts + 20 * 60_000,
            )
            .expect("coalesced dirty-span rollup must split cleanly under tight QueryExecutionPool");
        drop(pinned);

        assert_eq!(actual.len(), 20);
        // Verify against full-memory exact reference per bucket
        for (idx, b) in actual.iter().enumerate() {
            let b_start = base_ts + (idx as i64) * 60_000;
            let b_end = b_start + 59_999;
            let ref_buckets = engine
                .compute_exact_rollup(dev, 0, RollupGranularity::OneMin, b_start, b_end)
                .unwrap();
            assert_eq!(ref_buckets.len(), 1);
            assert_buckets_exact_eq(&[*b], &ref_buckets, &format!("tight_bucket_{idx}"));
        }
        assert_eq!(
            engine
                .memory_pool()
                .pool_used_bytes(MemoryPoolKind::QueryExecution),
            0
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_f6_tiered_compaction_protects_large_file_preserves_overwrite_order_and_full_compact() {
        let dir = std::env::temp_dir().join("rexdb_f6_tiered_e2e");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;
        let dev = "root.f6.inv01";

        let large_file_id: u64;
        {
            let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
            let tpl = engine.register_template("pv", test_template_cols()).unwrap();
            engine.register_device(1, tpl, dev).unwrap();

            // 1. Seed one large Seq file (6000 non-trivial rows -> much larger than small files)
            let ts_big: Vec<i64> = (0..6000i64).map(|i| base_ts + i * 1_000).collect();
            let pw_big: Vec<f64> = (0..6000i64)
                .map(|i| ((i * 37) % 1000) as f64 + (i as f64) * 0.001)
                .collect();
            let en_big: Vec<f64> = (0..6000i64).map(|i| 1000.0 + (i as f64) * 0.13).collect();
            engine
                .write_batch(
                    dev,
                    ts_big,
                    vec![
                        (0, ColumnData::Float64(pw_big)),
                        (1, ColumnData::Float64(en_big)),
                    ],
                )
                .unwrap();
            engine.flush().unwrap();
            let files_after_big = engine.list_active_files();
            assert_eq!(files_after_big.len(), 1);
            large_file_id = files_after_big[0].file_id;
            let large_size = files_after_big[0].file_size;

            // 2. Write 3 small files (2 Seq + 1 Unseq overwriting ts=base_ts+10_000 in the large file)
            for s in 0..2i64 {
                let start = 6000 + s * 20;
                let ts: Vec<i64> = (start..start + 20).map(|i| base_ts + i * 1_000).collect();
                let pw: Vec<f64> = (start..start + 20).map(|i| 5000.0 + i as f64).collect();
                let en: Vec<f64> = vec![99.0; 20];
                engine
                    .write_batch(
                        dev,
                        ts,
                        vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(en))],
                    )
                    .unwrap();
                engine.flush().unwrap();
            }
            // Small Unseq overwrite of timestamp inside large_file + one new earlier point
            engine
                .write_batch(
                    dev,
                    vec![base_ts + 10_000, base_ts + 20_000],
                    vec![
                        (0, ColumnData::Float64(vec![-999.5, -888.5])),
                        (1, ColumnData::Float64(vec![1.0, 2.0])),
                    ],
                )
                .unwrap();
            engine.flush().unwrap();
            assert_eq!(engine.active_file_count(), 4);

            // Confirm total small bytes are well below 50% of large_size
            let small_sum: u64 = engine
                .list_active_files()
                .iter()
                .filter(|f| f.file_id != large_file_id)
                .map(|f| f.file_size)
                .sum();
            assert!(
                small_sum * 2 < large_size,
                "expected small_sum={small_sum} < 50% of large_size={large_size}"
            );

            // 3. Tiered compact() must merge ONLY the 3 small files, leaving large_file_id untouched!
            let c1 = engine.compact().unwrap();
            assert_eq!(c1.cross_compactions, 1);
            assert_eq!(c1.inner_compactions, 0);
            assert_eq!(c1.input_files, 3);
            assert_eq!(c1.output_files, 1);
            assert_eq!(engine.active_file_count(), 2);
            let active_after_c1 = engine.list_active_files();
            assert!(
                active_after_c1.iter().any(|f| f.file_id == large_file_id),
                "large file {large_file_id} must NOT have been rewritten by tiered compaction"
            );

            // 4. Verify overwritten timestamps STILL reflect the newer Unseq values (recency preserved)
            let (ts_ov, col_ov) = engine
                .query_range(dev, 0, base_ts + 10_000, base_ts + 20_000)
                .unwrap();
            if let ColumnData::Float64(vals) = col_ov {
                assert_eq!(ts_ov[0], base_ts + 10_000);
                assert_eq!(vals[0], -999.5);
                assert_eq!(*ts_ov.last().unwrap(), base_ts + 20_000);
                assert_eq!(*vals.last().unwrap(), -888.5);
            } else {
                panic!("expected Float64");
            }

            // 5. Second tiered compact() on [large, merged_small] must be a no-op!
            let c2 = engine.compact().unwrap();
            assert_eq!(c2.input_files, 0);
            assert_eq!(c2.output_files, 0);
            assert_eq!(engine.active_file_count(), 2);
        }

        // 6. Crash/restart recovery check: reopen from MANIFEST and verify all 6040 points intact
        let reopened = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        assert_eq!(reopened.active_file_count(), 2);
        assert!(reopened
            .list_active_files()
            .iter()
            .any(|f| f.file_id == large_file_id));
        let (ts_rec, col_rec) = reopened
            .query_range(dev, 0, base_ts, base_ts + 7_000_000)
            .unwrap();
        assert_eq!(ts_rec.len(), 6040);
        if let ColumnData::Float64(vals) = col_rec {
            assert_eq!(vals[10], -999.5);
            assert_eq!(vals[20], -888.5);
        } else {
            panic!("expected Float64");
        }

        // 7. Explicit compact_full() collapses [large, merged_small] -> 1 single clean Seq file!
        let cfull = reopened.compact_full().unwrap();
        assert_eq!(cfull.inner_compactions, 1);
        assert_eq!(cfull.input_files, 2);
        assert_eq!(cfull.output_files, 1);
        assert_eq!(reopened.active_file_count(), 1);
        let (ts_final, col_final) = reopened
            .query_range(dev, 0, base_ts, base_ts + 7_000_000)
            .unwrap();
        assert_eq!(ts_final.len(), 6040);
        if let ColumnData::Float64(vals) = col_final {
            assert_eq!(vals[10], -999.5);
            assert_eq!(vals[20], -888.5);
        } else {
            panic!("expected Float64");
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_f6_tiered_compaction_concurrent_reads_and_f0_1_fileguard_zero_enoent() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let dir = std::env::temp_dir().join("rexdb_f6_concurrent_tiered_f0_1");
        let _ = fs::remove_dir_all(&dir);
        let base_ts: i64 = 1_765_843_200_000;
        let dev = "root.f6.conc01";

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let tpl = engine.register_template("pv", test_template_cols()).unwrap();
        engine.register_device(1, tpl, dev).unwrap();

        // Seed 1 large high-entropy baseline file (15,000 rows, >> total size of 25 small flushes)
        // so tiered compaction repeatedly merges small incoming files alongside a live pinned large file.
        let baseline_count = 15_000usize;
        let ts_base: Vec<i64> = (0..baseline_count)
            .map(|i| base_ts + (i as i64) * 1_000)
            .collect();
        let pw_base: Vec<f64> = (0..baseline_count)
            .map(|i| ((i as f64) * 1.618_033_988_7).sin() * 1000.0 + (i as f64) * 0.000_123)
            .collect();
        let en_base: Vec<f64> = (0..baseline_count)
            .map(|i| ((i as f64) * 2.718_281_828_4).cos() * 500.0 + (i as f64) * 0.01)
            .collect();
        engine
            .write_batch(
                dev,
                ts_base,
                vec![
                    (0, ColumnData::Float64(pw_base)),
                    (1, ColumnData::Float64(en_base)),
                ],
            )
            .unwrap();
        engine.flush().unwrap();
        let large_fid = engine.list_active_files()[0].file_id;

        let stop = Arc::new(AtomicBool::new(false));
        let tiered_compactions = Arc::new(AtomicUsize::new(0));
        let reads_done = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(6));
        let mut handles = Vec::new();

        // Writer: flushes 25 small disjoint batches so tiered compaction triggers repeatedly
        {
            let eng = Arc::clone(&engine);
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                for step in 0..25usize {
                    let start = baseline_count + step * 10;
                    let ts: Vec<i64> = (start..start + 10)
                        .map(|i| base_ts + (i as i64) * 1_000)
                        .collect();
                    let pw: Vec<f64> = (start..start + 10).map(|i| i as f64).collect();
                    let en: Vec<f64> = vec![1.0; 10];
                    eng.write_batch(
                        dev,
                        ts,
                        vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(en))],
                    )
                    .unwrap();
                    eng.flush().unwrap();
                }
            }));
        }

        // Compactor: runs tiered compact() continuously
        {
            let eng = Arc::clone(&engine);
            let stop_f = Arc::clone(&stop);
            let cdone = Arc::clone(&tiered_compactions);
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                while !stop_f.load(Ordering::Relaxed) {
                    let st = eng.compact().expect("tiered compaction must not fail");
                    if st.input_files > 0 {
                        cdone.fetch_add(1, Ordering::Relaxed);
                    }
                    thread::yield_now();
                }
            }));
        }

        // Cache churner: forces fresh file opens through FileGuard
        {
            let eng = Arc::clone(&engine);
            let stop_f = Arc::clone(&stop);
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                while !stop_f.load(Ordering::Relaxed) {
                    eng.core.reader_cache.clear();
                    thread::yield_now();
                }
            }));
        }

        // 3 concurrent readers (range, coalesced rollup, verify)
        for r in 0..3usize {
            let eng = Arc::clone(&engine);
            let stop_f = Arc::clone(&stop);
            let rdone = Arc::clone(&reads_done);
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                let mut iter = 0usize;
                while !stop_f.load(Ordering::Relaxed) {
                    match (r + iter) % 3 {
                        0 => {
                            let (ts, _) = eng
                                .query_range(dev, 0, base_ts, base_ts + 50_000_000)
                                .expect("query_range must never ENOENT under tiered compaction");
                            assert!(ts.len() >= baseline_count);
                        }
                        1 => {
                            let buckets = eng
                                .query_rollup(
                                    dev,
                                    0,
                                    RollupGranularity::OneMin,
                                    base_ts,
                                    base_ts + 50_000_000,
                                )
                                .expect("query_rollup must never ENOENT under tiered compaction");
                            let cnt: u64 = buckets.iter().map(|b| b.count).sum();
                            assert!(cnt >= baseline_count as u64);
                        }
                        _ => {
                            let rep = eng.verify_all_files().expect("verify_all_files failed");
                            assert!(rep.corrupted_files.is_empty(), "{:?}", rep.corrupted_files);
                        }
                    }
                    rdone.fetch_add(1, Ordering::Relaxed);
                    iter += 1;
                }
            }));
        }

        handles.remove(0).join().unwrap();
        stop.store(true, Ordering::Relaxed);
        for h in handles {
            h.join().unwrap();
        }

        assert!(tiered_compactions.load(Ordering::Relaxed) >= 1);
        assert!(reads_done.load(Ordering::Relaxed) >= 10);
        // The large baseline file should still be intact after tiered-only compaction
        assert!(engine
            .list_active_files()
            .iter()
            .any(|f| f.file_id == large_fid));

        // Full compaction collapses everything cleanly to 1 file with zero leaked files on disk
        engine.compact_full().unwrap();
        assert_eq!(engine.active_file_count(), 1);
        let (ts_all, _) = engine
            .query_range(dev, 0, base_ts, base_ts + 50_000_000)
            .unwrap();
        assert_eq!(ts_all.len(), baseline_count + 250);

        let active_paths: BTreeSet<PathBuf> = engine
            .list_active_files()
            .into_iter()
            .map(|f| engine.core.rxf_root.join(&f.rel_path))
            .collect();
        let mut disk_rxf_paths = BTreeSet::new();
        fn collect_rxf_paths(dir: &Path, out: &mut BTreeSet<PathBuf>) {
            for entry in fs::read_dir(dir).unwrap() {
                let p = entry.unwrap().path();
                if p.is_dir() {
                    collect_rxf_paths(&p, out);
                } else if p.extension().and_then(|s| s.to_str()) == Some("rxf") {
                    out.insert(p);
                }
            }
        }
        collect_rxf_paths(&engine.core.rxf_root, &mut disk_rxf_paths);
        assert_eq!(disk_rxf_paths, active_paths, "leaked retired .rxf files");

        let _ = fs::remove_dir_all(&dir);
    }
}
