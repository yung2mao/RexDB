use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use rexdb_common::{
    ColumnId, DeviceId, GlobalMemoryPool, MemoryPoolKind, MemoryReservation, Result, Timestamp,
};
use rexdb_file::{ColumnData, DeviceBatch};

/// Contiguous per-column time-series buffer inside a `ColumnTrack`.
/// Storing timestamps per column eliminates cross-column zero-padding when columns arrive sparsely
/// or are dynamically appended after device creation.
struct ColumnSeries {
    timestamps: Vec<Timestamp>,
    data: ColumnData,
    is_strictly_sorted: bool,
}

impl ColumnSeries {
    fn from_batch(timestamps: &[Timestamp], data: &ColumnData, strictly_sorted: bool) -> Self {
        Self {
            timestamps: timestamps.to_vec(),
            data: data.clone(),
            is_strictly_sorted: strictly_sorted,
        }
    }

    fn append_slice(
        &mut self,
        timestamps: &[Timestamp],
        data: &ColumnData,
        slice_strictly_sorted: bool,
    ) {
        if !self.timestamps.is_empty() {
            if let (Some(&last_ts), Some(&first_new)) = (self.timestamps.last(), timestamps.first()) {
                if first_new <= last_ts {
                    self.is_strictly_sorted = false;
                }
            }
        }
        if !slice_strictly_sorted {
            self.is_strictly_sorted = false;
        }
        self.timestamps.extend_from_slice(timestamps);
        append_col_ref(&mut self.data, data);
    }

    fn append_point(&mut self, ts: Timestamp, src: &ColumnData, row_idx: usize) {
        if let Some(&last_ts) = self.timestamps.last() {
            if ts <= last_ts {
                self.is_strictly_sorted = false;
            }
        }
        self.timestamps.push(ts);
        push_col_value(&mut self.data, src, row_idx);
    }

    fn into_sorted(self) -> Option<(Vec<Timestamp>, ColumnData)> {
        if self.timestamps.is_empty() {
            return None;
        }
        if self.is_strictly_sorted {
            return Some((self.timestamps, self.data));
        }

        let n = self.timestamps.len();
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&i| self.timestamps[i]);

        // Deduplicate: keep last write for identical timestamp
        let mut dedup_idx: Vec<usize> = Vec::with_capacity(n);
        for idx in order {
            if let Some(&prev_idx) = dedup_idx.last() {
                if self.timestamps[prev_idx] == self.timestamps[idx] {
                    *dedup_idx.last_mut().unwrap() = idx;
                    continue;
                }
            }
            dedup_idx.push(idx);
        }

        let timestamps: Vec<Timestamp> = dedup_idx.iter().map(|&i| self.timestamps[i]).collect();
        let data = gather_col(&self.data, &dedup_idx);
        Some((timestamps, data))
    }

    fn query_range(
        &self,
        start_ts: Timestamp,
        end_ts: Timestamp,
        out: &mut BTreeMap<Timestamp, ColumnDataPoint>,
    ) {
        if self.is_strictly_sorted {
            let lo = self.timestamps.partition_point(|&t| t < start_ts);
            let hi = self.timestamps.partition_point(|&t| t <= end_ts);
            for i in lo..hi {
                out.insert(self.timestamps[i], extract_point(&self.data, i));
            }
        } else {
            for (i, &ts) in self.timestamps.iter().enumerate() {
                if ts >= start_ts && ts <= end_ts {
                    out.insert(ts, extract_point(&self.data, i));
                }
            }
        }
    }
}

/// Columnar contiguous storage for a single device track (Seq or Unseq).
/// Supports sparse columns and dynamically appended columns without ever padding missing values with 0.
struct ColumnTrack {
    columns: HashMap<ColumnId, ColumnSeries>,
}

impl ColumnTrack {
    fn new() -> Self {
        Self {
            columns: HashMap::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    fn append_whole_batch(&mut self, batch: &DeviceBatch, batch_strictly_sorted: bool) {
        for (col_id, col_data) in &batch.columns {
            if col_data.len() != batch.timestamps.len() {
                continue;
            }
            self.columns
                .entry(*col_id)
                .and_modify(|series| {
                    series.append_slice(&batch.timestamps, col_data, batch_strictly_sorted)
                })
                .or_insert_with(|| {
                    ColumnSeries::from_batch(&batch.timestamps, col_data, batch_strictly_sorted)
                });
        }
    }

    fn append_row(&mut self, ts: Timestamp, batch: &DeviceBatch, row_idx: usize) {
        for (col_id, col_data) in &batch.columns {
            if row_idx >= col_data.len() {
                continue;
            }
            let series = self.columns.entry(*col_id).or_insert_with(|| ColumnSeries {
                timestamps: Vec::new(),
                data: ColumnData::empty_of(col_data.data_type()),
                is_strictly_sorted: true,
            });
            series.append_point(ts, col_data, row_idx);
        }
    }

    fn purge_column(&mut self, col_id: ColumnId) {
        self.columns.remove(&col_id);
    }

    /// Flushes this track into one or more `DeviceBatch`es, grouping columns that share identical
    /// sorted timestamp vectors together (dense fast-path) while keeping sparse columns separate
    /// with zero padding.
    fn into_sorted_batches(mut self, device_id: DeviceId) -> Vec<DeviceBatch> {
        if self.columns.is_empty() {
            return Vec::new();
        }
        let mut col_ids: Vec<ColumnId> = self.columns.keys().copied().collect();
        col_ids.sort_unstable();

        let mut groups: Vec<(Vec<Timestamp>, Vec<(ColumnId, ColumnData)>)> = Vec::new();
        for cid in col_ids {
            let Some(series) = self.columns.remove(&cid) else {
                continue;
            };
            let Some((ts, data)) = series.into_sorted() else {
                continue;
            };
            if let Some(group) = groups.iter_mut().find(|(gts, _)| *gts == ts) {
                group.1.push((cid, data));
            } else {
                groups.push((ts, vec![(cid, data)]));
            }
        }

        groups
            .into_iter()
            .map(|(timestamps, columns)| DeviceBatch {
                device_id,
                timestamps,
                columns,
            })
            .collect()
    }

    fn query_range(
        &self,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
        out: &mut BTreeMap<Timestamp, ColumnDataPoint>,
    ) {
        if let Some(series) = self.columns.get(&col_id) {
            series.query_range(start_ts, end_ts, out);
        }
    }
}

struct DeviceMemBuffer {
    max_written_ts: Timestamp,
    seq: ColumnTrack,
    unseq: ColumnTrack,
}

impl DeviceMemBuffer {
    fn new() -> Self {
        Self {
            max_written_ts: i64::MIN,
            seq: ColumnTrack::new(),
            unseq: ColumnTrack::new(),
        }
    }
}

struct MemShard {
    devices: HashMap<DeviceId, DeviceMemBuffer>,
    last_values: HashMap<(DeviceId, ColumnId), (Timestamp, f64)>,
    reservations: Vec<MemoryReservation>,
}

impl MemShard {
    fn new() -> Self {
        Self {
            devices: HashMap::new(),
            last_values: HashMap::new(),
            reservations: Vec::new(),
        }
    }
}

/// Immutable snapshot of a flushed MemTable kept readable until `.rxf` & `MANIFEST` commit.
/// Holds its `MemoryReservation`s until dropped so `WriteBufferPool` never under-accounts in-flight flushes.
pub struct FrozenMemTable {
    pub id: u64,
    pub seq_batches: Vec<DeviceBatch>,
    pub unseq_batches: Vec<DeviceBatch>,
    _reservations: Vec<MemoryReservation>,
}

impl FrozenMemTable {
    fn query_column_range(
        &self,
        device_id: DeviceId,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
        out: &mut BTreeMap<Timestamp, ColumnDataPoint>,
    ) {
        // Apply Unseq first, then Seq (matching active MemTable precedence)
        for batch in self.unseq_batches.iter().chain(self.seq_batches.iter()) {
            if batch.device_id != device_id || batch.timestamps.is_empty() {
                continue;
            }
            if end_ts < batch.timestamps[0] || start_ts > *batch.timestamps.last().unwrap() {
                continue;
            }
            for (cid, col_data) in &batch.columns {
                if *cid != col_id {
                    continue;
                }
                let lo = batch.timestamps.partition_point(|&t| t < start_ts);
                let hi = batch.timestamps.partition_point(|&t| t <= end_ts);
                for i in lo..hi {
                    out.insert(batch.timestamps[i], extract_point(col_data, i));
                }
            }
        }
    }
}

/// Flushed snapshot separated into Sequential and Out-of-Order DeviceBatches.
pub struct DrainedMemTable {
    pub seq_batches: Vec<DeviceBatch>,
    pub unseq_batches: Vec<DeviceBatch>,
}

/// Sharded columnar dual-track (Seq / Unseq) MemTable with accurate `GlobalMemoryPool` accounting,
/// `ImmutableMemTable` snapshots for zero read-visibility gaps during flush, and `LastValueCache`.
pub struct ShardedMemTable {
    shards: Vec<Mutex<MemShard>>,
    immutables: RwLock<Vec<Arc<FrozenMemTable>>>,
    next_frozen_id: AtomicU64,
    memory_pool: Arc<GlobalMemoryPool>,
}

impl ShardedMemTable {
    pub fn new(num_shards: usize, memory_pool: Arc<GlobalMemoryPool>) -> Self {
        let n = num_shards.max(1);
        let mut shards = Vec::with_capacity(n);
        for _ in 0..n {
            shards.push(Mutex::new(MemShard::new()));
        }
        Self {
            shards,
            immutables: RwLock::new(Vec::new()),
            next_frozen_id: AtomicU64::new(1),
            memory_pool,
        }
    }

    #[inline]
    fn shard_idx(&self, device_id: DeviceId) -> usize {
        (device_id as usize) % self.shards.len()
    }

    /// Inserts a `DeviceBatch`, routing rows into columnar Seq vs Unseq tracks and reserving memory.
    pub fn insert_batch(&self, batch: &DeviceBatch) -> Result<()> {
        if batch.timestamps.is_empty() || batch.columns.is_empty() {
            return Ok(());
        }
        // Account for raw columnar bytes + per-column timestamp copies + ~25% Vec growth overhead
        let extra_ts_bytes = batch
            .columns
            .len()
            .saturating_sub(1)
            .saturating_mul(batch.timestamps.len())
            .saturating_mul(8);
        let raw = batch.raw_byte_size().saturating_add(extra_ts_bytes);
        let est_bytes = raw.saturating_add(raw / 4).max(64);
        let reservation = self
            .memory_pool
            .try_reserve(MemoryPoolKind::WriteBuffer, est_bytes)?;

        let idx = self.shard_idx(batch.device_id);
        let mut shard = self.shards[idx].lock().unwrap();
        shard.reservations.push(reservation);

        let batch_strictly_sorted = batch.timestamps.windows(2).all(|w| w[0] < w[1]);
        let batch_non_decreasing =
            batch_strictly_sorted || batch.timestamps.windows(2).all(|w| w[0] <= w[1]);

        let dev = shard
            .devices
            .entry(batch.device_id)
            .or_insert_with(DeviceMemBuffer::new);

        // Fast path: entire batch is sequential (zero per-row branching or allocation!)
        if batch_non_decreasing && batch.timestamps[0] >= dev.max_written_ts {
            dev.max_written_ts = *batch.timestamps.last().unwrap();
            dev.seq.append_whole_batch(batch, batch_strictly_sorted);

            let last_idx = batch.timestamps.len() - 1;
            let last_ts = batch.timestamps[last_idx];
            for (col_id, col_data) in &batch.columns {
                if let Some(fv) = extract_f64(col_data, last_idx) {
                    shard
                        .last_values
                        .entry((batch.device_id, *col_id))
                        .and_modify(|(cur_t, cur_v)| {
                            if last_ts >= *cur_t {
                                *cur_t = last_ts;
                                *cur_v = fv;
                            }
                        })
                        .or_insert((last_ts, fv));
                }
            }
            return Ok(());
        }

        // General path: split mixed / out-of-order rows between Seq and Unseq columnar tracks
        let mut max_idx_by_ts = 0usize;
        for (row_i, &ts) in batch.timestamps.iter().enumerate() {
            if ts >= batch.timestamps[max_idx_by_ts] {
                max_idx_by_ts = row_i;
            }
            if ts >= dev.max_written_ts {
                dev.max_written_ts = ts;
                dev.seq.append_row(ts, batch, row_i);
            } else {
                dev.unseq.append_row(ts, batch, row_i);
            }
        }

        let max_ts = batch.timestamps[max_idx_by_ts];
        for (col_id, col_data) in &batch.columns {
            if let Some(fv) = extract_f64(col_data, max_idx_by_ts) {
                shard
                    .last_values
                    .entry((batch.device_id, *col_id))
                    .and_modify(|(cur_t, cur_v)| {
                        if max_ts >= *cur_t {
                            *cur_t = max_ts;
                            *cur_v = fv;
                        }
                    })
                    .or_insert((max_ts, fv));
            }
        }

        Ok(())
    }

    /// Removes all buffered in-memory points and cached last value for `(device_id, col_id)`.
    /// Used when replacing a column's data type (`replace_type=true`).
    pub fn purge_column(&self, device_id: DeviceId, col_id: ColumnId) {
        let idx = self.shard_idx(device_id);
        let mut shard = self.shards[idx].lock().unwrap();
        shard.last_values.remove(&(device_id, col_id));
        if let Some(dev) = shard.devices.get_mut(&device_id) {
            dev.seq.purge_column(col_id);
            dev.unseq.purge_column(col_id);
        }
    }

    pub fn get_last_value(&self, device_id: DeviceId, col_id: ColumnId) -> Option<(Timestamp, f64)> {
        let idx = self.shard_idx(device_id);
        let shard = self.shards[idx].lock().unwrap();
        shard.last_values.get(&(device_id, col_id)).copied()
    }

    pub fn update_last_value_cache(
        &self,
        device_id: DeviceId,
        col_id: ColumnId,
        ts: Timestamp,
        val: f64,
    ) {
        let idx = self.shard_idx(device_id);
        let mut shard = self.shards[idx].lock().unwrap();
        shard
            .last_values
            .entry((device_id, col_id))
            .and_modify(|(cur_t, cur_v)| {
                if ts >= *cur_t {
                    *cur_t = ts;
                    *cur_v = val;
                }
            })
            .or_insert((ts, val));
    }

    /// Reads matching in-memory typed points for a device/column in `[start_ts, end_ts]`,
    /// holding `immutables.read()` across both immutable and active shard lookups so
    /// concurrent `freeze_active()` (`immutables.write() -> shards`) is 100% atomic to readers.
    pub fn query_column_range(
        &self,
        device_id: DeviceId,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> BTreeMap<Timestamp, ColumnDataPoint> {
        let mut out = BTreeMap::new();
        let imms = self.immutables.read().unwrap();
        for frozen in imms.iter() {
            frozen.query_column_range(device_id, col_id, start_ts, end_ts, &mut out);
        }

        let idx = self.shard_idx(device_id);
        let shard = self.shards[idx].lock().unwrap();
        if let Some(dev) = shard.devices.get(&device_id) {
            dev.unseq.query_range(col_id, start_ts, end_ts, &mut out);
            dev.seq.query_range(col_id, start_ts, end_ts, &mut out);
        }
        out
    }

    pub fn used_bytes(&self) -> usize {
        self.memory_pool.pool_used_bytes(MemoryPoolKind::WriteBuffer)
    }

    pub fn should_flush(&self) -> bool {
        let used = self.used_bytes();
        let limit = self
            .memory_pool
            .pool_limit_bytes(MemoryPoolKind::WriteBuffer)
            .max(1);
        // Trigger background async flush at 30% WriteBuffer so each flush is small/fast
        // and concurrent writers have 70% headroom without hitting synchronous flush stalls.
        (used as f64) / (limit as f64) >= 0.30
    }

    /// Freezes all active Seq/Unseq tracks into an immutable snapshot visible to concurrent readers
    /// while `.rxf` flush is in progress. Holds `immutables.write()` across shard draining and
    /// snapshot insertion so readers (`immutables.read() -> shard.lock()`) NEVER see a visibility gap.
    pub fn freeze_active(&self) -> Option<Arc<FrozenMemTable>> {
        let mut imms = self.immutables.write().unwrap();

        let mut seq_batches = Vec::new();
        let mut unseq_batches = Vec::new();
        let mut reservations = Vec::new();

        for shard_lock in &self.shards {
            let mut shard = shard_lock.lock().unwrap();
            for (&device_id, dev) in shard.devices.iter_mut() {
                if !dev.seq.is_empty() {
                    let track = std::mem::replace(&mut dev.seq, ColumnTrack::new());
                    seq_batches.extend(track.into_sorted_batches(device_id));
                }
                if !dev.unseq.is_empty() {
                    let track = std::mem::replace(&mut dev.unseq, ColumnTrack::new());
                    unseq_batches.extend(track.into_sorted_batches(device_id));
                }
            }
            reservations.append(&mut shard.reservations);
        }

        if seq_batches.is_empty() && unseq_batches.is_empty() {
            return None;
        }

        let id = self.next_frozen_id.fetch_add(1, Ordering::Relaxed);
        let frozen = Arc::new(FrozenMemTable {
            id,
            seq_batches,
            unseq_batches,
            _reservations: reservations,
        });
        imms.push(Arc::clone(&frozen));
        Some(frozen)
    }

    /// Removes a flushed immutable snapshot from the read path and drops its `MemoryReservation`s.
    pub fn release_frozen(&self, id: u64) {
        let mut imms = self.immutables.write().unwrap();
        imms.retain(|f| f.id != id);
    }

    /// Drains all buffered Seq and Unseq columnar tracks across shards and releases their
    /// WriteBuffer reservations, while preserving `LastValueCache` and `max_written_ts`.
    pub fn drain_for_flush(&self) -> DrainedMemTable {
        let mut seq_batches = Vec::new();
        let mut unseq_batches = Vec::new();

        for shard_lock in &self.shards {
            let mut shard = shard_lock.lock().unwrap();
            for (&device_id, dev) in shard.devices.iter_mut() {
                if !dev.seq.is_empty() {
                    let track = std::mem::replace(&mut dev.seq, ColumnTrack::new());
                    seq_batches.extend(track.into_sorted_batches(device_id));
                }
                if !dev.unseq.is_empty() {
                    let track = std::mem::replace(&mut dev.unseq, ColumnTrack::new());
                    unseq_batches.extend(track.into_sorted_batches(device_id));
                }
            }
            shard.reservations.clear();
        }

        DrainedMemTable {
            seq_batches,
            unseq_batches,
        }
    }
}

/// Public typed data point returned by `ShardedMemTable::query_column_range`.
#[derive(Debug, Clone)]
pub enum ColumnDataPoint {
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    String(String),
}

impl ColumnDataPoint {
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int32(v) => Some(*v as f64),
            Self::Int64(v) => Some(*v as f64),
            Self::Float32(v) => Some(*v as f64),
            Self::Float64(v) => Some(*v),
            _ => None,
        }
    }
}

fn append_col_ref(dst: &mut ColumnData, src: &ColumnData) {
    match (dst, src) {
        (ColumnData::Bool(d), ColumnData::Bool(s)) => d.extend_from_slice(s),
        (ColumnData::Int32(d), ColumnData::Int32(s)) => d.extend_from_slice(s),
        (ColumnData::Int64(d), ColumnData::Int64(s)) => d.extend_from_slice(s),
        (ColumnData::Float32(d), ColumnData::Float32(s)) => d.extend_from_slice(s),
        (ColumnData::Float64(d), ColumnData::Float64(s)) => d.extend_from_slice(s),
        (ColumnData::String(d), ColumnData::String(s)) => d.extend(s.iter().cloned()),
        _ => {}
    }
}

fn push_col_value(dst: &mut ColumnData, src: &ColumnData, idx: usize) {
    match (dst, src) {
        (ColumnData::Bool(d), ColumnData::Bool(s)) => d.push(s[idx]),
        (ColumnData::Int32(d), ColumnData::Int32(s)) => d.push(s[idx]),
        (ColumnData::Int64(d), ColumnData::Int64(s)) => d.push(s[idx]),
        (ColumnData::Float32(d), ColumnData::Float32(s)) => d.push(s[idx]),
        (ColumnData::Float64(d), ColumnData::Float64(s)) => d.push(s[idx]),
        (ColumnData::String(d), ColumnData::String(s)) => d.push(s[idx].clone()),
        _ => {}
    }
}

fn gather_col(src: &ColumnData, indices: &[usize]) -> ColumnData {
    match src {
        ColumnData::Bool(v) => ColumnData::Bool(indices.iter().map(|&i| v[i]).collect()),
        ColumnData::Int32(v) => ColumnData::Int32(indices.iter().map(|&i| v[i]).collect()),
        ColumnData::Int64(v) => ColumnData::Int64(indices.iter().map(|&i| v[i]).collect()),
        ColumnData::Float32(v) => ColumnData::Float32(indices.iter().map(|&i| v[i]).collect()),
        ColumnData::Float64(v) => ColumnData::Float64(indices.iter().map(|&i| v[i]).collect()),
        ColumnData::String(v) => {
            ColumnData::String(indices.iter().map(|&i| v[i].clone()).collect())
        }
    }
}

fn extract_point(col: &ColumnData, idx: usize) -> ColumnDataPoint {
    match col {
        ColumnData::Bool(v) => ColumnDataPoint::Bool(v[idx]),
        ColumnData::Int32(v) => ColumnDataPoint::Int32(v[idx]),
        ColumnData::Int64(v) => ColumnDataPoint::Int64(v[idx]),
        ColumnData::Float32(v) => ColumnDataPoint::Float32(v[idx]),
        ColumnData::Float64(v) => ColumnDataPoint::Float64(v[idx]),
        ColumnData::String(v) => ColumnDataPoint::String(v[idx].clone()),
    }
}

fn extract_f64(col: &ColumnData, idx: usize) -> Option<f64> {
    match col {
        ColumnData::Int32(v) => Some(v[idx] as f64),
        ColumnData::Int64(v) => Some(v[idx] as f64),
        ColumnData::Float32(v) => Some(v[idx] as f64),
        ColumnData::Float64(v) => Some(v[idx]),
        _ => None,
    }
}
