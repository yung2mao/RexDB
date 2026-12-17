use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use rexdb_common::{
    ColumnId, DataType, DeviceId, GlobalMemoryPool, MemoryPoolKind, MemoryReservation, Result,
    Timestamp,
};
use rexdb_file::{ColumnData, DeviceBatch};

#[derive(Debug, Clone)]
enum TypedValue {
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    String(String),
}

impl TypedValue {
    fn from_col(col: &ColumnData, idx: usize) -> Self {
        match col {
            ColumnData::Bool(v) => Self::Bool(v[idx]),
            ColumnData::Int32(v) => Self::Int32(v[idx]),
            ColumnData::Int64(v) => Self::Int64(v[idx]),
            ColumnData::Float32(v) => Self::Float32(v[idx]),
            ColumnData::Float64(v) => Self::Float64(v[idx]),
            ColumnData::String(v) => Self::String(v[idx].clone()),
        }
    }

    fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int32(v) => Some(*v as f64),
            Self::Int64(v) => Some(*v as f64),
            Self::Float32(v) => Some(*v as f64),
            Self::Float64(v) => Some(*v),
            _ => None,
        }
    }

    fn data_type(&self) -> DataType {
        match self {
            Self::Bool(_) => DataType::Boolean,
            Self::Int32(_) => DataType::Int32,
            Self::Int64(_) => DataType::Int64,
            Self::Float32(_) => DataType::Float32,
            Self::Float64(_) => DataType::Float64,
            Self::String(_) => DataType::String,
        }
    }
}

struct DeviceMemBuffer {
    max_written_ts: Timestamp,
    /// Sequential track: timestamps monotonically non-decreasing.
    seq_rows: BTreeMap<Timestamp, HashMap<ColumnId, TypedValue>>,
    /// Out-of-order track: timestamps < max_written_ts.
    unseq_rows: BTreeMap<Timestamp, HashMap<ColumnId, TypedValue>>,
}

impl DeviceMemBuffer {
    fn new() -> Self {
        Self {
            max_written_ts: i64::MIN,
            seq_rows: BTreeMap::new(),
            unseq_rows: BTreeMap::new(),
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

/// Flushed snapshot separated into Sequential and Out-of-Order DeviceBatches.
pub struct DrainedMemTable {
    pub seq_batches: Vec<DeviceBatch>,
    pub unseq_batches: Vec<DeviceBatch>,
}

/// Sharded dual-track (Seq / Unseq) MemTable with strict `GlobalMemoryPool` accounting
/// and an in-memory `LastValueCache`.
pub struct ShardedMemTable {
    shards: Vec<Mutex<MemShard>>,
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
            memory_pool,
        }
    }

    #[inline]
    fn shard_idx(&self, device_id: DeviceId) -> usize {
        (device_id as usize) % self.shards.len()
    }

    /// Inserts a `DeviceBatch`, routing rows into Seq vs Unseq tracks and reserving memory.
    pub fn insert_batch(&self, batch: &DeviceBatch) -> Result<()> {
        let est_bytes = batch.raw_byte_size().max(64);
        let reservation = self
            .memory_pool
            .try_reserve(MemoryPoolKind::WriteBuffer, est_bytes)?;

        let idx = self.shard_idx(batch.device_id);
        let mut shard = self.shards[idx].lock().unwrap();
        shard.reservations.push(reservation);

        // Update LastValueCache + insert rows
        let dev = shard
            .devices
            .entry(batch.device_id)
            .or_insert_with(DeviceMemBuffer::new);

        let mut last_updates: Vec<(ColumnId, Timestamp, f64)> = Vec::new();

        for (row_i, &ts) in batch.timestamps.iter().enumerate() {
            let is_seq = ts >= dev.max_written_ts;
            if is_seq {
                dev.max_written_ts = ts;
            }
            let target = if is_seq {
                &mut dev.seq_rows
            } else {
                &mut dev.unseq_rows
            };
            let row_map = target.entry(ts).or_default();
            for (col_id, col_data) in &batch.columns {
                let tv = TypedValue::from_col(col_data, row_i);
                if let Some(fv) = tv.as_f64() {
                    last_updates.push((*col_id, ts, fv));
                }
                row_map.insert(*col_id, tv);
            }
        }

        for (col_id, ts, fv) in last_updates {
            shard
                .last_values
                .entry((batch.device_id, col_id))
                .and_modify(|(cur_t, cur_v)| {
                    if ts >= *cur_t {
                        *cur_t = ts;
                        *cur_v = fv;
                    }
                })
                .or_insert((ts, fv));
        }

        Ok(())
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

    /// Reads matching in-memory `(timestamp, f64)` or typed points for a device/column in `[start_ts, end_ts]`.
    pub fn query_column_range(
        &self,
        device_id: DeviceId,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> BTreeMap<Timestamp, ColumnDataPoint> {
        let idx = self.shard_idx(device_id);
        let shard = self.shards[idx].lock().unwrap();
        let mut out = BTreeMap::new();
        let Some(dev) = shard.devices.get(&device_id) else {
            return out;
        };

        for rows in [&dev.unseq_rows, &dev.seq_rows] {
            for (&ts, cols) in rows.range(start_ts..=end_ts) {
                if let Some(tv) = cols.get(&col_id) {
                    out.insert(ts, ColumnDataPoint::from_typed(tv));
                }
            }
        }
        out
    }

    pub fn used_bytes(&self) -> usize {
        self.memory_pool.pool_used_bytes(MemoryPoolKind::WriteBuffer)
    }

    pub fn should_flush(&self) -> bool {
        let used = self.used_bytes();
        let limit = self.memory_pool.pool_limit_bytes(MemoryPoolKind::WriteBuffer).max(1);
        (used as f64) / (limit as f64) >= 0.75
    }

    /// Drains all buffered Seq and Unseq rows across shards and releases their WriteBuffer reservations,
    /// while preserving `LastValueCache` and `max_written_ts`.
    pub fn drain_for_flush(&self) -> DrainedMemTable {
        let mut seq_batches = Vec::new();
        let mut unseq_batches = Vec::new();

        for shard_lock in &self.shards {
            let mut shard = shard_lock.lock().unwrap();
            for (&device_id, dev) in shard.devices.iter_mut() {
                if !dev.seq_rows.is_empty() {
                    let rows = std::mem::take(&mut dev.seq_rows);
                    if let Some(batch) = rows_to_device_batch(device_id, rows) {
                        seq_batches.push(batch);
                    }
                }
                if !dev.unseq_rows.is_empty() {
                    let rows = std::mem::take(&mut dev.unseq_rows);
                    if let Some(batch) = rows_to_device_batch(device_id, rows) {
                        unseq_batches.push(batch);
                    }
                }
            }
            // Drop all RAII reservations to immediately reclaim WriteBufferPool budget!
            shard.reservations.clear();
        }

        DrainedMemTable {
            seq_batches,
            unseq_batches,
        }
    }
}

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
    fn from_typed(tv: &TypedValue) -> Self {
        match tv {
            TypedValue::Bool(v) => Self::Bool(*v),
            TypedValue::Int32(v) => Self::Int32(*v),
            TypedValue::Int64(v) => Self::Int64(*v),
            TypedValue::Float32(v) => Self::Float32(*v),
            TypedValue::Float64(v) => Self::Float64(*v),
            TypedValue::String(v) => Self::String(v.clone()),
        }
    }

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

fn rows_to_device_batch(
    device_id: DeviceId,
    rows: BTreeMap<Timestamp, HashMap<ColumnId, TypedValue>>,
) -> Option<DeviceBatch> {
    if rows.is_empty() {
        return None;
    }

    // Collect column schema present in these rows
    let mut col_types: BTreeMap<ColumnId, DataType> = BTreeMap::new();
    for cols in rows.values() {
        for (&cid, tv) in cols {
            col_types.entry(cid).or_insert_with(|| tv.data_type());
        }
    }

    let mut timestamps = Vec::with_capacity(rows.len());
    let mut col_builders: BTreeMap<ColumnId, ColumnData> = col_types
        .iter()
        .map(|(&cid, &dt)| (cid, ColumnData::empty_of(dt)))
        .collect();

    for (ts, cols) in rows {
        timestamps.push(ts);
        for (&cid, builder) in col_builders.iter_mut() {
            match (builder, cols.get(&cid)) {
                (ColumnData::Bool(v), Some(TypedValue::Bool(x))) => v.push(*x),
                (ColumnData::Bool(v), _) => v.push(false),
                (ColumnData::Int32(v), Some(TypedValue::Int32(x))) => v.push(*x),
                (ColumnData::Int32(v), _) => v.push(0),
                (ColumnData::Int64(v), Some(TypedValue::Int64(x))) => v.push(*x),
                (ColumnData::Int64(v), _) => v.push(0),
                (ColumnData::Float32(v), Some(TypedValue::Float32(x))) => v.push(*x),
                (ColumnData::Float32(v), _) => v.push(0.0),
                (ColumnData::Float64(v), Some(TypedValue::Float64(x))) => v.push(*x),
                (ColumnData::Float64(v), _) => v.push(0.0),
                (ColumnData::String(v), Some(TypedValue::String(x))) => v.push(x.clone()),
                (ColumnData::String(v), _) => v.push(String::new()),
            }
        }
    }

    Some(DeviceBatch {
        device_id,
        timestamps,
        columns: col_builders.into_iter().collect(),
    })
}
