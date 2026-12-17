use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use rexdb_common::{
    ColumnId, DataType, DeviceId, GlobalMemoryPool, MemoryPoolKind, MemoryReservation, Result,
    Timestamp,
};
use rexdb_file::{ColumnData, DeviceBatch, RxfReader, RxfWriteOptions, RxfWriter};

use crate::manifest::FileMeta;
use crate::memtable::ColumnDataPoint;

/// Summary of an Inner-Space / Cross-Space Compaction run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactionStats {
    pub inner_compactions: usize,
    pub cross_compactions: usize,
    pub input_files: usize,
    pub output_files: usize,
    pub rows_dropped: usize,
    pub peak_memory_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct CompactionTask {
    pub partition_id: i64,
    pub is_cross_space: bool,
    pub input_files: Vec<FileMeta>,
}

/// Plans Inner-Space (multiple Seq files) and Cross-Space (Unseq + overlapping Seq files)
/// compaction tasks per time partition.
pub fn plan_compactions(
    files: &BTreeMap<u64, FileMeta>,
    inner_min_files: usize,
) -> Vec<CompactionTask> {
    let mut by_part: BTreeMap<i64, Vec<FileMeta>> = BTreeMap::new();
    for meta in files.values() {
        by_part
            .entry(meta.partition_id)
            .or_default()
            .push(meta.clone());
    }

    let mut tasks = Vec::new();
    for (partition_id, mut part_files) in by_part {
        part_files.sort_by_key(|f| f.file_id);
        let has_unseq = part_files.iter().any(|f| !f.is_seq);
        if has_unseq {
            tasks.push(CompactionTask {
                partition_id,
                is_cross_space: true,
                input_files: part_files,
            });
        } else if part_files.len() >= inner_min_files {
            tasks.push(CompactionTask {
                partition_id,
                is_cross_space: false,
                input_files: part_files,
            });
        }
    }
    tasks
}

/// Executes a compaction task using **streaming per-device merge**:
/// 1. Pass 1 (Index-only, zero data-page decode): discovers all `(device_id, col_id)` across input files.
/// 2. Pass 2 (1 device in memory at a time): decodes, merges, filters (tombstones + TTL), and streams
///    each device directly into `RxfWriter`, immediately dropping device buffers before moving to the next.
///
/// Peak RAM is `O(1 device)` instead of `O(entire partition)`.
/// Returns `(Option<FileMeta>, rows_dropped)`. Returns `None` if all rows were purged.
pub fn execute_compaction_task<F>(
    rxf_root: &Path,
    task: &CompactionTask,
    new_file_id: u64,
    rxf_options: RxfWriteOptions,
    memory_pool: &Arc<GlobalMemoryPool>,
    mut keep_point: F,
) -> Result<(Option<FileMeta>, usize, usize)>
where
    F: FnMut(DeviceId, ColumnId, Timestamp) -> bool,
{
    // Pass 1: Open readers (IndexRegion only) to build per-device -> col -> file_indices plan
    let mut readers: Vec<RxfReader> = Vec::with_capacity(task.input_files.len());
    let mut dev_plan: BTreeMap<DeviceId, BTreeMap<ColumnId, (DataType, Vec<usize>)>> =
        BTreeMap::new();

    for (file_idx, fmeta) in task.input_files.iter().enumerate() {
        let full_path = rxf_root.join(&fmeta.rel_path);
        let reader = RxfReader::open(&full_path)?;
        for (dev_id, col_id, dt) in reader.device_columns() {
            dev_plan
                .entry(dev_id)
                .or_default()
                .entry(col_id)
                .or_insert_with(|| (dt, Vec::new()))
                .1
                .push(file_idx);
        }
        readers.push(reader);
    }

    let rel_path = format!("p_{}/seq_{:06}.rxf", task.partition_id, new_file_id);
    let full_path = rxf_root.join(&rel_path);

    let mut writer: Option<RxfWriter> = None;
    let mut min_time = i64::MAX;
    let mut max_time = i64::MIN;
    let mut rows_dropped = 0usize;
    let mut peak_compaction_bytes = 0usize;

    // Pass 2: Stream ONE device at a time into RxfWriter with real CompactionPool accounting
    for (device_id, col_sources) in dev_plan {
        let mut dev_reservations: Vec<MemoryReservation> = Vec::new();
        let mut dev_used_bytes = 0usize;
        let mut col_merged: BTreeMap<ColumnId, (DataType, BTreeMap<Timestamp, ColumnDataPoint>)> =
            BTreeMap::new();

        for (col_id, (dt, file_indices)) in col_sources {
            let mut pts: BTreeMap<Timestamp, ColumnDataPoint> = BTreeMap::new();
            for file_idx in file_indices {
                let (ts_vec, col_data) =
                    readers[file_idx].read_device_range(device_id, col_id, i64::MIN, i64::MAX)?;
                let est_bytes = (ts_vec.len() * 8 + col_data.raw_byte_size()) * 5 / 4;
                if est_bytes > 0 {
                    let res = memory_pool.try_reserve(MemoryPoolKind::Compaction, est_bytes)?;
                    dev_used_bytes += res.bytes();
                    peak_compaction_bytes = peak_compaction_bytes.max(dev_used_bytes);
                    dev_reservations.push(res);
                }
                for (i, ts) in ts_vec.into_iter().enumerate() {
                    if !keep_point(device_id, col_id, ts) {
                        rows_dropped += 1;
                        continue;
                    }
                    let pt = match &col_data {
                        ColumnData::Bool(v) => ColumnDataPoint::Bool(v[i]),
                        ColumnData::Int32(v) => ColumnDataPoint::Int32(v[i]),
                        ColumnData::Int64(v) => ColumnDataPoint::Int64(v[i]),
                        ColumnData::Float32(v) => ColumnDataPoint::Float32(v[i]),
                        ColumnData::Float64(v) => ColumnDataPoint::Float64(v[i]),
                        ColumnData::String(v) => ColumnDataPoint::String(v[i].clone()),
                    };
                    pts.insert(ts, pt);
                }
            }
            if !pts.is_empty() {
                col_merged.insert(col_id, (dt, pts));
            }
        }

        if col_merged.is_empty() {
            continue;
        }

        let mut ts_set: BTreeSet<Timestamp> = BTreeSet::new();
        for (_, pts) in col_merged.values() {
            for &t in pts.keys() {
                ts_set.insert(t);
            }
        }
        if ts_set.is_empty() {
            continue;
        }

        let timestamps: Vec<Timestamp> = ts_set.into_iter().collect();
        min_time = min_time.min(timestamps[0]);
        max_time = max_time.max(*timestamps.last().unwrap());

        let mut columns = Vec::with_capacity(col_merged.len());
        for (col_id, (dt, pts)) in col_merged {
            let col_data = build_column_for_timestamps(dt, &timestamps, &pts);
            columns.push((col_id, col_data));
        }

        let batch = DeviceBatch {
            device_id,
            timestamps,
            columns,
        };

        if writer.is_none() {
            if let Some(parent) = full_path.parent() {
                fs::create_dir_all(parent)?;
            }
            writer = Some(RxfWriter::create_atomic(&full_path, rxf_options.clone())?);
        }
        writer.as_mut().unwrap().write_device_batch(&batch)?;
        drop(dev_reservations);
        // `batch`, per-device buffers, and CompactionPool reservations are released before next device!
    }

    // Explicitly close all input readers before caller deletes old files (required on Windows)
    drop(readers);

    let Some(w) = writer else {
        return Ok((None, rows_dropped, peak_compaction_bytes));
    };

    let stats = w.finish()?;
    let meta = FileMeta {
        file_id: new_file_id,
        partition_id: task.partition_id,
        is_seq: true,
        min_time,
        max_time,
        file_size: stats.total_file_bytes as u64,
        rel_path,
    };

    Ok((Some(meta), rows_dropped, peak_compaction_bytes))
}

fn build_column_for_timestamps(
    dt: DataType,
    timestamps: &[Timestamp],
    pts: &BTreeMap<Timestamp, ColumnDataPoint>,
) -> ColumnData {
    match dt {
        DataType::Boolean => {
            let v = timestamps
                .iter()
                .map(|t| match pts.get(t) {
                    Some(ColumnDataPoint::Bool(x)) => *x,
                    _ => false,
                })
                .collect();
            ColumnData::Bool(v)
        }
        DataType::Int32 => {
            let v = timestamps
                .iter()
                .map(|t| match pts.get(t) {
                    Some(ColumnDataPoint::Int32(x)) => *x,
                    _ => 0,
                })
                .collect();
            ColumnData::Int32(v)
        }
        DataType::Int64 => {
            let v = timestamps
                .iter()
                .map(|t| match pts.get(t) {
                    Some(ColumnDataPoint::Int64(x)) => *x,
                    _ => 0,
                })
                .collect();
            ColumnData::Int64(v)
        }
        DataType::Float32 => {
            let v = timestamps
                .iter()
                .map(|t| match pts.get(t) {
                    Some(ColumnDataPoint::Float32(x)) => *x,
                    _ => 0.0,
                })
                .collect();
            ColumnData::Float32(v)
        }
        DataType::Float64 => {
            let v = timestamps
                .iter()
                .map(|t| match pts.get(t) {
                    Some(ColumnDataPoint::Float64(x)) => *x,
                    _ => 0.0,
                })
                .collect();
            ColumnData::Float64(v)
        }
        DataType::String => {
            let v = timestamps
                .iter()
                .map(|t| match pts.get(t) {
                    Some(ColumnDataPoint::String(s)) => s.clone(),
                    _ => String::new(),
                })
                .collect();
            ColumnData::String(v)
        }
    }
}
