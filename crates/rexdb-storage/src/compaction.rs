use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use rexdb_common::{ColumnId, DataType, DeviceId, Result, Timestamp};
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
            // Cross-Space: merge all Unseq + Seq files in this partition into one clean sorted Seq file
            tasks.push(CompactionTask {
                partition_id,
                is_cross_space: true,
                input_files: part_files,
            });
        } else if part_files.len() >= inner_min_files {
            // Inner-Space: merge small Seq files into one larger, higher-compression Seq file
            tasks.push(CompactionTask {
                partition_id,
                is_cross_space: false,
                input_files: part_files,
            });
        }
    }
    tasks
}

/// Executes a compaction task: reads all input `.rxf` files, merges & deduplicates rows
/// (newer `file_id` wins on duplicate timestamp), physically strips points where
/// `keep_point(device_id, col_id, ts)` is `false` (tombstones + TTL), and atomically writes
/// a new sorted Seq `.rxf` file with clean `RollupRegion`.
///
/// Returns `(Option<FileMeta>, rows_dropped)`. Returns `None` if all rows were purged.
pub fn execute_compaction_task<F>(
    rxf_root: &Path,
    task: &CompactionTask,
    new_file_id: u64,
    rxf_options: RxfWriteOptions,
    mut keep_point: F,
) -> Result<(Option<FileMeta>, usize)>
where
    F: FnMut(DeviceId, ColumnId, Timestamp) -> bool,
{
    // device_id -> col_id -> (DataType, BTreeMap<ts, point>)
    let mut merged: BTreeMap<DeviceId, BTreeMap<ColumnId, (DataType, BTreeMap<Timestamp, ColumnDataPoint>)>> =
        BTreeMap::new();
    let mut rows_dropped = 0usize;

    for fmeta in &task.input_files {
        let full_path = rxf_root.join(&fmeta.rel_path);
        let mut reader = RxfReader::open(&full_path)?;
        let dev_cols = reader.device_columns();
        for (dev_id, col_id, dt) in dev_cols {
            let (ts_vec, col_data) =
                reader.read_device_range(dev_id, col_id, i64::MIN, i64::MAX)?;
            let col_entry = merged
                .entry(dev_id)
                .or_default()
                .entry(col_id)
                .or_insert_with(|| (dt, BTreeMap::new()));

            for (i, ts) in ts_vec.into_iter().enumerate() {
                if !keep_point(dev_id, col_id, ts) {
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
                col_entry.1.insert(ts, pt);
            }
        }
        // Reader dropped here before any file deletion (required on Windows)
    }

    // Build sorted DeviceBatches
    let mut batches = Vec::new();
    let mut min_time = i64::MAX;
    let mut max_time = i64::MIN;

    for (device_id, col_map) in merged {
        let mut ts_set: BTreeSet<Timestamp> = BTreeSet::new();
        for (_, pts) in col_map.values() {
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

        let mut columns = Vec::with_capacity(col_map.len());
        for (col_id, (dt, pts)) in col_map {
            let col_data = build_column_for_timestamps(dt, &timestamps, &pts);
            columns.push((col_id, col_data));
        }

        batches.push(DeviceBatch {
            device_id,
            timestamps,
            columns,
        });
    }

    if batches.is_empty() {
        return Ok((None, rows_dropped));
    }

    let rel_path = format!(
        "p_{}/seq_{:06}.rxf",
        task.partition_id, new_file_id
    );
    let full_path = rxf_root.join(&rel_path);
    if let Some(parent) = full_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut writer = RxfWriter::create_atomic(&full_path, rxf_options)?;
    for batch in &batches {
        writer.write_device_batch(batch)?;
    }
    let stats = writer.finish()?;

    let meta = FileMeta {
        file_id: new_file_id,
        partition_id: task.partition_id,
        is_seq: true,
        min_time,
        max_time,
        file_size: stats.total_file_bytes as u64,
        rel_path,
    };

    Ok((Some(meta), rows_dropped))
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
