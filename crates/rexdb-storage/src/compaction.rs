use std::collections::BTreeMap;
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

/// Default size-ratio threshold (`1 / 2 = 50%`) for size-tiered compaction (F6):
/// a contiguous suffix of `file_id`-ordered files is compacted only when the combined size of
/// all files *other* than the largest file in that suffix reaches at least 50% of the largest
/// file's size (`other_bytes * den >= max_file_size * num`).
///
/// This bounds per-compaction write amplification to `<= 3x` while keeping active file counts
/// per partition `O(log N)` and preserving `file_id` recency order (preventing stale-timestamp
/// resurrection across overlapping files).
pub const DEFAULT_TIER_SIZE_RATIO_NUM: u64 = 1;
pub const DEFAULT_TIER_SIZE_RATIO_DEN: u64 = 2;

/// Plans size-tiered Inner-Space and Cross-Space compaction tasks per time partition (F6).
///
/// Within each partition (ordered by ascending `file_id`, oldest to newest):
/// - Always selects a contiguous suffix `part_files[start..]` so the compacted output's newly
///   allocated `file_id` stays strictly greater than every untouched older file.
/// - Merges smaller recent files together first; only folds in an older large file once the
///   combined bytes of the other files in the suffix reach the size-ratio threshold (default 50%).
pub fn plan_compactions(
    files: &BTreeMap<u64, FileMeta>,
    inner_min_files: usize,
) -> Vec<CompactionTask> {
    plan_tiered_compactions(
        files,
        inner_min_files,
        DEFAULT_TIER_SIZE_RATIO_NUM,
        DEFAULT_TIER_SIZE_RATIO_DEN,
    )
}

/// Parameterized size-tiered compaction planner.
pub fn plan_tiered_compactions(
    files: &BTreeMap<u64, FileMeta>,
    inner_min_files: usize,
    size_ratio_num: u64,
    size_ratio_den: u64,
) -> Vec<CompactionTask> {
    let min_files = inner_min_files.max(2);
    let ratio_num = size_ratio_num as u128;
    let ratio_den = size_ratio_den.max(1) as u128;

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
        let n = part_files.len();

        // Single standalone Unseq file in a partition: rewrite 1:1 into a clean Seq file.
        if n == 1 {
            if !part_files[0].is_seq {
                tasks.push(CompactionTask {
                    partition_id,
                    is_cross_space: true,
                    input_files: part_files,
                });
            }
            continue;
        }
        if n < min_files {
            continue;
        }

        // Scan from newest to oldest, picking the earliest `start` (largest justified suffix)
        // where all files other than the single largest file in `part_files[start..]` reach
        // at least `size_ratio_num / size_ratio_den` of that largest file.
        let mut suffix_sum: u128 = 0;
        let mut suffix_max: u128 = 0;
        let mut best_start: Option<usize> = None;

        for idx in (0..n).rev() {
            let sz = part_files[idx].file_size as u128;
            suffix_sum += sz;
            if sz > suffix_max {
                suffix_max = sz;
            }
            let count = n - idx;
            if count >= min_files {
                let other_bytes = suffix_sum - suffix_max;
                if other_bytes * ratio_den >= suffix_max * ratio_num {
                    best_start = Some(idx);
                }
            }
        }

        if let Some(start) = best_start {
            let selected: Vec<FileMeta> = part_files.drain(start..).collect();
            let is_cross_space = selected.iter().any(|f| !f.is_seq);
            tasks.push(CompactionTask {
                partition_id,
                is_cross_space,
                input_files: selected,
            });
        }
    }
    tasks
}

/// Plans full-partition compaction tasks (used by explicit administrative `compact_full()` /
/// `POST /api/v1/admin/compact`): compacts every partition that has any Unseq file or at least
/// `inner_min_files` files down to a single clean Seq `.rxf` file per partition.
pub fn plan_full_compactions(
    files: &BTreeMap<u64, FileMeta>,
    inner_min_files: usize,
) -> Vec<CompactionTask> {
    let min_files = inner_min_files.max(2);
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
        } else if part_files.len() >= min_files {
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
///    each device directly into `RxfWriter`, grouping columns with identical timestamp sets together
///    without ever zero-padding sparse columns.
///
/// Peak RAM is `O(1 device)` instead of `O(entire partition)`.
/// Returns `(Option<FileMeta>, rows_dropped, peak_compaction_bytes)`. Returns `None` if all rows were purged.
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
            let entry = dev_plan
                .entry(dev_id)
                .or_default()
                .entry(col_id)
                .or_insert_with(|| (dt, Vec::new()));
            entry.0 = dt;
            entry.1.push(file_idx);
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
                if col_data.data_type() != dt {
                    rows_dropped += ts_vec.len();
                    continue;
                }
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

        // Group columns sharing identical timestamp vectors into one DeviceBatch (dense fast-path),
        // keeping sparse columns in separate batches with ZERO 0-padding.
        let mut groups: Vec<(Vec<Timestamp>, Vec<(ColumnId, ColumnData)>)> = Vec::new();
        for (col_id, (dt, pts)) in col_merged {
            let (ts_vec, col_data) = materialize_column_exact(dt, pts);
            if ts_vec.is_empty() {
                continue;
            }
            min_time = min_time.min(ts_vec[0]);
            max_time = max_time.max(*ts_vec.last().unwrap());
            if let Some(group) = groups.iter_mut().find(|(gts, _)| *gts == ts_vec) {
                group.1.push((col_id, col_data));
            } else {
                groups.push((ts_vec, vec![(col_id, col_data)]));
            }
        }

        if groups.is_empty() {
            continue;
        }

        if writer.is_none() {
            if let Some(parent) = full_path.parent() {
                fs::create_dir_all(parent)?;
            }
            writer = Some(RxfWriter::create_atomic(&full_path, rxf_options.clone())?);
        }
        let w = writer.as_mut().unwrap();
        for (timestamps, columns) in groups {
            let batch = DeviceBatch {
                device_id,
                timestamps,
                columns,
            };
            w.write_device_batch(&batch)?;
        }
        drop(dev_reservations);
        // `groups`, per-device buffers, and CompactionPool reservations are released before next device!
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

/// Converts a column's exact `(timestamp -> point)` map into `(Vec<Timestamp>, ColumnData)`
/// without inserting any synthetic or zero-padded values.
fn materialize_column_exact(
    dt: DataType,
    pts: BTreeMap<Timestamp, ColumnDataPoint>,
) -> (Vec<Timestamp>, ColumnData) {
    let mut timestamps = Vec::with_capacity(pts.len());
    match dt {
        DataType::Boolean => {
            let mut vals = Vec::with_capacity(pts.len());
            for (t, pt) in pts {
                if let ColumnDataPoint::Bool(x) = pt {
                    timestamps.push(t);
                    vals.push(x);
                }
            }
            (timestamps, ColumnData::Bool(vals))
        }
        DataType::Int32 => {
            let mut vals = Vec::with_capacity(pts.len());
            for (t, pt) in pts {
                if let ColumnDataPoint::Int32(x) = pt {
                    timestamps.push(t);
                    vals.push(x);
                }
            }
            (timestamps, ColumnData::Int32(vals))
        }
        DataType::Int64 => {
            let mut vals = Vec::with_capacity(pts.len());
            for (t, pt) in pts {
                if let ColumnDataPoint::Int64(x) = pt {
                    timestamps.push(t);
                    vals.push(x);
                }
            }
            (timestamps, ColumnData::Int64(vals))
        }
        DataType::Float32 => {
            let mut vals = Vec::with_capacity(pts.len());
            for (t, pt) in pts {
                if let ColumnDataPoint::Float32(x) = pt {
                    timestamps.push(t);
                    vals.push(x);
                }
            }
            (timestamps, ColumnData::Float32(vals))
        }
        DataType::Float64 => {
            let mut vals = Vec::with_capacity(pts.len());
            for (t, pt) in pts {
                if let ColumnDataPoint::Float64(x) = pt {
                    timestamps.push(t);
                    vals.push(x);
                }
            }
            (timestamps, ColumnData::Float64(vals))
        }
        DataType::String => {
            let mut vals = Vec::with_capacity(pts.len());
            for (t, pt) in pts {
                if let ColumnDataPoint::String(x) = pt {
                    timestamps.push(t);
                    vals.push(x);
                }
            }
            (timestamps, ColumnData::String(vals))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_file(file_id: u64, partition_id: i64, is_seq: bool, file_size: u64) -> FileMeta {
        FileMeta {
            file_id,
            partition_id,
            is_seq,
            min_time: (file_id as i64) * 1000,
            max_time: (file_id as i64) * 1000 + 999,
            file_size,
            rel_path: format!(
                "p_{partition_id}/{}_{file_id:06}.rxf",
                if is_seq { "seq" } else { "unseq" }
            ),
        }
    }

    fn to_map(metas: Vec<FileMeta>) -> BTreeMap<u64, FileMeta> {
        metas.into_iter().map(|m| (m.file_id, m)).collect()
    }

    const MB: u64 = 1024 * 1024;
    const KB: u64 = 1024;

    #[test]
    fn test_f6_plan_tiered_merges_small_files_without_rewriting_large_file() {
        // 1 big (100M) + 3 small (2M each): merge only the 3 small files, never rewrite 100M.
        let files = to_map(vec![
            mk_file(1, 0, true, 100 * MB),
            mk_file(2, 0, true, 2 * MB),
            mk_file(3, 0, true, 2 * MB),
            mk_file(4, 0, true, 2 * MB),
        ]);
        let tasks = plan_compactions(&files, 2);
        assert_eq!(tasks.len(), 1);
        assert!(!tasks[0].is_cross_space);
        let ids: Vec<u64> = tasks[0].input_files.iter().map(|f| f.file_id).collect();
        assert_eq!(ids, vec![2, 3, 4]);

        // 1 big (100M) + 1 small (2M): below 50% ratio, skip compaction entirely.
        let two_files = to_map(vec![
            mk_file(1, 0, true, 100 * MB),
            mk_file(2, 0, true, 2 * MB),
        ]);
        assert!(plan_compactions(&two_files, 2).is_empty());

        // 3 tiers [100M, 20M, 1M, 1M]: only merge [1M, 1M], protecting both 100M and 20M.
        let three_tiers = to_map(vec![
            mk_file(1, 0, true, 100 * MB),
            mk_file(2, 0, true, 20 * MB),
            mk_file(3, 0, true, MB),
            mk_file(4, 0, true, MB),
        ]);
        let tasks = plan_compactions(&three_tiers, 2);
        assert_eq!(tasks.len(), 1);
        let ids: Vec<u64> = tasks[0].input_files.iter().map(|f| f.file_id).collect();
        assert_eq!(ids, vec![3, 4]);
    }

    #[test]
    fn test_f6_plan_tiered_merges_into_large_file_when_ratio_reached() {
        // [100M, 20M, 20M]: other=40M < 50M (50% of 100M), so merge only [20M, 20M].
        let below = to_map(vec![
            mk_file(1, 0, true, 100 * MB),
            mk_file(2, 0, true, 20 * MB),
            mk_file(3, 0, true, 20 * MB),
        ]);
        let tasks = plan_compactions(&below, 2);
        assert_eq!(tasks.len(), 1);
        let ids: Vec<u64> = tasks[0].input_files.iter().map(|f| f.file_id).collect();
        assert_eq!(ids, vec![2, 3]);

        // [100M, 30M, 20M]: other=50M == 50% of 100M -> fold into 100M!
        let reached = to_map(vec![
            mk_file(1, 0, true, 100 * MB),
            mk_file(2, 0, true, 30 * MB),
            mk_file(3, 0, true, 20 * MB),
        ]);
        let tasks = plan_compactions(&reached, 2);
        assert_eq!(tasks.len(), 1);
        let ids: Vec<u64> = tasks[0].input_files.iter().map(|f| f.file_id).collect();
        assert_eq!(ids, vec![1, 2, 3]);
    }

    #[test]
    fn test_f6_plan_tiered_tiny_tail_unseq_and_suffix_order() {
        // Tiny newest file [100M, 2M, 2M, 2M, 100K] must not block merging the 2M tier,
        // and must keep a contiguous file_id suffix.
        let tiny_tail = to_map(vec![
            mk_file(1, 0, true, 100 * MB),
            mk_file(2, 0, true, 2 * MB),
            mk_file(3, 0, true, 2 * MB),
            mk_file(4, 0, false, 2 * MB),
            mk_file(5, 0, true, 100 * KB),
        ]);
        let tasks = plan_compactions(&tiny_tail, 2);
        assert_eq!(tasks.len(), 1);
        assert!(tasks[0].is_cross_space);
        let ids: Vec<u64> = tasks[0].input_files.iter().map(|f| f.file_id).collect();
        assert_eq!(ids, vec![2, 3, 4, 5]);

        // Older tiny file before a large file [10K, 10M, 10K, 10K] still protects 10M.
        let sandwich = to_map(vec![
            mk_file(1, 0, true, 10 * KB),
            mk_file(2, 0, true, 10 * MB),
            mk_file(3, 0, true, 10 * KB),
            mk_file(4, 0, true, 10 * KB),
        ]);
        let tasks = plan_compactions(&sandwich, 2);
        assert_eq!(tasks.len(), 1);
        let ids: Vec<u64> = tasks[0].input_files.iter().map(|f| f.file_id).collect();
        assert_eq!(ids, vec![3, 4]);

        // Standalone single unseq file in a partition compacts 1:1 into a clean seq file.
        let solo_unseq = to_map(vec![mk_file(1, 0, false, MB)]);
        let tasks = plan_compactions(&solo_unseq, 2);
        assert_eq!(tasks.len(), 1);
        assert!(tasks[0].is_cross_space);
        assert_eq!(tasks[0].input_files.len(), 1);
    }

    #[test]
    fn test_f6_plan_full_compactions_compacts_entire_partition() {
        // Tiered skips [100M, 20M, 1M], while full compaction merges all 3 into 1.
        let tiered_idle = to_map(vec![
            mk_file(1, 0, true, 100 * MB),
            mk_file(2, 0, true, 20 * MB),
            mk_file(3, 0, true, MB),
        ]);
        assert!(plan_compactions(&tiered_idle, 2).is_empty());
        let full = plan_full_compactions(&tiered_idle, 2);
        assert_eq!(full.len(), 1);
        let ids: Vec<u64> = full[0].input_files.iter().map(|f| f.file_id).collect();
        assert_eq!(ids, vec![1, 2, 3]);

        // 29 files across 2 partitions (like E5-C): full compaction collapses all 29 into 2 outputs.
        let mut many = Vec::new();
        for i in 1..=15u64 {
            let sz = if i == 1 { 80 * MB } else { 2 * MB };
            many.push(mk_file(i, 0, i % 3 != 0, sz));
        }
        for i in 16..=29u64 {
            let sz = if i == 16 { 80 * MB } else { 2 * MB };
            many.push(mk_file(i, 86_400_000, i % 4 != 0, sz));
        }
        let full_many = plan_full_compactions(&to_map(many), 2);
        assert_eq!(full_many.len(), 2);
        assert_eq!(full_many[0].input_files.len(), 15);
        assert_eq!(full_many[1].input_files.len(), 14);
        assert!(full_many[0].is_cross_space);
        assert!(full_many[1].is_cross_space);
    }
}
