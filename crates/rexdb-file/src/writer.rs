use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use rexdb_common::{ColumnId, DeviceId, Result, RexError, Timestamp};
use rexdb_encoding::{
    alp::{encode_f32_alp, encode_f64_alp},
    boolean::encode_booleans,
    compress_block,
    dictionary::encode_strings_dict,
    integer::{encode_i32_for, encode_i64_for},
    timestamp::encode_timestamps,
    CompressionType, EncodingType,
};

use crate::column::{ColumnData, DeviceBatch};
use crate::format::{
    align_bucket, encode_rollup_buckets_columnar, ChunkMeta, FileFooter, FileHeader,
    PageStatistics, RollupBucket, RollupGranularity, RollupMeta,
};

#[derive(Debug, Clone)]
pub struct RxfWriteOptions {
    pub max_page_rows: usize,
    /// Optional time-aligned page splitting boundary in ms (e.g. 900_000 for 15m).
    pub page_align_interval_ms: Option<i64>,
    /// Minimum rows accumulated before aligning a page split (prevents tiny page fragmentation).
    pub min_aligned_page_rows: usize,
    pub compression: CompressionType,
    /// Generate embedded 1m and 15m rollup blocks in-flight during flush.
    pub enable_rollups: bool,
    pub tz_offset_ms: i64,
}

impl Default for RxfWriteOptions {
    fn default() -> Self {
        Self {
            max_page_rows: 4096,
            page_align_interval_ms: Some(900_000), // 15m alignment for energy domain
            min_aligned_page_rows: 1024,
            compression: CompressionType::Lz4,
            enable_rollups: true,
            tz_offset_ms: 8 * 3_600_000, // Asia/Shanghai UTC+8 default
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RxfWriteStats {
    pub raw_binary_bytes: usize,
    pub data_region_bytes: usize,
    pub rollup_region_bytes: usize,
    pub index_region_bytes: usize,
    pub total_file_bytes: usize,
    pub total_points: usize,
}

impl RxfWriteStats {
    pub fn compression_ratio(&self) -> f64 {
        if self.total_file_bytes == 0 {
            0.0
        } else {
            self.raw_binary_bytes as f64 / self.total_file_bytes as f64
        }
    }

    pub fn data_only_compression_ratio(&self) -> f64 {
        if self.data_region_bytes == 0 {
            0.0
        } else {
            self.raw_binary_bytes as f64 / self.data_region_bytes as f64
        }
    }
}

pub struct RxfWriter {
    tmp_path: PathBuf,
    rollup_tmp_path: PathBuf,
    final_path: PathBuf,
    writer: Option<BufWriter<File>>,
    rollup_writer: Option<BufWriter<File>>,
    rollup_bytes_written: u64,
    options: RxfWriteOptions,
    offset: u64,
    min_time: Timestamp,
    max_time: Timestamp,
    devices_seen: HashSet<DeviceId>,
    chunks: Vec<ChunkMeta>,
    rollup_metas: Vec<RollupMeta>,
    raw_binary_bytes: usize,
    data_region_bytes: usize,
    total_points: usize,
    finished: bool,
}

impl Drop for RxfWriter {
    fn drop(&mut self) {
        if !self.finished {
            drop(self.rollup_writer.take());
            drop(self.writer.take());
            let _ = fs::remove_file(&self.rollup_tmp_path);
            let _ = fs::remove_file(&self.tmp_path);
        }
    }
}

impl RxfWriter {
    /// Creates an atomic `.rxf` writer (writes to `<path>.tmp`, fsyncs, and renames on `finish`).
    pub fn create_atomic(final_path: impl AsRef<Path>, options: RxfWriteOptions) -> Result<Self> {
        let final_path = final_path.as_ref().to_path_buf();
        let mut tmp_os = final_path.as_os_str().to_os_string();
        tmp_os.push(".tmp");
        let tmp_path = PathBuf::from(tmp_os);

        let mut rollup_os = final_path.as_os_str().to_os_string();
        rollup_os.push(".rollup.tmp");
        let rollup_tmp_path = PathBuf::from(rollup_os);

        if let Some(parent) = final_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        let file = File::create(&tmp_path)?;
        let mut writer = BufWriter::with_capacity(256 * 1024, file);
        let header = FileHeader::new(0);
        let header_bytes = header.to_bytes();
        writer.write_all(&header_bytes)?;

        Ok(Self {
            tmp_path,
            rollup_tmp_path,
            final_path,
            writer: Some(writer),
            rollup_writer: None,
            rollup_bytes_written: 0,
            options,
            offset: header_bytes.len() as u64,
            min_time: i64::MAX,
            max_time: i64::MIN,
            devices_seen: HashSet::new(),
            chunks: Vec::new(),
            rollup_metas: Vec::new(),
            raw_binary_bytes: 0,
            data_region_bytes: 0,
            total_points: 0,
            finished: false,
        })
    }

    /// Writes an aligned `DeviceBatch` (timestamps must be sorted ascending).
    /// Multiple batches for the same `device_id` are supported cleanly.
    pub fn write_device_batch(&mut self, batch: &DeviceBatch) -> Result<()> {
        let row_count = batch.timestamps.len();
        if row_count == 0 {
            return Ok(());
        }
        for (_, col) in &batch.columns {
            if col.len() != row_count {
                return Err(RexError::SchemaMismatch(format!(
                    "Column length {} != timestamp length {}",
                    col.len(),
                    row_count
                )));
            }
        }

        self.raw_binary_bytes += batch.raw_byte_size();
        self.total_points += row_count * batch.columns.len();
        self.devices_seen.insert(batch.device_id);

        let t_first = batch.timestamps[0];
        let t_last = batch.timestamps[row_count - 1];
        if t_first < self.min_time {
            self.min_time = t_first;
        }
        if t_last > self.max_time {
            self.max_time = t_last;
        }

        // Compute page split ranges (respecting max_page_rows and optional time-aligned boundary)
        let ranges = self.compute_page_ranges(&batch.timestamps);

        // 1. Write shared TimeColumnChunk once for this batch
        let time_chunk_offset = self.offset;
        for &(start, end) in &ranges {
            let ts_slice = &batch.timestamps[start..end];
            let mut raw_enc = Vec::new();
            encode_timestamps(ts_slice, &mut raw_enc);
            let payload = compress_block(&raw_enc, self.options.compression);
            let mut stats = PageStatistics::empty();
            stats.count = ts_slice.len() as u64;
            stats.min_t = ts_slice[0];
            stats.max_t = ts_slice[ts_slice.len() - 1];
            self.write_page(
                ts_slice.len() as u32,
                EncodingType::DeltaBitPack,
                self.options.compression,
                &stats,
                &payload,
            )?;
        }
        let time_chunk_len = self.offset - time_chunk_offset;

        // 2. Write each ValueColumnChunk + collect in-flight 1m & 15m rollups
        for (col_id, col_data) in &batch.columns {
            let val_chunk_offset = self.offset;
            let mut chunk_stats = PageStatistics::empty();

            for &(start, end) in &ranges {
                let ts_slice = &batch.timestamps[start..end];
                let (enc_type, raw_enc, page_stats) = encode_column_slice(ts_slice, col_data, start, end);
                chunk_stats.merge(&page_stats);
                let payload = compress_block(&raw_enc, self.options.compression);
                self.write_page(
                    (end - start) as u32,
                    enc_type,
                    self.options.compression,
                    &page_stats,
                    &payload,
                )?;
            }

            let val_chunk_len = self.offset - val_chunk_offset;
            self.chunks.push(ChunkMeta {
                device_id: batch.device_id,
                col_id: *col_id,
                data_type: col_data.data_type(),
                time_chunk_offset,
                time_chunk_len,
                val_chunk_offset,
                val_chunk_len,
                page_count: ranges.len() as u32,
                stats: chunk_stats,
            });

            // Compute and immediately stream-spill compressed 1m & 15m rollups (O(1) RAM)
            if self.options.enable_rollups && col_data.is_numeric() {
                let r1m = build_rollups(
                    &batch.timestamps,
                    col_data,
                    RollupGranularity::OneMin.as_ms(),
                    self.options.tz_offset_ms,
                );
                let r15m = crate::format::merge_rollup_buckets(
                    &r1m,
                    RollupGranularity::FifteenMin.as_ms(),
                    self.options.tz_offset_ms,
                );
                self.append_rollup_block(
                    batch.device_id,
                    *col_id,
                    RollupGranularity::OneMin,
                    &r1m,
                )?;
                self.append_rollup_block(
                    batch.device_id,
                    *col_id,
                    RollupGranularity::FifteenMin,
                    &r15m,
                )?;
            }
        }

        self.data_region_bytes = (self.offset as usize) - crate::format::FILE_HEADER_SIZE;
        Ok(())
    }

    fn compute_page_ranges(&self, timestamps: &[Timestamp]) -> Vec<(usize, usize)> {
        let mut ranges = Vec::new();
        let n = timestamps.len();
        let mut start = 0usize;

        while start < n {
            let max_end = (start + self.options.max_page_rows).min(n);
            let mut end = max_end;

            if let Some(align_ms) = self.options.page_align_interval_ms {
                let min_split = start + self.options.min_aligned_page_rows;
                if min_split < max_end {
                    let prev_bucket =
                        align_bucket(timestamps[min_split - 1], align_ms, self.options.tz_offset_ms);
                    for i in min_split..max_end {
                        let b = align_bucket(timestamps[i], align_ms, self.options.tz_offset_ms);
                        if b != prev_bucket {
                            end = i;
                            break;
                        }
                    }
                }
            }

            ranges.push((start, end));
            start = end;
        }
        ranges
    }

    fn write_page(
        &mut self,
        row_count: u32,
        encoding: EncodingType,
        compression: CompressionType,
        stats: &PageStatistics,
        payload: &[u8],
    ) -> Result<()> {
        let crc = crc32fast::hash(payload);
        let mut hdr = [0u8; 16];
        hdr[0..4].copy_from_slice(&row_count.to_le_bytes());
        hdr[4] = encoding as u8;
        hdr[5] = compression as u8;
        hdr[8..12].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        hdr[12..16].copy_from_slice(&crc.to_le_bytes());

        let w = self.writer.as_mut().expect("RxfWriter active");
        w.write_all(&hdr)?;
        w.write_all(&stats.to_bytes())?;
        w.write_all(payload)?;
        self.offset += (16 + crate::format::PAGE_STATS_SIZE + payload.len()) as u64;
        Ok(())
    }

    fn append_rollup_block(
        &mut self,
        device_id: DeviceId,
        col_id: ColumnId,
        gran: RollupGranularity,
        buckets: &[RollupBucket],
    ) -> Result<()> {
        if self.rollup_writer.is_none() {
            let rf = File::create(&self.rollup_tmp_path)?;
            self.rollup_writer = Some(BufWriter::with_capacity(64 * 1024, rf));
        }
        let columnar_encoded = encode_rollup_buckets_columnar(buckets);
        let compressed = compress_block(&columnar_encoded, self.options.compression);
        let crc = crc32fast::hash(&compressed);
        let rel_offset = self.rollup_bytes_written;

        let mut hdr = [0u8; 12];
        hdr[0..4].copy_from_slice(&(buckets.len() as u32).to_le_bytes());
        hdr[4] = self.options.compression as u8;
        hdr[8..12].copy_from_slice(&crc.to_le_bytes());
        let rw = self.rollup_writer.as_mut().unwrap();
        rw.write_all(&hdr)?;
        rw.write_all(&compressed)?;

        let entry_len = (12 + compressed.len()) as u64;
        self.rollup_bytes_written += entry_len;
        self.rollup_metas.push(RollupMeta {
            device_id,
            col_id,
            granularity_ms: gran.as_ms(),
            offset: rel_offset,
            length: entry_len,
            bucket_count: buckets.len() as u32,
        });
        Ok(())
    }

    /// Writes columnar `RollupRegion`, `IndexRegion`, and 64B `FileFooter`, fsyncs, and atomically renames `.tmp` -> `.rxf`.
    pub fn finish(mut self) -> Result<RxfWriteStats> {
        // 1. Stream-copy compressed RollupRegion from temporary sidecar into .rxf.tmp
        let rollup_start = self.offset;
        if let Some(mut rw) = self.rollup_writer.take() {
            rw.flush()?;
            drop(rw);
            let mut rollup_in = File::open(&self.rollup_tmp_path)?;
            let w = self.writer.as_mut().expect("RxfWriter active");
            io::copy(&mut rollup_in, w)?;
            drop(rollup_in);
            let _ = fs::remove_file(&self.rollup_tmp_path);
            self.offset += self.rollup_bytes_written;
        }
        for r in &mut self.rollup_metas {
            r.offset += rollup_start;
        }
        let rollup_region_bytes = self.rollup_bytes_written as usize;

        // 2. Write IndexRegion (compressed ChunkMeta + RollupMeta table)
        let index_offset = self.offset;
        let mut idx_raw = Vec::new();
        idx_raw.extend_from_slice(&(self.chunks.len() as u32).to_le_bytes());
        for c in &self.chunks {
            idx_raw.extend_from_slice(&c.device_id.to_le_bytes());
            idx_raw.extend_from_slice(&c.col_id.to_le_bytes());
            idx_raw.push(c.data_type as u8);
            idx_raw.push(0); // padding
            idx_raw.extend_from_slice(&c.time_chunk_offset.to_le_bytes());
            idx_raw.extend_from_slice(&c.time_chunk_len.to_le_bytes());
            idx_raw.extend_from_slice(&c.val_chunk_offset.to_le_bytes());
            idx_raw.extend_from_slice(&c.val_chunk_len.to_le_bytes());
            idx_raw.extend_from_slice(&c.page_count.to_le_bytes());
            idx_raw.extend_from_slice(&c.stats.to_bytes());
        }
        idx_raw.extend_from_slice(&(self.rollup_metas.len() as u32).to_le_bytes());
        for r in &self.rollup_metas {
            idx_raw.extend_from_slice(&r.device_id.to_le_bytes());
            idx_raw.extend_from_slice(&r.col_id.to_le_bytes());
            idx_raw.extend_from_slice(&r.granularity_ms.to_le_bytes());
            idx_raw.extend_from_slice(&r.offset.to_le_bytes());
            idx_raw.extend_from_slice(&r.length.to_le_bytes());
            idx_raw.extend_from_slice(&r.bucket_count.to_le_bytes());
        }
        let idx_compressed = compress_block(&idx_raw, CompressionType::Lz4);
        let idx_crc = crc32fast::hash(&idx_compressed);
        {
            let w = self.writer.as_mut().expect("RxfWriter active");
            w.write_all(&idx_crc.to_le_bytes())?;
            w.write_all(&idx_compressed)?;
        }
        let index_len = (4 + idx_compressed.len()) as u64;
        self.offset += index_len;

        // 3. Write 64B FileFooter
        let footer = FileFooter {
            index_offset,
            index_len,
            min_time: if self.min_time == i64::MAX { 0 } else { self.min_time },
            max_time: if self.max_time == i64::MIN { 0 } else { self.max_time },
            template_ver: 1,
            device_count: self.devices_seen.len() as u32,
            flags: 0,
        };
        let footer_bytes = footer.to_bytes();
        {
            let w = self.writer.as_mut().expect("RxfWriter active");
            w.write_all(&footer_bytes)?;
        }
        self.offset += footer_bytes.len() as u64;

        // Flush, fsync, and atomically rename .tmp -> .rxf
        let file = self
            .writer
            .take()
            .expect("RxfWriter active")
            .into_inner()
            .map_err(|e| e.into_error())?;
        file.sync_all()?;
        drop(file);
        fs::rename(&self.tmp_path, &self.final_path)?;
        self.finished = true;
        #[cfg(unix)]
        if let Some(parent) = self.final_path.parent() {
            if let Ok(dir_file) = std::fs::File::open(parent) {
                let _ = dir_file.sync_all();
            }
        }

        Ok(RxfWriteStats {
            raw_binary_bytes: self.raw_binary_bytes,
            data_region_bytes: self.data_region_bytes,
            rollup_region_bytes,
            index_region_bytes: index_len as usize,
            total_file_bytes: self.offset as usize,
            total_points: self.total_points,
        })
    }
}

fn encode_column_slice(
    ts: &[Timestamp],
    col: &ColumnData,
    start: usize,
    end: usize,
) -> (EncodingType, Vec<u8>, PageStatistics) {
    let mut out = Vec::new();
    let mut stats = PageStatistics::empty();
    let len = end - start;

    match col {
        ColumnData::Bool(v) => {
            let slice = &v[start..end];
            encode_booleans(slice, &mut out);
            stats.count = len as u64;
            stats.min_t = ts[0];
            stats.max_t = ts[len - 1];
            (EncodingType::BoolBitPack, out, stats)
        }
        ColumnData::Int32(v) => {
            let slice = &v[start..end];
            encode_i32_for(slice, &mut out);
            for (i, &val) in slice.iter().enumerate() {
                stats.update(ts[i], val as f64);
            }
            (EncodingType::ForBitPack, out, stats)
        }
        ColumnData::Int64(v) => {
            let slice = &v[start..end];
            encode_i64_for(slice, &mut out);
            for (i, &val) in slice.iter().enumerate() {
                stats.update(ts[i], val as f64);
            }
            (EncodingType::ForBitPack, out, stats)
        }
        ColumnData::Float32(v) => {
            let slice = &v[start..end];
            encode_f32_alp(slice, &mut out);
            for (i, &val) in slice.iter().enumerate() {
                stats.update(ts[i], val as f64);
            }
            (EncodingType::Alp, out, stats)
        }
        ColumnData::Float64(v) => {
            let slice = &v[start..end];
            encode_f64_alp(slice, &mut out);
            for (i, &val) in slice.iter().enumerate() {
                stats.update(ts[i], val);
            }
            (EncodingType::Alp, out, stats)
        }
        ColumnData::String(v) => {
            let slice = &v[start..end];
            encode_strings_dict(slice, &mut out);
            stats.count = len as u64;
            stats.min_t = ts[0];
            stats.max_t = ts[len - 1];
            (EncodingType::Dictionary, out, stats)
        }
    }
}

fn build_rollups(
    timestamps: &[Timestamp],
    col: &ColumnData,
    granularity_ms: i64,
    tz_offset_ms: i64,
) -> Vec<RollupBucket> {
    let mut map: BTreeMap<Timestamp, RollupBucket> = BTreeMap::new();
    for (i, &ts) in timestamps.iter().enumerate() {
        if let Some(val) = col.numeric_at(i) {
            let b_ts = align_bucket(ts, granularity_ms, tz_offset_ms);
            map.entry(b_ts)
                .and_modify(|b| b.update(ts, val))
                .or_insert_with(|| RollupBucket::new(b_ts, ts, val));
        }
    }
    map.into_values().collect()
}
