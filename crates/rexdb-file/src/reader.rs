use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::path::Path;
#[cfg(windows)]
use std::sync::Mutex;

use rexdb_common::{ColumnId, DataType, DeviceId, Result, RexError, Timestamp};
use rexdb_encoding::{
    alp::{decode_f32_alp, decode_f64_alp},
    boolean::decode_booleans,
    decompress_block,
    dictionary::decode_strings_dict,
    integer::{decode_i32_for, decode_i64_for},
    timestamp::decode_timestamps,
    CompressionType, EncodingType,
};

use crate::column::ColumnData;
use crate::format::{
    decode_rollup_buckets_columnar, merge_rollup_buckets, ChunkMeta, FileFooter, FileHeader,
    PageStatistics, RollupBucket, RollupGranularity, RollupMeta, FILE_FOOTER_SIZE,
    FILE_HEADER_SIZE, PAGE_STATS_SIZE,
};

/// Thread-safe, `pread`-backed `.rxf` reader that can be shared across concurrent queries via `Arc<RxfReader>`.
pub struct RxfReader {
    file: File,
    /// On Windows, `seek_read` mutates the file pointer; serialize seeks per-file.
    /// On Unix, `read_exact_at` is true lock-free `pread`.
    #[cfg(windows)]
    io_lock: Mutex<()>,
    pub footer: FileFooter,
    chunk_map: HashMap<(DeviceId, ColumnId), Vec<ChunkMeta>>,
    rollup_map: HashMap<(DeviceId, ColumnId, i64), Vec<RollupMeta>>,
    index_mem_bytes: usize,
}

impl RxfReader {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let file = File::open(path)?;
        let file_len = file.metadata()?.len();
        if file_len < (FILE_HEADER_SIZE + FILE_FOOTER_SIZE) as u64 {
            return Err(RexError::InvalidFormat("RXF file too small".into()));
        }

        // 1. Validate 16B FileHeader
        let mut hdr_buf = [0u8; FILE_HEADER_SIZE];
        read_exact_at_file(&file, &mut hdr_buf, 0)?;
        let _header = FileHeader::from_bytes(&hdr_buf)?;

        // 2. Read & verify 64B FileFooter
        let footer_off = file_len - FILE_FOOTER_SIZE as u64;
        let mut ftr_buf = [0u8; FILE_FOOTER_SIZE];
        read_exact_at_file(&file, &mut ftr_buf, footer_off)?;
        let footer = FileFooter::from_bytes(&ftr_buf)?;

        // 3. Load & verify IndexRegion
        if footer.index_offset.saturating_add(footer.index_len) > footer_off {
            return Err(RexError::InvalidFormat("IndexRegion out of file bounds".into()));
        }
        let mut idx_buf = vec![0u8; footer.index_len as usize];
        read_exact_at_file(&file, &mut idx_buf, footer.index_offset)?;
        if idx_buf.len() < 4 {
            return Err(RexError::InvalidFormat("IndexRegion truncated".into()));
        }
        let expected_crc = u32::from_le_bytes(idx_buf[0..4].try_into().unwrap());
        let actual_crc = crc32fast::hash(&idx_buf[4..]);
        if expected_crc != actual_crc {
            return Err(RexError::ChecksumMismatch {
                expected: expected_crc,
                actual: actual_crc,
            });
        }
        let idx_raw = decompress_block(&idx_buf[4..], CompressionType::Lz4)?;
        let (chunk_map, rollup_map) = parse_index(&idx_raw)?;

        let chunk_entries: usize = chunk_map.values().map(|v| v.len()).sum();
        let rollup_entries: usize = rollup_map.values().map(|v| v.len()).sum();
        let index_mem_bytes = chunk_entries * std::mem::size_of::<ChunkMeta>()
            + rollup_entries * std::mem::size_of::<RollupMeta>()
            + chunk_map.len() * 48
            + rollup_map.len() * 48
            + 256;

        Ok(Self {
            file,
            #[cfg(windows)]
            io_lock: Mutex::new(()),
            footer,
            chunk_map,
            rollup_map,
            index_mem_bytes,
        })
    }

    /// Estimated heap bytes held by this reader's cached index structures.
    pub fn index_memory_bytes(&self) -> usize {
        self.index_mem_bytes
    }

    fn read_at_exact(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        #[cfg(windows)]
        let _guard = self.io_lock.lock().unwrap();
        read_exact_at_file(&self.file, buf, offset)
    }

    /// Zero-decode `LAST(col)` directly from ChunkStatistics across all batches for this device!
    pub fn read_last_value(&self, device_id: DeviceId, col_id: ColumnId) -> Option<(Timestamp, f64)> {
        let metas = self.chunk_map.get(&(device_id, col_id))?;
        let mut merged = PageStatistics::empty();
        for m in metas {
            merged.merge(&m.stats);
        }
        if merged.count == 0 {
            None
        } else {
            Some((merged.max_t, merged.last_v))
        }
    }

    /// Zero-decode chunk-level statistics summary across all batches for this device.
    pub fn chunk_statistics(&self, device_id: DeviceId, col_id: ColumnId) -> Option<PageStatistics> {
        let metas = self.chunk_map.get(&(device_id, col_id))?;
        let mut merged = PageStatistics::empty();
        for m in metas {
            merged.merge(&m.stats);
        }
        if merged.count == 0 {
            None
        } else {
            Some(merged)
        }
    }

    /// Lists all `(device_id, col_id, data_type)` pairs present in this `.rxf` file.
    pub fn device_columns(&self) -> Vec<(DeviceId, ColumnId, DataType)> {
        let mut cols: Vec<(DeviceId, ColumnId, DataType)> = self
            .chunk_map
            .iter()
            .filter_map(|(&(dev_id, col_id), metas)| {
                metas.first().map(|m| (dev_id, col_id, m.data_type))
            })
            .collect();
        cols.sort_by_key(|&(d, c, _)| (d, c));
        cols
    }

    /// Reads pre-aggregated energy rollup buckets (`1m`, `5m`, `15m`, `1h`) directly from `RollupRegion`,
    /// merging across multiple batches for the same device without touching raw `DataRegion`.
    pub fn read_rollup(
        &self,
        device_id: DeviceId,
        col_id: ColumnId,
        granularity: RollupGranularity,
        start_ts: Timestamp,
        end_ts: Timestamp,
        tz_offset_ms: i64,
    ) -> Result<Vec<RollupBucket>> {
        if end_ts < self.footer.min_time || start_ts > self.footer.max_time {
            return Ok(Vec::new());
        }
        let base_gran = granularity.base_granularity();
        let Some(metas) = self.rollup_map.get(&(device_id, col_id, base_gran.as_ms())) else {
            return Ok(Vec::new());
        };

        let mut merged_map: BTreeMap<Timestamp, RollupBucket> = BTreeMap::new();

        for meta in metas {
            let mut buf = vec![0u8; meta.length as usize];
            self.read_at_exact(meta.offset, &mut buf)?;
            if buf.len() < 12 {
                return Err(RexError::InvalidFormat("Rollup entry truncated".into()));
            }
            let comp = CompressionType::from_u8(buf[4])
                .ok_or_else(|| RexError::InvalidFormat("Unknown rollup compression".into()))?;
            let expected_crc = u32::from_le_bytes(buf[8..12].try_into().unwrap());
            let actual_crc = crc32fast::hash(&buf[12..]);
            if expected_crc != actual_crc {
                return Err(RexError::ChecksumMismatch {
                    expected: expected_crc,
                    actual: actual_crc,
                });
            }

            let raw = decompress_block(&buf[12..], comp)?;
            let decoded = decode_rollup_buckets_columnar(&raw)?;
            for b in decoded {
                if b.last_ts >= start_ts && b.first_ts <= end_ts {
                    merged_map
                        .entry(b.bucket_ts)
                        .and_modify(|existing| existing.merge(&b))
                        .or_insert(b);
                }
            }
        }

        let base_buckets: Vec<RollupBucket> = merged_map.into_values().collect();
        if granularity == base_gran {
            Ok(base_buckets)
        } else {
            Ok(merge_rollup_buckets(
                &base_buckets,
                granularity.as_ms(),
                tz_offset_ms,
            ))
        }
    }

    /// Reads raw `(timestamps, ColumnData)` for a device/column within `[start_ts, end_ts]`,
    /// applying file-level, chunk-level, and page-level time pruning + CRC32 verification.
    pub fn read_device_range(
        &self,
        device_id: DeviceId,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<(Vec<Timestamp>, ColumnData)> {
        let Some(metas) = self.chunk_map.get(&(device_id, col_id)) else {
            return Err(RexError::SchemaMismatch(format!(
                "Chunk not found for device={device_id}, col={col_id}"
            )));
        };

        let dt = metas[0].data_type;
        let mut out_ts = Vec::new();
        let mut out_col = ColumnData::empty_of(dt);

        for meta in metas {
            // Chunk-level time pruning
            if end_ts < meta.stats.min_t || start_ts > meta.stats.max_t {
                continue;
            }

            let time_pages = self.read_raw_pages(meta.time_chunk_offset, meta.time_chunk_len)?;
            let val_pages = self.read_raw_pages(meta.val_chunk_offset, meta.val_chunk_len)?;
            if time_pages.len() != val_pages.len() {
                return Err(RexError::InvalidFormat("Time/Value page count mismatch".into()));
            }

            for (tp, vp) in time_pages.iter().zip(val_pages.iter()) {
                // Page-level time pruning
                if end_ts < tp.stats.min_t || start_ts > tp.stats.max_t {
                    continue;
                }
                let ts_raw = decompress_block(&tp.payload, tp.compression)?;
                let ts_vec = decode_timestamps(&ts_raw)?;

                let val_raw = decompress_block(&vp.payload, vp.compression)?;
                let val_col = decode_column_page(meta.data_type, vp.encoding, &val_raw)?;

                if tp.stats.min_t >= start_ts && tp.stats.max_t <= end_ts {
                    out_ts.extend(ts_vec);
                    out_col.extend_from(val_col);
                } else {
                    let lo = ts_vec.partition_point(|&t| t < start_ts);
                    let hi = ts_vec.partition_point(|&t| t <= end_ts);
                    if lo < hi {
                        out_ts.extend_from_slice(&ts_vec[lo..hi]);
                        out_col.extend_from(val_col.slice(lo, hi));
                    }
                }
            }
        }

        Ok((out_ts, out_col))
    }

    fn read_raw_pages(&self, offset: u64, len: u64) -> Result<Vec<RawPage>> {
        let mut buf = vec![0u8; len as usize];
        self.read_at_exact(offset, &mut buf)?;

        let mut pages = Vec::new();
        let mut pos = 0usize;
        while pos < buf.len() {
            if pos + 16 + PAGE_STATS_SIZE > buf.len() {
                return Err(RexError::InvalidFormat("Page header truncated".into()));
            }
            let encoding = EncodingType::from_u8(buf[pos + 4])
                .ok_or_else(|| RexError::InvalidFormat("Unknown page encoding".into()))?;
            let compression = CompressionType::from_u8(buf[pos + 5])
                .ok_or_else(|| RexError::InvalidFormat("Unknown page compression".into()))?;
            let payload_len = u32::from_le_bytes(buf[pos + 8..pos + 12].try_into().unwrap()) as usize;
            let expected_crc = u32::from_le_bytes(buf[pos + 12..pos + 16].try_into().unwrap());
            let stats = PageStatistics::from_bytes(&buf[pos + 16..pos + 16 + PAGE_STATS_SIZE])?;
            pos += 16 + PAGE_STATS_SIZE;

            if pos + payload_len > buf.len() {
                return Err(RexError::InvalidFormat("Page payload truncated".into()));
            }
            let payload = buf[pos..pos + payload_len].to_vec();
            let actual_crc = crc32fast::hash(&payload);
            if expected_crc != actual_crc {
                return Err(RexError::ChecksumMismatch {
                    expected: expected_crc,
                    actual: actual_crc,
                });
            }
            pos += payload_len;
            pages.push(RawPage {
                encoding,
                compression,
                stats,
                payload,
            });
        }
        Ok(pages)
    }
}

#[cfg(unix)]
fn read_exact_at_file(file: &File, buf: &mut [u8], offset: u64) -> Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)?;
    Ok(())
}

#[cfg(windows)]
fn read_exact_at_file(file: &File, buf: &mut [u8], mut offset: u64) -> Result<()> {
    use std::os::windows::fs::FileExt;
    let mut filled = 0usize;
    while filled < buf.len() {
        let n = file.seek_read(&mut buf[filled..], offset)?;
        if n == 0 {
            return Err(RexError::InvalidFormat(
                "Unexpected EOF during pread".into(),
            ));
        }
        filled += n;
        offset += n as u64;
    }
    Ok(())
}

struct RawPage {
    encoding: EncodingType,
    compression: CompressionType,
    stats: PageStatistics,
    payload: Vec<u8>,
}

fn decode_column_page(dt: DataType, enc: EncodingType, raw: &[u8]) -> Result<ColumnData> {
    match (dt, enc) {
        (DataType::Boolean, EncodingType::BoolBitPack) => Ok(ColumnData::Bool(decode_booleans(raw)?)),
        (DataType::Int32, EncodingType::ForBitPack) => Ok(ColumnData::Int32(decode_i32_for(raw)?)),
        (DataType::Int64, EncodingType::ForBitPack) => Ok(ColumnData::Int64(decode_i64_for(raw)?)),
        (DataType::Float32, EncodingType::Alp) => Ok(ColumnData::Float32(decode_f32_alp(raw)?)),
        (DataType::Float64, EncodingType::Alp) => Ok(ColumnData::Float64(decode_f64_alp(raw)?)),
        (DataType::String, EncodingType::Dictionary) => {
            Ok(ColumnData::String(decode_strings_dict(raw)?))
        }
        _ => Err(RexError::Decoding(format!(
            "Unsupported (DataType={dt:?}, Encoding={enc:?}) pair"
        ))),
    }
}

fn parse_index(
    raw: &[u8],
) -> Result<(
    HashMap<(DeviceId, ColumnId), Vec<ChunkMeta>>,
    HashMap<(DeviceId, ColumnId, i64), Vec<RollupMeta>>,
)> {
    let mut pos = 0usize;
    if pos + 4 > raw.len() {
        return Err(RexError::InvalidFormat("Index chunk count missing".into()));
    }
    let chunk_count = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;

    let chunk_entry_size = 48 + PAGE_STATS_SIZE;
    let mut chunk_map: HashMap<(DeviceId, ColumnId), Vec<ChunkMeta>> = HashMap::new();
    for _ in 0..chunk_count {
        if pos + chunk_entry_size > raw.len() {
            return Err(RexError::InvalidFormat("Index ChunkMeta truncated".into()));
        }
        let device_id = u64::from_le_bytes(raw[pos..pos + 8].try_into().unwrap());
        let col_id = u16::from_le_bytes(raw[pos + 8..pos + 10].try_into().unwrap());
        let data_type = DataType::from_u8(raw[pos + 10])
            .ok_or_else(|| RexError::InvalidFormat("Invalid DataType in index".into()))?;
        let time_chunk_offset = u64::from_le_bytes(raw[pos + 12..pos + 20].try_into().unwrap());
        let time_chunk_len = u64::from_le_bytes(raw[pos + 20..pos + 28].try_into().unwrap());
        let val_chunk_offset = u64::from_le_bytes(raw[pos + 28..pos + 36].try_into().unwrap());
        let val_chunk_len = u64::from_le_bytes(raw[pos + 36..pos + 44].try_into().unwrap());
        let page_count = u32::from_le_bytes(raw[pos + 44..pos + 48].try_into().unwrap());
        let stats = PageStatistics::from_bytes(&raw[pos + 48..pos + 48 + PAGE_STATS_SIZE])?;
        pos += chunk_entry_size;

        chunk_map.entry((device_id, col_id)).or_default().push(ChunkMeta {
            device_id,
            col_id,
            data_type,
            time_chunk_offset,
            time_chunk_len,
            val_chunk_offset,
            val_chunk_len,
            page_count,
            stats,
        });
    }

    if pos + 4 > raw.len() {
        return Err(RexError::InvalidFormat("Index rollup count missing".into()));
    }
    let rollup_count = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    let mut rollup_map: HashMap<(DeviceId, ColumnId, i64), Vec<RollupMeta>> = HashMap::new();
    for _ in 0..rollup_count {
        if pos + 38 > raw.len() {
            return Err(RexError::InvalidFormat("Index RollupMeta truncated".into()));
        }
        let device_id = u64::from_le_bytes(raw[pos..pos + 8].try_into().unwrap());
        let col_id = u16::from_le_bytes(raw[pos + 8..pos + 10].try_into().unwrap());
        let granularity_ms = i64::from_le_bytes(raw[pos + 10..pos + 18].try_into().unwrap());
        let offset = u64::from_le_bytes(raw[pos + 18..pos + 26].try_into().unwrap());
        let length = u64::from_le_bytes(raw[pos + 26..pos + 34].try_into().unwrap());
        let bucket_count = u32::from_le_bytes(raw[pos + 34..pos + 38].try_into().unwrap());
        pos += 38;

        rollup_map
            .entry((device_id, col_id, granularity_ms))
            .or_default()
            .push(RollupMeta {
                device_id,
                col_id,
                granularity_ms,
                offset,
                length,
                bucket_count,
            });
    }

    Ok((chunk_map, rollup_map))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column::DeviceBatch;
    use crate::writer::{RxfWriteOptions, RxfWriter};

    #[test]
    fn test_rxf_roundtrip_and_rollups() {
        let dir = std::env::temp_dir().join("rexdb_test_roundtrip");
        let path = dir.join("energy_test.rxf");

        // 2 hours at 5-second interval = 1440 rows
        let base_ts: i64 = 1_765_843_200_000; // aligned to 00:00:00 UTC+8
        let rows = 1440usize;
        let timestamps: Vec<i64> = (0..rows).map(|i| base_ts + (i as i64) * 5_000).collect();
        let power: Vec<f64> = (0..rows).map(|i| ((10000 + (i % 500)) as f64) / 100.0).collect();
        let energy: Vec<f64> = (0..rows).map(|i| 5000.0 + (i as f64) * 0.125).collect();
        let status: Vec<String> = (0..rows)
            .map(|i| if i < 1000 { "RUNNING" } else { "STANDBY" }.to_string())
            .collect();

        let batch = DeviceBatch {
            device_id: 1001,
            timestamps: timestamps.clone(),
            columns: vec![
                (0, ColumnData::Float64(power.clone())),
                (1, ColumnData::Float64(energy.clone())),
                (2, ColumnData::String(status.clone())),
            ],
        };

        let mut writer = RxfWriter::create_atomic(&path, RxfWriteOptions::default()).unwrap();
        writer.write_device_batch(&batch).unwrap();
        let stats = writer.finish().unwrap();
        assert!(
            stats.data_only_compression_ratio() > 5.0,
            "data ratio too low: {:.2}x",
            stats.data_only_compression_ratio()
        );
        assert!(
            stats.compression_ratio() > 5.0,
            "total ratio too low: {:.2}x (data={}, rollup={})",
            stats.compression_ratio(),
            stats.data_region_bytes,
            stats.rollup_region_bytes
        );

        let reader = RxfReader::open(&path).unwrap();
        assert_eq!(reader.footer.device_count, 1);

        // 1. Zero-decode LAST query
        let (last_t, last_p) = reader.read_last_value(1001, 0).unwrap();
        assert_eq!(last_t, *timestamps.last().unwrap());
        assert_eq!(last_p.to_bits(), power.last().unwrap().to_bits());

        // 2. Exact raw range query
        let (rt, rc) = reader
            .read_device_range(1001, 0, base_ts + 50_000, base_ts + 100_000)
            .unwrap();
        assert_eq!(rt.len(), 11);
        if let ColumnData::Float64(vals) = rc {
            assert_eq!(vals[0].to_bits(), power[10].to_bits());
            assert_eq!(vals[10].to_bits(), power[20].to_bits());
        } else {
            panic!("Expected Float64");
        }

        // 3. 1m, 5m, 15m, 1h Rollup queries
        let r1m = reader
            .read_rollup(1001, 0, RollupGranularity::OneMin, base_ts, base_ts + 7_200_000, 8 * 3_600_000)
            .unwrap();
        assert_eq!(r1m.len(), 120);

        let r5m = reader
            .read_rollup(1001, 0, RollupGranularity::FiveMin, base_ts, base_ts + 7_200_000, 8 * 3_600_000)
            .unwrap();
        assert_eq!(r5m.len(), 24);

        let r15m = reader
            .read_rollup(1001, 1, RollupGranularity::FifteenMin, base_ts, base_ts + 7_200_000, 8 * 3_600_000)
            .unwrap();
        assert_eq!(r15m.len(), 8);
        assert!((r15m[0].counter_delta() - 22.375).abs() < 1e-6);

        let r1h = reader
            .read_rollup(1001, 0, RollupGranularity::OneHour, base_ts, base_ts + 7_200_000, 8 * 3_600_000)
            .unwrap();
        assert_eq!(r1h.len(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_multi_batch_same_device() {
        let dir = std::env::temp_dir().join("rexdb_test_multi_batch");
        let path = dir.join("multi_batch.rxf");
        let base_ts: i64 = 1_765_843_200_000;

        let batch1 = DeviceBatch {
            device_id: 2001,
            timestamps: (0..180).map(|i| base_ts + i * 5_000).collect(),
            columns: vec![(0, ColumnData::Float64((0..180).map(|i| 10.0 + i as f64).collect()))],
        };
        let batch2 = DeviceBatch {
            device_id: 2001,
            timestamps: (180..360).map(|i| base_ts + i * 5_000).collect(),
            columns: vec![(0, ColumnData::Float64((180..360).map(|i| 10.0 + i as f64).collect()))],
        };

        let mut writer = RxfWriter::create_atomic(&path, RxfWriteOptions::default()).unwrap();
        writer.write_device_batch(&batch1).unwrap();
        writer.write_device_batch(&batch2).unwrap();
        writer.finish().unwrap();

        let reader = RxfReader::open(&path).unwrap();
        // Device count must be deduplicated to 1
        assert_eq!(reader.footer.device_count, 1);

        // LAST must reflect batch2's final point
        let (lt, lv) = reader.read_last_value(2001, 0).unwrap();
        assert_eq!(lt, base_ts + 359 * 5_000);
        assert_eq!(lv, 369.0);

        // Full range must return all 360 rows across both batches
        let (rt, _) = reader
            .read_device_range(2001, 0, base_ts, base_ts + 360 * 5_000)
            .unwrap();
        assert_eq!(rt.len(), 360);

        // 15m rollup must return 2 buckets (30 minutes total)
        let r15m = reader
            .read_rollup(2001, 0, RollupGranularity::FifteenMin, base_ts, base_ts + 3_600_000, 8 * 3_600_000)
            .unwrap();
        assert_eq!(r15m.len(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
