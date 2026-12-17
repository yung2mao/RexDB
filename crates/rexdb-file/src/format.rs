use rexdb_common::{ColumnId, DataType, DeviceId, Result, RexError, Timestamp};

pub const RXF_MAGIC: [u8; 4] = *b"RXF1";
pub const RXF_VERSION: u16 = 1;
pub const FILE_HEADER_SIZE: usize = 16;
pub const FILE_FOOTER_SIZE: usize = 64;
pub const PAGE_STATS_SIZE: usize = 64;

/// 16-byte fixed file header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileHeader {
    pub magic: [u8; 4],
    pub version: u16,
    pub flags: u16,
}

impl FileHeader {
    pub fn new(flags: u16) -> Self {
        Self {
            magic: RXF_MAGIC,
            version: RXF_VERSION,
            flags,
        }
    }

    pub fn to_bytes(&self) -> [u8; FILE_HEADER_SIZE] {
        let mut buf = [0u8; FILE_HEADER_SIZE];
        buf[0..4].copy_from_slice(&self.magic);
        buf[4..6].copy_from_slice(&self.version.to_le_bytes());
        buf[6..8].copy_from_slice(&self.flags.to_le_bytes());
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Result<Self> {
        if buf.len() < FILE_HEADER_SIZE {
            return Err(RexError::InvalidFormat("FileHeader truncated".into()));
        }
        if buf[0..4] != RXF_MAGIC {
            return Err(RexError::InvalidFormat("Invalid RXF magic in header".into()));
        }
        let version = u16::from_le_bytes(buf[4..6].try_into().unwrap());
        if version != RXF_VERSION {
            return Err(RexError::InvalidFormat(format!(
                "Unsupported RXF version: {version}"
            )));
        }
        let flags = u16::from_le_bytes(buf[6..8].try_into().unwrap());
        Ok(Self {
            magic: RXF_MAGIC,
            version,
            flags,
        })
    }
}

/// 64-byte fixed file footer placed at EOF for single-read metadata discovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileFooter {
    pub index_offset: u64,
    pub index_len: u64,
    pub min_time: Timestamp,
    pub max_time: Timestamp,
    pub template_ver: u64,
    pub device_count: u32,
    pub flags: u32,
}

impl FileFooter {
    pub fn to_bytes(&self) -> [u8; FILE_FOOTER_SIZE] {
        let mut buf = [0u8; FILE_FOOTER_SIZE];
        buf[0..8].copy_from_slice(&self.index_offset.to_le_bytes());
        buf[8..16].copy_from_slice(&self.index_len.to_le_bytes());
        buf[16..24].copy_from_slice(&self.min_time.to_le_bytes());
        buf[24..32].copy_from_slice(&self.max_time.to_le_bytes());
        buf[32..40].copy_from_slice(&self.template_ver.to_le_bytes());
        buf[40..44].copy_from_slice(&self.device_count.to_le_bytes());
        buf[44..48].copy_from_slice(&self.flags.to_le_bytes());
        // bytes 48..56 reserved (zero)
        let crc = crc32fast::hash(&buf[0..56]);
        buf[56..60].copy_from_slice(&crc.to_le_bytes());
        buf[60..64].copy_from_slice(&RXF_MAGIC);
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Result<Self> {
        if buf.len() < FILE_FOOTER_SIZE {
            return Err(RexError::InvalidFormat("FileFooter truncated".into()));
        }
        if buf[60..64] != RXF_MAGIC {
            return Err(RexError::InvalidFormat("Invalid RXF magic in footer".into()));
        }
        let expected_crc = u32::from_le_bytes(buf[56..60].try_into().unwrap());
        let actual_crc = crc32fast::hash(&buf[0..56]);
        if expected_crc != actual_crc {
            return Err(RexError::ChecksumMismatch {
                expected: expected_crc,
                actual: actual_crc,
            });
        }
        Ok(Self {
            index_offset: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
            index_len: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            min_time: i64::from_le_bytes(buf[16..24].try_into().unwrap()),
            max_time: i64::from_le_bytes(buf[24..32].try_into().unwrap()),
            template_ver: u64::from_le_bytes(buf[32..40].try_into().unwrap()),
            device_count: u32::from_le_bytes(buf[40..44].try_into().unwrap()),
            flags: u32::from_le_bytes(buf[44..48].try_into().unwrap()),
        })
    }
}

/// 64-byte pre-aggregated statistics attached to every Page and Chunk.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PageStatistics {
    pub count: u64,
    pub min_t: Timestamp,
    pub max_t: Timestamp,
    pub min_v: f64,
    pub max_v: f64,
    pub first_v: f64,
    pub last_v: f64,
    pub sum: f64,
}

impl PageStatistics {
    pub fn empty() -> Self {
        Self {
            count: 0,
            min_t: i64::MAX,
            max_t: i64::MIN,
            min_v: f64::INFINITY,
            max_v: f64::NEG_INFINITY,
            first_v: 0.0,
            last_v: 0.0,
            sum: 0.0,
        }
    }

    pub fn update(&mut self, ts: Timestamp, val: f64) {
        if self.count == 0 {
            self.min_t = ts;
            self.max_t = ts;
            self.min_v = val;
            self.max_v = val;
            self.first_v = val;
            self.last_v = val;
            self.sum = val;
            self.count = 1;
            return;
        }
        if ts < self.min_t {
            self.min_t = ts;
            self.first_v = val;
        }
        if ts >= self.max_t {
            self.max_t = ts;
            self.last_v = val;
        }
        if val < self.min_v {
            self.min_v = val;
        }
        if val > self.max_v {
            self.max_v = val;
        }
        self.sum += val;
        self.count += 1;
    }

    pub fn merge(&mut self, other: &Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = *other;
            return;
        }
        if other.min_t < self.min_t {
            self.min_t = other.min_t;
            self.first_v = other.first_v;
        }
        if other.max_t >= self.max_t {
            self.max_t = other.max_t;
            self.last_v = other.last_v;
        }
        if other.min_v < self.min_v {
            self.min_v = other.min_v;
        }
        if other.max_v > self.max_v {
            self.max_v = other.max_v;
        }
        self.sum += other.sum;
        self.count += other.count;
    }

    pub fn to_bytes(&self) -> [u8; PAGE_STATS_SIZE] {
        let mut buf = [0u8; PAGE_STATS_SIZE];
        buf[0..8].copy_from_slice(&self.count.to_le_bytes());
        buf[8..16].copy_from_slice(&self.min_t.to_le_bytes());
        buf[16..24].copy_from_slice(&self.max_t.to_le_bytes());
        buf[24..32].copy_from_slice(&self.min_v.to_bits().to_le_bytes());
        buf[32..40].copy_from_slice(&self.max_v.to_bits().to_le_bytes());
        buf[40..48].copy_from_slice(&self.first_v.to_bits().to_le_bytes());
        buf[48..56].copy_from_slice(&self.last_v.to_bits().to_le_bytes());
        buf[56..64].copy_from_slice(&self.sum.to_bits().to_le_bytes());
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Result<Self> {
        if buf.len() < PAGE_STATS_SIZE {
            return Err(RexError::InvalidFormat("PageStatistics truncated".into()));
        }
        Ok(Self {
            count: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
            min_t: i64::from_le_bytes(buf[8..16].try_into().unwrap()),
            max_t: i64::from_le_bytes(buf[16..24].try_into().unwrap()),
            min_v: f64::from_bits(u64::from_le_bytes(buf[24..32].try_into().unwrap())),
            max_v: f64::from_bits(u64::from_le_bytes(buf[32..40].try_into().unwrap())),
            first_v: f64::from_bits(u64::from_le_bytes(buf[40..48].try_into().unwrap())),
            last_v: f64::from_bits(u64::from_le_bytes(buf[48..56].try_into().unwrap())),
            sum: f64::from_bits(u64::from_le_bytes(buf[56..64].try_into().unwrap())),
        })
    }
}

/// Energy-domain standard rollup granularities.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RollupGranularity {
    OneMin,
    FiveMin,
    FifteenMin,
    OneHour,
}

impl RollupGranularity {
    pub fn as_ms(self) -> i64 {
        match self {
            Self::OneMin => 60_000,
            Self::FiveMin => 300_000,
            Self::FifteenMin => 900_000,
            Self::OneHour => 3_600_000,
        }
    }

    /// Which stored base rollup granularity (`1m` or `15m`) feeds this target granularity.
    pub fn base_granularity(self) -> Self {
        match self {
            Self::OneMin | Self::FiveMin => Self::OneMin,
            Self::FifteenMin | Self::OneHour => Self::FifteenMin,
        }
    }
}

/// Pre-aggregated time bucket stored in `.rxf` `RollupRegion`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RollupBucket {
    pub bucket_ts: Timestamp,
    pub count: u64,
    pub sum: f64,
    pub min_v: f64,
    pub max_v: f64,
    pub first_v: f64,
    pub last_v: f64,
    pub first_ts: Timestamp,
    pub last_ts: Timestamp,
}

impl RollupBucket {
    pub const BYTE_SIZE: usize = 72;

    pub fn new(bucket_ts: Timestamp, ts: Timestamp, val: f64) -> Self {
        Self {
            bucket_ts,
            count: 1,
            sum: val,
            min_v: val,
            max_v: val,
            first_v: val,
            last_v: val,
            first_ts: ts,
            last_ts: ts,
        }
    }

    pub fn update(&mut self, ts: Timestamp, val: f64) {
        self.count += 1;
        self.sum += val;
        if val < self.min_v {
            self.min_v = val;
        }
        if val > self.max_v {
            self.max_v = val;
        }
        if ts < self.first_ts {
            self.first_ts = ts;
            self.first_v = val;
        }
        if ts >= self.last_ts {
            self.last_ts = ts;
            self.last_v = val;
        }
    }

    pub fn merge(&mut self, other: &Self) {
        if other.count == 0 {
            return;
        }
        self.count += other.count;
        self.sum += other.sum;
        if other.min_v < self.min_v {
            self.min_v = other.min_v;
        }
        if other.max_v > self.max_v {
            self.max_v = other.max_v;
        }
        if other.first_ts < self.first_ts {
            self.first_ts = other.first_ts;
            self.first_v = other.first_v;
        }
        if other.last_ts >= self.last_ts {
            self.last_ts = other.last_ts;
            self.last_v = other.last_v;
        }
    }

    pub fn avg(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum / (self.count as f64)
        }
    }

    /// Energy meter delta (`last_v - first_v`) with wrap/reset protection (never negative).
    pub fn counter_delta(&self) -> f64 {
        if self.last_v >= self.first_v {
            self.last_v - self.first_v
        } else {
            // Meter reset / replacement detected: treat post-reset reading as delta
            self.last_v.max(0.0)
        }
    }

    pub fn write_to(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.bucket_ts.to_le_bytes());
        out.extend_from_slice(&self.count.to_le_bytes());
        out.extend_from_slice(&self.sum.to_bits().to_le_bytes());
        out.extend_from_slice(&self.min_v.to_bits().to_le_bytes());
        out.extend_from_slice(&self.max_v.to_bits().to_le_bytes());
        out.extend_from_slice(&self.first_v.to_bits().to_le_bytes());
        out.extend_from_slice(&self.last_v.to_bits().to_le_bytes());
        out.extend_from_slice(&self.first_ts.to_le_bytes());
        out.extend_from_slice(&self.last_ts.to_le_bytes());
    }

    pub fn read_from(src: &[u8]) -> Result<Self> {
        if src.len() < Self::BYTE_SIZE {
            return Err(RexError::InvalidFormat("RollupBucket truncated".into()));
        }
        Ok(Self {
            bucket_ts: i64::from_le_bytes(src[0..8].try_into().unwrap()),
            count: u64::from_le_bytes(src[8..16].try_into().unwrap()),
            sum: f64::from_bits(u64::from_le_bytes(src[16..24].try_into().unwrap())),
            min_v: f64::from_bits(u64::from_le_bytes(src[24..32].try_into().unwrap())),
            max_v: f64::from_bits(u64::from_le_bytes(src[32..40].try_into().unwrap())),
            first_v: f64::from_bits(u64::from_le_bytes(src[40..48].try_into().unwrap())),
            last_v: f64::from_bits(u64::from_le_bytes(src[48..56].try_into().unwrap())),
            first_ts: i64::from_le_bytes(src[56..64].try_into().unwrap()),
            last_ts: i64::from_le_bytes(src[64..72].try_into().unwrap()),
        })
    }
}

/// Encodes a slice of `RollupBucket`s in columnar (SoA) layout using `rexdb-encoding`
/// (Delta-of-Delta for timestamps, FOR+BitPack for counts/offsets, ALP for float stats).
pub fn encode_rollup_buckets_columnar(buckets: &[RollupBucket]) -> Vec<u8> {
    use rexdb_encoding::{
        alp::encode_f64_alp, integer::encode_i64_for, timestamp::encode_timestamps,
    };

    let n = buckets.len();
    let mut bucket_ts = Vec::with_capacity(n);
    let mut counts = Vec::with_capacity(n);
    let mut first_ts_offs = Vec::with_capacity(n);
    let mut last_ts_offs = Vec::with_capacity(n);
    let mut sums = Vec::with_capacity(n);
    let mut mins = Vec::with_capacity(n);
    let mut maxs = Vec::with_capacity(n);
    let mut firsts = Vec::with_capacity(n);
    let mut lasts = Vec::with_capacity(n);

    for b in buckets {
        bucket_ts.push(b.bucket_ts);
        counts.push(b.count as i64);
        first_ts_offs.push(b.first_ts.wrapping_sub(b.bucket_ts));
        last_ts_offs.push(b.last_ts.wrapping_sub(b.bucket_ts));
        sums.push(b.sum);
        mins.push(b.min_v);
        maxs.push(b.max_v);
        firsts.push(b.first_v);
        lasts.push(b.last_v);
    }

    let mut out = Vec::new();
    out.extend_from_slice(&(n as u32).to_le_bytes());

    let mut append_stream = |stream: &[u8]| {
        out.extend_from_slice(&(stream.len() as u32).to_le_bytes());
        out.extend_from_slice(stream);
    };

    let mut tmp = Vec::new();
    encode_timestamps(&bucket_ts, &mut tmp);
    append_stream(&tmp);

    tmp.clear();
    encode_i64_for(&counts, &mut tmp);
    append_stream(&tmp);

    tmp.clear();
    encode_i64_for(&first_ts_offs, &mut tmp);
    append_stream(&tmp);

    tmp.clear();
    encode_i64_for(&last_ts_offs, &mut tmp);
    append_stream(&tmp);

    for vals in [&sums, &mins, &maxs, &firsts, &lasts] {
        tmp.clear();
        encode_f64_alp(vals, &mut tmp);
        append_stream(&tmp);
    }

    out
}

/// Decodes a columnar (SoA) encoded `RollupBucket` block.
pub fn decode_rollup_buckets_columnar(src: &[u8]) -> Result<Vec<RollupBucket>> {
    use rexdb_encoding::{
        alp::decode_f64_alp, integer::decode_i64_for, timestamp::decode_timestamps,
    };

    if src.len() < 4 {
        return Err(RexError::InvalidFormat("Columnar rollup block truncated".into()));
    }
    let n = u32::from_le_bytes(src[0..4].try_into().unwrap()) as usize;
    let mut pos = 4usize;

    let mut next_stream = || -> Result<&[u8]> {
        if pos + 4 > src.len() {
            return Err(RexError::InvalidFormat("Rollup stream len truncated".into()));
        }
        let len = u32::from_le_bytes(src[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos + len > src.len() {
            return Err(RexError::InvalidFormat("Rollup stream payload truncated".into()));
        }
        let slice = &src[pos..pos + len];
        pos += len;
        Ok(slice)
    };

    let bucket_ts = decode_timestamps(next_stream()?)?;
    let counts = decode_i64_for(next_stream()?)?;
    let first_ts_offs = decode_i64_for(next_stream()?)?;
    let last_ts_offs = decode_i64_for(next_stream()?)?;
    let sums = decode_f64_alp(next_stream()?)?;
    let mins = decode_f64_alp(next_stream()?)?;
    let maxs = decode_f64_alp(next_stream()?)?;
    let firsts = decode_f64_alp(next_stream()?)?;
    let lasts = decode_f64_alp(next_stream()?)?;

    if bucket_ts.len() != n
        || counts.len() != n
        || first_ts_offs.len() != n
        || last_ts_offs.len() != n
        || sums.len() != n
        || mins.len() != n
        || maxs.len() != n
        || firsts.len() != n
        || lasts.len() != n
    {
        return Err(RexError::InvalidFormat("Columnar rollup length mismatch".into()));
    }

    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let bts = bucket_ts[i];
        out.push(RollupBucket {
            bucket_ts: bts,
            count: counts[i] as u64,
            sum: sums[i],
            min_v: mins[i],
            max_v: maxs[i],
            first_v: firsts[i],
            last_v: lasts[i],
            first_ts: bts.wrapping_add(first_ts_offs[i]),
            last_ts: bts.wrapping_add(last_ts_offs[i]),
        });
    }
    Ok(out)
}

/// Aligns a timestamp down to the start of its bucket (supports timezone offset in ms).
#[inline]
pub fn align_bucket(ts: Timestamp, granularity_ms: i64, tz_offset_ms: i64) -> Timestamp {
    let local = ts + tz_offset_ms;
    let aligned_local = local.div_euclid(granularity_ms) * granularity_ms;
    aligned_local - tz_offset_ms
}

/// Algebraically merges sorted fine-grained buckets (e.g. 1m -> 5m or 15m -> 1h).
pub fn merge_rollup_buckets(
    buckets: &[RollupBucket],
    target_granularity_ms: i64,
    tz_offset_ms: i64,
) -> Vec<RollupBucket> {
    let mut out: Vec<RollupBucket> = Vec::new();
    for b in buckets {
        let target_ts = align_bucket(b.bucket_ts, target_granularity_ms, tz_offset_ms);
        if let Some(last) = out.last_mut() {
            if last.bucket_ts == target_ts {
                last.merge(b);
                continue;
            }
        }
        let mut nb = *b;
        nb.bucket_ts = target_ts;
        out.push(nb);
    }
    out
}

#[derive(Debug, Clone)]
pub struct ChunkMeta {
    pub device_id: DeviceId,
    pub col_id: ColumnId,
    pub data_type: DataType,
    pub time_chunk_offset: u64,
    pub time_chunk_len: u64,
    pub val_chunk_offset: u64,
    pub val_chunk_len: u64,
    pub page_count: u32,
    pub stats: PageStatistics,
}

#[derive(Debug, Clone)]
pub struct RollupMeta {
    pub device_id: DeviceId,
    pub col_id: ColumnId,
    pub granularity_ms: i64,
    pub offset: u64,
    pub length: u64,
    pub bucket_count: u32,
}
