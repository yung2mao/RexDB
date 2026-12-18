use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use rexdb_common::{ColumnId, DataType, Result, RexError};
use rexdb_file::{ColumnData, DeviceBatch};

const WAL_REC_WRITE_BATCH: u8 = 1;
const WAL_HEADER_SIZE: usize = 17; // len(4) + crc(4) + seq(8) + type(1)
const MAX_GROUP_COMMIT_BATCH: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalSyncMode {
    /// fsync every group-commit batch (zero data loss on power cut, coalesced across threads).
    Sync,
    /// Rely on OS page cache (max write throughput).
    Async,
}

#[derive(Debug, Clone)]
pub struct WalRecord {
    pub seq_no: u64,
    pub batch: DeviceBatch,
}

#[derive(Debug, Clone, Copy)]
pub struct WalStats {
    pub total_batches: u64,
    pub total_fsyncs: u64,
}

enum WalCommand {
    Append {
        payload: Vec<u8>,
        ack: SyncSender<Result<u64>>,
    },
    /// Safely purges only WAL segments whose maximum sequence number is `<= flushed_seq`.
    PurgeUpTo {
        flushed_seq: u64,
        ack: SyncSender<Result<()>>,
    },
    Shutdown,
}

/// Multi-producer Group Commit Write-Ahead Log.
/// Concurrent writer threads submit batches over a lock-free channel; a dedicated
/// committer thread drains waiting requests into a single buffered `write + fsync`
/// and wakes all writers simultaneously.
pub struct GroupCommitWal {
    tx: Sender<WalCommand>,
    last_seq: Arc<AtomicU64>,
    total_batches: Arc<AtomicU64>,
    total_fsyncs: Arc<AtomicU64>,
    worker: Option<JoinHandle<()>>,
}

impl GroupCommitWal {
    pub fn open(
        wal_dir: impl AsRef<Path>,
        sync_mode: WalSyncMode,
        max_segment_bytes: u64,
        initial_next_seq: u64,
    ) -> Result<Self> {
        let wal_dir = wal_dir.as_ref().to_path_buf();
        fs::create_dir_all(&wal_dir)?;

        let segments = list_wal_segments(&wal_dir)?;
        let prev_max_seq = initial_next_seq.saturating_sub(1);
        let sealed_segments: Vec<(u64, u64)> = segments
            .iter()
            .map(|(id, _)| (*id, prev_max_seq))
            .collect();

        let segment_id = segments.last().map(|(id, _)| *id + 1).unwrap_or(1);
        let seg_path = wal_segment_path(&wal_dir, segment_id);
        let current_file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&seg_path)?;

        let (tx, rx) = mpsc::channel::<WalCommand>();
        let last_seq = Arc::new(AtomicU64::new(prev_max_seq));
        let total_batches = Arc::new(AtomicU64::new(0));
        let total_fsyncs = Arc::new(AtomicU64::new(0));

        let worker_last_seq = Arc::clone(&last_seq);
        let worker_batches = Arc::clone(&total_batches);
        let worker_fsyncs = Arc::clone(&total_fsyncs);

        let worker = thread::Builder::new()
            .name("rexdb-wal-committer".into())
            .spawn(move || {
                wal_committer_loop(
                    rx,
                    wal_dir,
                    sync_mode,
                    max_segment_bytes,
                    segment_id,
                    initial_next_seq,
                    current_file,
                    sealed_segments,
                    worker_last_seq,
                    worker_batches,
                    worker_fsyncs,
                );
            })?;

        Ok(Self {
            tx,
            last_seq,
            total_batches,
            total_fsyncs,
            worker: Some(worker),
        })
    }

    pub fn last_seq(&self) -> u64 {
        self.last_seq.load(Ordering::Acquire)
    }

    pub fn stats(&self) -> WalStats {
        WalStats {
            total_batches: self.total_batches.load(Ordering::Relaxed),
            total_fsyncs: self.total_fsyncs.load(Ordering::Relaxed),
        }
    }

    /// Thread-safe group-committed append. Multiple concurrent callers share a single `fsync`.
    pub fn append_batch(&self, batch: &DeviceBatch) -> Result<u64> {
        let payload = encode_device_batch(batch);
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.tx
            .send(WalCommand::Append {
                payload,
                ack: ack_tx,
            })
            .map_err(|_| RexError::InvalidFormat("WAL committer thread stopped".into()))?;
        ack_rx
            .recv()
            .map_err(|_| RexError::InvalidFormat("WAL committer dropped ack".into()))?
    }

    /// Safely purges only WAL segments whose maximum sequence number is `<= flushed_seq`.
    /// Segments containing concurrent unflushed writes (`seq > flushed_seq`) are NEVER deleted.
    pub fn purge_up_to(&self, flushed_seq: u64) -> Result<()> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.tx
            .send(WalCommand::PurgeUpTo {
                flushed_seq,
                ack: ack_tx,
            })
            .map_err(|_| RexError::InvalidFormat("WAL committer thread stopped".into()))?;
        ack_rx
            .recv()
            .map_err(|_| RexError::InvalidFormat("WAL committer dropped ack".into()))?
    }

    /// Backward-compatible helper that purges up to `last_seq()`.
    pub fn rotate_and_purge(&self) -> Result<()> {
        self.purge_up_to(self.last_seq())
    }

    /// Streams WAL segments record-by-record in O(1) memory, invoking `on_record` for each
    /// committed record with `seq_no > after_seq`. Truncates torn tail records at EOF of the
    /// last segment and rejects mid-file corruption.
    pub fn replay_each<F>(
        wal_dir: impl AsRef<Path>,
        after_seq: u64,
        mut on_record: F,
    ) -> Result<u64>
    where
        F: FnMut(WalRecord) -> Result<()>,
    {
        let wal_dir = wal_dir.as_ref();
        if !wal_dir.exists() {
            return Ok(after_seq);
        }

        let segments = list_wal_segments(wal_dir)?;
        let seg_count = segments.len();
        let mut max_seq = after_seq;

        for (seg_idx, (_, seg_path)) in segments.into_iter().enumerate() {
            let is_last_segment = seg_idx + 1 == seg_count;
            let file = File::open(&seg_path)?;
            let file_len = file.metadata()?.len();
            let mut reader = BufReader::with_capacity(64 * 1024, file);

            let mut pos = 0u64;
            let mut valid_end = 0u64;
            let mut hdr = [0u8; WAL_HEADER_SIZE];
            let mut payload_buf: Vec<u8> = Vec::new();

            while pos < file_len {
                let remaining = file_len - pos;
                if remaining < WAL_HEADER_SIZE as u64 {
                    if is_last_segment {
                        break;
                    }
                    return Err(RexError::InvalidFormat(format!(
                        "Truncated WAL header in non-final segment {:?}",
                        seg_path
                    )));
                }

                reader.read_exact(&mut hdr)?;
                let payload_len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as u64;
                let expected_crc = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
                let seq_no = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
                let rec_type = hdr[16];
                let rec_end = pos
                    .saturating_add(WAL_HEADER_SIZE as u64)
                    .saturating_add(payload_len);

                if rec_end > file_len {
                    if is_last_segment {
                        break;
                    }
                    return Err(RexError::InvalidFormat(format!(
                        "Truncated WAL payload in non-final segment {:?}",
                        seg_path
                    )));
                }

                payload_buf.resize(payload_len as usize, 0);
                reader.read_exact(&mut payload_buf)?;

                let actual_crc = crc32fast::hash(&payload_buf);
                if expected_crc != actual_crc {
                    if is_last_segment && rec_end == file_len {
                        break;
                    }
                    return Err(RexError::ChecksumMismatch {
                        expected: expected_crc,
                        actual: actual_crc,
                    });
                }

                if rec_type == WAL_REC_WRITE_BATCH {
                    max_seq = max_seq.max(seq_no);
                    if seq_no > after_seq {
                        let batch = decode_device_batch(&payload_buf)?;
                        on_record(WalRecord { seq_no, batch })?;
                    }
                } else {
                    return Err(RexError::InvalidFormat(format!(
                        "Unknown WAL record type: {rec_type}"
                    )));
                }

                pos = rec_end;
                valid_end = pos;
            }

            drop(reader);
            if valid_end < file_len && is_last_segment {
                let f = OpenOptions::new().write(true).open(&seg_path)?;
                f.set_len(valid_end)?;
                f.sync_all()?;
            }
        }

        Ok(max_seq)
    }

    /// Replays all WAL segments in order, collecting records with `seq_no > after_seq`.
    pub fn replay_after(wal_dir: impl AsRef<Path>, after_seq: u64) -> Result<(Vec<WalRecord>, u64)> {
        let mut records = Vec::new();
        let max_seq = Self::replay_each(wal_dir, after_seq, |rec| {
            records.push(rec);
            Ok(())
        })?;
        Ok((records, max_seq))
    }
}

impl Drop for GroupCommitWal {
    fn drop(&mut self) {
        let _ = self.tx.send(WalCommand::Shutdown);
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn wal_committer_loop(
    rx: Receiver<WalCommand>,
    wal_dir: PathBuf,
    sync_mode: WalSyncMode,
    max_segment_bytes: u64,
    mut segment_id: u64,
    mut next_seq: u64,
    mut current_file: File,
    mut sealed_segments: Vec<(u64, u64)>,
    last_seq_atomic: Arc<AtomicU64>,
    total_batches: Arc<AtomicU64>,
    total_fsyncs: Arc<AtomicU64>,
) {
    let mut current_size: u64 = 0;
    let mut current_max_seq: u64 = 0;
    let mut write_buf: Vec<u8> = Vec::with_capacity(256 * 1024);

    while let Ok(first_cmd) = rx.recv() {
        let mut pending_appends: Vec<(Vec<u8>, SyncSender<Result<u64>>)> = Vec::new();
        let mut pending_purge: Option<(u64, SyncSender<Result<()>>)> = None;
        let mut shutdown = false;

        match first_cmd {
            WalCommand::Append { payload, ack } => pending_appends.push((payload, ack)),
            WalCommand::PurgeUpTo { flushed_seq, ack } => {
                pending_purge = Some((flushed_seq, ack));
            }
            WalCommand::Shutdown => shutdown = true,
        }

        // Non-blocking drain to coalesce concurrent writers into ONE Group Commit!
        while pending_appends.len() < MAX_GROUP_COMMIT_BATCH && pending_purge.is_none() && !shutdown
        {
            match rx.try_recv() {
                Ok(WalCommand::Append { payload, ack }) => pending_appends.push((payload, ack)),
                Ok(WalCommand::PurgeUpTo { flushed_seq, ack }) => {
                    pending_purge = Some((flushed_seq, ack));
                }
                Ok(WalCommand::Shutdown) => shutdown = true,
                Err(_) => break,
            }
        }

        // Flush coalesced appends in a single write + single fsync
        if !pending_appends.is_empty() {
            write_buf.clear();
            let mut assigned: Vec<(u64, SyncSender<Result<u64>>)> =
                Vec::with_capacity(pending_appends.len());

            for (payload, ack) in pending_appends {
                let seq = next_seq;
                next_seq += 1;
                let crc = crc32fast::hash(&payload);
                write_buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                write_buf.extend_from_slice(&crc.to_le_bytes());
                write_buf.extend_from_slice(&seq.to_le_bytes());
                write_buf.push(WAL_REC_WRITE_BATCH);
                write_buf.extend_from_slice(&payload);
                assigned.push((seq, ack));
            }

            let res: Result<()> = (|| {
                current_file.write_all(&write_buf)?;
                if sync_mode == WalSyncMode::Sync {
                    current_file.sync_all()?;
                    total_fsyncs.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            })();

            match res {
                Ok(()) => {
                    current_size += write_buf.len() as u64;
                    if let Some((last, _)) = assigned.last() {
                        current_max_seq = current_max_seq.max(*last);
                        last_seq_atomic.store(*last, Ordering::Release);
                    }
                    total_batches.fetch_add(assigned.len() as u64, Ordering::Relaxed);
                    for (seq, ack) in assigned {
                        let _ = ack.send(Ok(seq));
                    }
                    if current_size >= max_segment_bytes {
                        let sealed_id = segment_id;
                        let sealed_max = current_max_seq;
                        if let Ok((new_id, new_f)) =
                            rotate_segment(&wal_dir, segment_id, &current_file)
                        {
                            sealed_segments.push((sealed_id, sealed_max));
                            segment_id = new_id;
                            current_file = new_f;
                            current_size = 0;
                            current_max_seq = 0;
                        }
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    for (_, ack) in assigned {
                        let _ = ack.send(Err(RexError::InvalidFormat(msg.clone())));
                    }
                }
            }
        }

        if let Some((flushed_seq, ack)) = pending_purge {
            let res = (|| -> Result<()> {
                // Only seal & rotate the active segment if ALL its records are already safely flushed.
                if current_size > 0 && current_max_seq <= flushed_seq {
                    let sealed_id = segment_id;
                    let sealed_max = current_max_seq;
                    let (nid, nf) = rotate_segment(&wal_dir, segment_id, &current_file)?;
                    sealed_segments.push((sealed_id, sealed_max));
                    segment_id = nid;
                    current_file = nf;
                    current_size = 0;
                    current_max_seq = 0;
                }

                // Delete ONLY sealed segments whose max_seq <= flushed_seq
                let mut remaining = Vec::with_capacity(sealed_segments.len());
                for (sid, smax) in sealed_segments.drain(..) {
                    if smax <= flushed_seq {
                        let _ = fs::remove_file(wal_segment_path(&wal_dir, sid));
                    } else {
                        remaining.push((sid, smax));
                    }
                }
                sealed_segments = remaining;
                Ok(())
            })();
            let _ = ack.send(res);
        }

        if shutdown {
            let _ = current_file.sync_all();
            break;
        }
    }
}

fn rotate_segment(wal_dir: &Path, cur_id: u64, cur_file: &File) -> Result<(u64, File)> {
    cur_file.sync_all()?;
    let next_id = cur_id + 1;
    let seg_path = wal_segment_path(wal_dir, next_id);
    let new_file = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(&seg_path)?;
    Ok((next_id, new_file))
}

fn wal_segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("wal_{id:06}.wal"))
}

fn list_wal_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
            if let Some(rest) = name.strip_prefix("wal_").and_then(|s| s.strip_suffix(".wal")) {
                if let Ok(id) = rest.parse::<u64>() {
                    out.push((id, path));
                }
            }
        }
    }
    out.sort_by_key(|(id, _)| *id);
    Ok(out)
}

fn encode_device_batch(batch: &DeviceBatch) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&batch.device_id.to_le_bytes());
    out.extend_from_slice(&(batch.timestamps.len() as u32).to_le_bytes());
    for &t in &batch.timestamps {
        out.extend_from_slice(&t.to_le_bytes());
    }
    out.extend_from_slice(&(batch.columns.len() as u16).to_le_bytes());
    for (col_id, col) in &batch.columns {
        out.extend_from_slice(&col_id.to_le_bytes());
        out.push(col.data_type() as u8);
        match col {
            ColumnData::Bool(v) => {
                for &b in v {
                    out.push(b as u8);
                }
            }
            ColumnData::Int32(v) => {
                for &x in v {
                    out.extend_from_slice(&x.to_le_bytes());
                }
            }
            ColumnData::Int64(v) => {
                for &x in v {
                    out.extend_from_slice(&x.to_le_bytes());
                }
            }
            ColumnData::Float32(v) => {
                for &x in v {
                    out.extend_from_slice(&x.to_bits().to_le_bytes());
                }
            }
            ColumnData::Float64(v) => {
                for &x in v {
                    out.extend_from_slice(&x.to_bits().to_le_bytes());
                }
            }
            ColumnData::String(v) => {
                for s in v {
                    let b = s.as_bytes();
                    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                    out.extend_from_slice(b);
                }
            }
        }
    }
    out
}

fn decode_device_batch(src: &[u8]) -> Result<DeviceBatch> {
    let mut pos = 0usize;
    if src.len() < 12 {
        return Err(RexError::Decoding("WAL batch header truncated".into()));
    }
    let device_id = u64::from_le_bytes(src[pos..pos + 8].try_into().unwrap());
    let row_count = u32::from_le_bytes(src[pos + 8..pos + 12].try_into().unwrap()) as usize;
    pos += 12;

    if pos + row_count * 8 + 2 > src.len() {
        return Err(RexError::Decoding("WAL timestamps truncated".into()));
    }
    let mut timestamps = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        timestamps.push(i64::from_le_bytes(src[pos..pos + 8].try_into().unwrap()));
        pos += 8;
    }

    let col_count = u16::from_le_bytes(src[pos..pos + 2].try_into().unwrap()) as usize;
    pos += 2;
    let mut columns: Vec<(ColumnId, ColumnData)> = Vec::with_capacity(col_count);

    for _ in 0..col_count {
        if pos + 3 > src.len() {
            return Err(RexError::Decoding("WAL column header truncated".into()));
        }
        let col_id = u16::from_le_bytes(src[pos..pos + 2].try_into().unwrap());
        let dt = DataType::from_u8(src[pos + 2])
            .ok_or_else(|| RexError::Decoding("Invalid DataType in WAL".into()))?;
        pos += 3;

        let col = match dt {
            DataType::Boolean => {
                if pos + row_count > src.len() {
                    return Err(RexError::Decoding("WAL bool col truncated".into()));
                }
                let v = src[pos..pos + row_count].iter().map(|&b| b != 0).collect();
                pos += row_count;
                ColumnData::Bool(v)
            }
            DataType::Int32 => {
                if pos + row_count * 4 > src.len() {
                    return Err(RexError::Decoding("WAL i32 col truncated".into()));
                }
                let mut v = Vec::with_capacity(row_count);
                for _ in 0..row_count {
                    v.push(i32::from_le_bytes(src[pos..pos + 4].try_into().unwrap()));
                    pos += 4;
                }
                ColumnData::Int32(v)
            }
            DataType::Int64 => {
                if pos + row_count * 8 > src.len() {
                    return Err(RexError::Decoding("WAL i64 col truncated".into()));
                }
                let mut v = Vec::with_capacity(row_count);
                for _ in 0..row_count {
                    v.push(i64::from_le_bytes(src[pos..pos + 8].try_into().unwrap()));
                    pos += 8;
                }
                ColumnData::Int64(v)
            }
            DataType::Float32 => {
                if pos + row_count * 4 > src.len() {
                    return Err(RexError::Decoding("WAL f32 col truncated".into()));
                }
                let mut v = Vec::with_capacity(row_count);
                for _ in 0..row_count {
                    v.push(f32::from_bits(u32::from_le_bytes(
                        src[pos..pos + 4].try_into().unwrap(),
                    )));
                    pos += 4;
                }
                ColumnData::Float32(v)
            }
            DataType::Float64 => {
                if pos + row_count * 8 > src.len() {
                    return Err(RexError::Decoding("WAL f64 col truncated".into()));
                }
                let mut v = Vec::with_capacity(row_count);
                for _ in 0..row_count {
                    v.push(f64::from_bits(u64::from_le_bytes(
                        src[pos..pos + 8].try_into().unwrap(),
                    )));
                    pos += 8;
                }
                ColumnData::Float64(v)
            }
            DataType::String => {
                let mut v = Vec::with_capacity(row_count);
                for _ in 0..row_count {
                    if pos + 4 > src.len() {
                        return Err(RexError::Decoding("WAL string len truncated".into()));
                    }
                    let slen = u32::from_le_bytes(src[pos..pos + 4].try_into().unwrap()) as usize;
                    pos += 4;
                    if pos + slen > src.len() {
                        return Err(RexError::Decoding("WAL string bytes truncated".into()));
                    }
                    let s = std::str::from_utf8(&src[pos..pos + slen])
                        .map_err(|e| RexError::Decoding(format!("Invalid UTF-8 in WAL: {e}")))?
                        .to_string();
                    pos += slen;
                    v.push(s);
                }
                ColumnData::String(v)
            }
        };
        columns.push((col_id, col));
    }

    Ok(DeviceBatch {
        device_id,
        timestamps,
        columns,
    })
}
