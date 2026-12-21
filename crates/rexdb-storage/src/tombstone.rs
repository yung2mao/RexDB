use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use rexdb_common::{ColumnId, DeviceId, Result, RexError, Timestamp};

const TOMBSTONE_REC_SIZE: usize = 4 + 2 + 8 + 4 + 8 + 8; // crc(4) + flags(2) + dev(8) + col(4) + start(8) + end(8) = 34 bytes
const FLAG_HAS_DEVICE: u16 = 0x0001;
const FLAG_HAS_COLUMN: u16 = 0x0002;

/// Logical deletion tombstone persisted in `<data_dir>/tombstones.del`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tombstone {
    pub device_id: Option<DeviceId>,
    pub col_id: Option<ColumnId>,
    pub start_ts: Timestamp,
    pub end_ts: Timestamp,
}

impl Tombstone {
    pub fn matches_point(&self, device_id: DeviceId, col_id: ColumnId, ts: Timestamp) -> bool {
        if ts < self.start_ts || ts > self.end_ts {
            return false;
        }
        if let Some(d) = self.device_id {
            if d != device_id {
                return false;
            }
        }
        if let Some(c) = self.col_id {
            if c != col_id {
                return false;
            }
        }
        true
    }

    pub fn overlaps_series(
        &self,
        device_id: DeviceId,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> bool {
        if self.end_ts < start_ts || self.start_ts > end_ts {
            return false;
        }
        if let Some(d) = self.device_id {
            if d != device_id {
                return false;
            }
        }
        if let Some(c) = self.col_id {
            if c != col_id {
                return false;
            }
        }
        true
    }
}

/// CRC32-protected append-only `.del` tombstone store with torn-tail recovery.
pub struct TombstoneStore {
    path: PathBuf,
    file: Option<File>,
    tombstones: Vec<Tombstone>,
}

impl TombstoneStore {
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self> {
        let dir = data_dir.as_ref();
        fs::create_dir_all(dir)?;
        let path = dir.join("tombstones.del");
        let mut tombstones = Vec::new();

        if path.exists() {
            let mut raw = Vec::new();
            File::open(&path)?.read_to_end(&mut raw)?;
            let mut pos = 0usize;
            let mut valid_end = 0usize;

            while pos + TOMBSTONE_REC_SIZE <= raw.len() {
                let expected_crc = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap());
                let payload = &raw[pos + 4..pos + TOMBSTONE_REC_SIZE];
                let actual_crc = crc32fast::hash(payload);
                if expected_crc != actual_crc {
                    if pos + TOMBSTONE_REC_SIZE == raw.len() {
                        break;
                    }
                    return Err(RexError::ChecksumMismatch {
                        expected: expected_crc,
                        actual: actual_crc,
                    });
                }
                let flags = u16::from_le_bytes(payload[0..2].try_into().unwrap());
                let dev_raw = u64::from_le_bytes(payload[2..10].try_into().unwrap());
                let col_raw = u16::from_le_bytes(payload[10..12].try_into().unwrap());
                let start_ts = i64::from_le_bytes(payload[14..22].try_into().unwrap());
                let end_ts = i64::from_le_bytes(payload[22..30].try_into().unwrap());
                tombstones.push(Tombstone {
                    device_id: if (flags & FLAG_HAS_DEVICE) != 0 {
                        Some(dev_raw)
                    } else {
                        None
                    },
                    col_id: if (flags & FLAG_HAS_COLUMN) != 0 {
                        Some(col_raw)
                    } else {
                        None
                    },
                    start_ts,
                    end_ts,
                });
                pos += TOMBSTONE_REC_SIZE;
                valid_end = pos;
            }

            if valid_end < raw.len() {
                let f = OpenOptions::new().write(true).open(&path)?;
                f.set_len(valid_end as u64)?;
                f.sync_all()?;
            }
        }

        #[cfg(unix)]
        let created_new = !path.exists();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)?;
        #[cfg(unix)]
        if created_new {
            if let Ok(dir_file) = File::open(dir) {
                let _ = dir_file.sync_all();
            }
        }

        Ok(Self {
            path,
            file: Some(file),
            tombstones,
        })
    }

    pub fn add_tombstone(&mut self, ts: Tombstone) -> Result<()> {
        if ts.start_ts > ts.end_ts {
            return Err(RexError::InvalidArgument(
                "Tombstone start_ts must be <= end_ts".into(),
            ));
        }
        let rec = encode_tombstone(&ts);
        if let Some(f) = self.file.as_mut() {
            f.write_all(&rec)?;
            f.sync_all()?;
        }
        self.tombstones.push(ts);
        Ok(())
    }

    pub fn is_deleted(&self, device_id: DeviceId, col_id: ColumnId, ts: Timestamp) -> bool {
        self.tombstones
            .iter()
            .any(|t| t.matches_point(device_id, col_id, ts))
    }

    pub fn has_overlap(
        &self,
        device_id: DeviceId,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> bool {
        self.tombstones
            .iter()
            .any(|t| t.overlaps_series(device_id, col_id, start_ts, end_ts))
    }

    pub fn all(&self) -> &[Tombstone] {
        &self.tombstones
    }

    pub fn len(&self) -> usize {
        self.tombstones.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tombstones.is_empty()
    }

    /// Serializes all active tombstones into an exact `tombstones.del` byte snapshot.
    pub fn encode_snapshot_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.tombstones.len() * TOMBSTONE_REC_SIZE);
        for t in &self.tombstones {
            out.extend_from_slice(&encode_tombstone(t));
        }
        out
    }

    /// Rewrites `tombstones.del` dropping tombstones strictly older than `min_active_ts`.
    pub fn prune_older_than(&mut self, min_active_ts: Timestamp) -> Result<usize> {
        let before = self.tombstones.len();
        self.tombstones.retain(|t| t.end_ts >= min_active_ts);
        let removed = before - self.tombstones.len();
        if removed == 0 {
            return Ok(0);
        }

        let tmp_path = self.path.with_extension("del.tmp");
        {
            let mut tmp = File::create(&tmp_path)?;
            for t in &self.tombstones {
                tmp.write_all(&encode_tombstone(t))?;
            }
            tmp.sync_all()?;
        }
        // Drop open file handle before atomic replace (required on Windows)
        self.file = None;
        fs::rename(&tmp_path, &self.path)?;
        #[cfg(unix)]
        if let Some(parent) = self.path.parent() {
            if let Ok(dir_file) = File::open(parent) {
                let _ = dir_file.sync_all();
            }
        }
        self.file = Some(
            OpenOptions::new()
                .create(true)
                .append(true)
                .read(true)
                .open(&self.path)?,
        );
        Ok(removed)
    }
}

fn encode_tombstone(ts: &Tombstone) -> [u8; TOMBSTONE_REC_SIZE] {
    let mut flags: u16 = 0;
    let dev_raw = match ts.device_id {
        Some(d) => {
            flags |= FLAG_HAS_DEVICE;
            d
        }
        None => 0,
    };
    let col_raw = match ts.col_id {
        Some(c) => {
            flags |= FLAG_HAS_COLUMN;
            c
        }
        None => 0,
    };

    let mut payload = [0u8; TOMBSTONE_REC_SIZE - 4];
    payload[0..2].copy_from_slice(&flags.to_le_bytes());
    payload[2..10].copy_from_slice(&dev_raw.to_le_bytes());
    payload[10..12].copy_from_slice(&col_raw.to_le_bytes());
    // payload[12..14] reserved zero padding
    payload[14..22].copy_from_slice(&ts.start_ts.to_le_bytes());
    payload[22..30].copy_from_slice(&ts.end_ts.to_le_bytes());

    let crc = crc32fast::hash(&payload);
    let mut rec = [0u8; TOMBSTONE_REC_SIZE];
    rec[0..4].copy_from_slice(&crc.to_le_bytes());
    rec[4..TOMBSTONE_REC_SIZE].copy_from_slice(&payload);
    rec
}
