use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use rexdb_common::{DeviceId, Result, RexError, TableId, Timestamp};

use crate::ttl::TtlPolicy;

const EDIT_ADD_FILE: u8 = 1;
const EDIT_REMOVE_FILE: u8 = 2;
const EDIT_ADVANCE_WAL_SEQ: u8 = 3;
const EDIT_UPDATE_WATERMARK: u8 = 4;
const EDIT_SET_GLOBAL_TTL: u8 = 5;
const EDIT_SET_TABLE_TTL: u8 = 6;
const EDIT_SET_DEVICE_TTL: u8 = 7;
/// Atomic multi-edit batch frame: single length + single CRC32 covering all sub-edits.
const EDIT_BATCH: u8 = 10;

/// Compact `MANIFEST` into a fresh atomic snapshot once it exceeds this size (2 MB).
const MANIFEST_SNAPSHOT_THRESHOLD_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMeta {
    pub file_id: u64,
    pub partition_id: i64,
    pub is_seq: bool,
    pub min_time: Timestamp,
    pub max_time: Timestamp,
    pub file_size: u64,
    /// Relative path under `data_dir/data/`.
    pub rel_path: String,
}

#[derive(Debug, Clone)]
pub enum VersionEdit {
    AddFile(FileMeta),
    RemoveFile(u64),
    AdvanceWalSeq(u64),
    UpdateExpiredWatermark {
        table_id: TableId,
        watermark: Timestamp,
    },
    SetGlobalTtl(Option<i64>),
    SetTableTtl {
        table_id: TableId,
        ttl_ms: i64,
    },
    SetDeviceTtl {
        device_id: DeviceId,
        ttl_ms: i64,
    },
}

#[derive(Debug, Clone, Default)]
pub struct VersionState {
    pub files: BTreeMap<u64, FileMeta>,
    pub flushed_wal_seq: u64,
    pub next_file_id: u64,
    pub expired_watermarks: HashMap<TableId, Timestamp>,
    pub ttl_policy: TtlPolicy,
}

/// Append-only CRC32-protected MANIFEST tracking atomic file visibility, WAL watermarks,
/// and persisted TTL policies, with single-frame atomic batch commits and periodic snapshotting.
pub struct Manifest {
    path: PathBuf,
    file: Option<File>,
    file_len: u64,
    pub state: VersionState,
}

impl Manifest {
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self> {
        let dir = data_dir.as_ref();
        fs::create_dir_all(dir)?;
        let path = dir.join("MANIFEST");

        // Clean up any leftover MANIFEST.tmp from an interrupted snapshot compaction
        let tmp_path = dir.join("MANIFEST.tmp");
        if tmp_path.exists() {
            let _ = fs::remove_file(&tmp_path);
        }

        let mut state = VersionState {
            next_file_id: 1,
            ..Default::default()
        };
        let mut valid_end = 0usize;

        if path.exists() {
            let mut raw = Vec::new();
            File::open(&path)?.read_to_end(&mut raw)?;
            let mut pos = 0usize;

            while pos < raw.len() {
                if pos + 9 > raw.len() {
                    break;
                }
                let len = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
                let expected_crc = u32::from_le_bytes(raw[pos + 4..pos + 8].try_into().unwrap());
                let kind = raw[pos + 8];
                let rec_end = pos + 9 + len;
                if rec_end > raw.len() {
                    break;
                }
                let payload = &raw[pos + 9..rec_end];
                let actual_crc = crc32fast::hash(payload);
                if expected_crc != actual_crc {
                    if rec_end == raw.len() {
                        break;
                    }
                    return Err(RexError::ChecksumMismatch {
                        expected: expected_crc,
                        actual: actual_crc,
                    });
                }

                if kind == EDIT_BATCH {
                    let edits = decode_batch(payload)?;
                    for edit in edits {
                        apply_edit(&mut state, edit);
                    }
                } else {
                    let edit = decode_edit(kind, payload)?;
                    apply_edit(&mut state, edit);
                }
                pos = rec_end;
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
            file_len: valid_end as u64,
            state,
        })
    }

    pub fn allocate_file_id(&mut self) -> u64 {
        let id = self.state.next_file_id;
        self.state.next_file_id += 1;
        id
    }

    /// Atomically commits a batch of `VersionEdit`s as a SINGLE CRC32-protected frame and `fsync`s.
    /// Automatically compacts `MANIFEST` into a fresh snapshot when it exceeds the size threshold.
    pub fn commit_edits(&mut self, edits: Vec<VersionEdit>) -> Result<()> {
        if edits.is_empty() {
            return Ok(());
        }

        let frame = encode_batch_frame(&edits);
        if let Some(f) = self.file.as_mut() {
            f.write_all(&frame)?;
            f.sync_all()?;
        }
        self.file_len += frame.len() as u64;

        for edit in edits {
            apply_edit(&mut self.state, edit);
        }

        if self.file_len >= MANIFEST_SNAPSHOT_THRESHOLD_BYTES {
            self.write_snapshot()?;
        }
        Ok(())
    }

    /// Encodes the current `VersionState` into a self-contained compact `MANIFEST` byte buffer.
    /// Used both for periodic snapshot compaction and for lock-free consistent hot backups.
    pub fn encode_snapshot_bytes(&self) -> Vec<u8> {
        let mut edits = Vec::new();
        for f in self.state.files.values() {
            edits.push(VersionEdit::AddFile(f.clone()));
        }
        if self.state.flushed_wal_seq > 0 {
            edits.push(VersionEdit::AdvanceWalSeq(self.state.flushed_wal_seq));
        }
        for (&table_id, &watermark) in &self.state.expired_watermarks {
            edits.push(VersionEdit::UpdateExpiredWatermark {
                table_id,
                watermark,
            });
        }
        if let Some(ttl) = self.state.ttl_policy.global_ttl_ms {
            edits.push(VersionEdit::SetGlobalTtl(Some(ttl)));
        }
        for (&table_id, &ttl_ms) in &self.state.ttl_policy.table_ttls {
            edits.push(VersionEdit::SetTableTtl { table_id, ttl_ms });
        }
        for (&device_id, &ttl_ms) in &self.state.ttl_policy.device_ttls {
            edits.push(VersionEdit::SetDeviceTtl { device_id, ttl_ms });
        }

        if edits.is_empty() {
            Vec::new()
        } else {
            encode_batch_frame(&edits)
        }
    }

    /// Atomically rewrites `MANIFEST` to a compact snapshot representing the current `VersionState`.
    pub fn write_snapshot(&mut self) -> Result<()> {
        let frame = self.encode_snapshot_bytes();

        let tmp_path = self.path.with_file_name("MANIFEST.tmp");
        {
            let mut tmp = File::create(&tmp_path)?;
            if !frame.is_empty() {
                tmp.write_all(&frame)?;
            }
            tmp.sync_all()?;
        }

        // Release active handle before atomic rename (required on Windows)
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
        self.file_len = frame.len() as u64;
        Ok(())
    }

    /// Cleans up any orphan `*.rxf.tmp` files and unregistered `.rxf` files inside `data_root`.
    pub fn cleanup_orphan_files(&self, data_root: &Path) -> Result<usize> {
        if !data_root.exists() {
            return Ok(0);
        }
        let active_paths: HashSet<PathBuf> = self
            .state
            .files
            .values()
            .map(|f| data_root.join(&f.rel_path))
            .collect();

        let mut removed = 0usize;
        cleanup_dir_recursive(data_root, &active_paths, &mut removed)?;
        Ok(removed)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn cleanup_dir_recursive(dir: &Path, active: &HashSet<PathBuf>, removed: &mut usize) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let p = entry.path();
        if p.is_dir() {
            cleanup_dir_recursive(&p, active, removed)?;
        } else if let Some(name) = p.file_name().and_then(|s| s.to_str()) {
            if name.ends_with(".tmp") || (name.ends_with(".rxf") && !active.contains(&p)) {
                let _ = fs::remove_file(&p);
                *removed += 1;
            }
        }
    }
    Ok(())
}

fn apply_edit(state: &mut VersionState, edit: VersionEdit) {
    match edit {
        VersionEdit::AddFile(meta) => {
            state.next_file_id = state.next_file_id.max(meta.file_id + 1);
            state.files.insert(meta.file_id, meta);
        }
        VersionEdit::RemoveFile(id) => {
            state.files.remove(&id);
        }
        VersionEdit::AdvanceWalSeq(seq) => {
            state.flushed_wal_seq = state.flushed_wal_seq.max(seq);
        }
        VersionEdit::UpdateExpiredWatermark {
            table_id,
            watermark,
        } => {
            state
                .expired_watermarks
                .entry(table_id)
                .and_modify(|cur| *cur = (*cur).max(watermark))
                .or_insert(watermark);
        }
        VersionEdit::SetGlobalTtl(ttl) => {
            state.ttl_policy.set_global_ttl(ttl);
        }
        VersionEdit::SetTableTtl { table_id, ttl_ms } => {
            state.ttl_policy.set_table_ttl(table_id, ttl_ms);
        }
        VersionEdit::SetDeviceTtl { device_id, ttl_ms } => {
            state.ttl_policy.set_device_ttl(device_id, ttl_ms);
        }
    }
}

fn encode_batch_frame(edits: &[VersionEdit]) -> Vec<u8> {
    let mut batch_payload = Vec::new();
    batch_payload.extend_from_slice(&(edits.len() as u32).to_le_bytes());
    for edit in edits {
        let (kind, sub) = encode_edit(edit);
        batch_payload.push(kind);
        batch_payload.extend_from_slice(&(sub.len() as u32).to_le_bytes());
        batch_payload.extend_from_slice(&sub);
    }

    let crc = crc32fast::hash(&batch_payload);
    let mut frame = Vec::with_capacity(9 + batch_payload.len());
    frame.extend_from_slice(&(batch_payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.push(EDIT_BATCH);
    frame.extend_from_slice(&batch_payload);
    frame
}

fn decode_batch(src: &[u8]) -> Result<Vec<VersionEdit>> {
    if src.len() < 4 {
        return Err(RexError::InvalidFormat("MANIFEST batch count truncated".into()));
    }
    let count = u32::from_le_bytes(src[0..4].try_into().unwrap()) as usize;
    let mut pos = 4usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if pos + 5 > src.len() {
            return Err(RexError::InvalidFormat("MANIFEST batch item header truncated".into()));
        }
        let kind = src[pos];
        let sub_len = u32::from_le_bytes(src[pos + 1..pos + 5].try_into().unwrap()) as usize;
        pos += 5;
        if pos + sub_len > src.len() {
            return Err(RexError::InvalidFormat("MANIFEST batch item payload truncated".into()));
        }
        let edit = decode_edit(kind, &src[pos..pos + sub_len])?;
        out.push(edit);
        pos += sub_len;
    }
    Ok(out)
}

fn encode_edit(edit: &VersionEdit) -> (u8, Vec<u8>) {
    let mut out = Vec::new();
    match edit {
        VersionEdit::AddFile(f) => {
            out.extend_from_slice(&f.file_id.to_le_bytes());
            out.extend_from_slice(&f.partition_id.to_le_bytes());
            out.push(f.is_seq as u8);
            out.extend_from_slice(&f.min_time.to_le_bytes());
            out.extend_from_slice(&f.max_time.to_le_bytes());
            out.extend_from_slice(&f.file_size.to_le_bytes());
            let pb = f.rel_path.as_bytes();
            out.extend_from_slice(&(pb.len() as u16).to_le_bytes());
            out.extend_from_slice(pb);
            (EDIT_ADD_FILE, out)
        }
        VersionEdit::RemoveFile(id) => {
            out.extend_from_slice(&id.to_le_bytes());
            (EDIT_REMOVE_FILE, out)
        }
        VersionEdit::AdvanceWalSeq(seq) => {
            out.extend_from_slice(&seq.to_le_bytes());
            (EDIT_ADVANCE_WAL_SEQ, out)
        }
        VersionEdit::UpdateExpiredWatermark {
            table_id,
            watermark,
        } => {
            out.extend_from_slice(&table_id.to_le_bytes());
            out.extend_from_slice(&watermark.to_le_bytes());
            (EDIT_UPDATE_WATERMARK, out)
        }
        VersionEdit::SetGlobalTtl(opt) => {
            match opt {
                Some(ms) => {
                    out.push(1);
                    out.extend_from_slice(&ms.to_le_bytes());
                }
                None => {
                    out.push(0);
                    out.extend_from_slice(&0i64.to_le_bytes());
                }
            }
            (EDIT_SET_GLOBAL_TTL, out)
        }
        VersionEdit::SetTableTtl { table_id, ttl_ms } => {
            out.extend_from_slice(&table_id.to_le_bytes());
            out.extend_from_slice(&ttl_ms.to_le_bytes());
            (EDIT_SET_TABLE_TTL, out)
        }
        VersionEdit::SetDeviceTtl { device_id, ttl_ms } => {
            out.extend_from_slice(&device_id.to_le_bytes());
            out.extend_from_slice(&ttl_ms.to_le_bytes());
            (EDIT_SET_DEVICE_TTL, out)
        }
    }
}

fn decode_edit(kind: u8, src: &[u8]) -> Result<VersionEdit> {
    match kind {
        EDIT_ADD_FILE => {
            if src.len() < 43 {
                return Err(RexError::InvalidFormat("MANIFEST AddFile truncated".into()));
            }
            let file_id = u64::from_le_bytes(src[0..8].try_into().unwrap());
            let partition_id = i64::from_le_bytes(src[8..16].try_into().unwrap());
            let is_seq = src[16] != 0;
            let min_time = i64::from_le_bytes(src[17..25].try_into().unwrap());
            let max_time = i64::from_le_bytes(src[25..33].try_into().unwrap());
            let file_size = u64::from_le_bytes(src[33..41].try_into().unwrap());
            let plen = u16::from_le_bytes(src[41..43].try_into().unwrap()) as usize;
            if 43 + plen > src.len() {
                return Err(RexError::InvalidFormat("MANIFEST rel_path truncated".into()));
            }
            let rel_path = std::str::from_utf8(&src[43..43 + plen])
                .map_err(|e| RexError::InvalidFormat(format!("Invalid UTF-8 in MANIFEST: {e}")))?
                .to_string();
            Ok(VersionEdit::AddFile(FileMeta {
                file_id,
                partition_id,
                is_seq,
                min_time,
                max_time,
                file_size,
                rel_path,
            }))
        }
        EDIT_REMOVE_FILE => {
            if src.len() < 8 {
                return Err(RexError::InvalidFormat("MANIFEST RemoveFile truncated".into()));
            }
            Ok(VersionEdit::RemoveFile(u64::from_le_bytes(
                src[0..8].try_into().unwrap(),
            )))
        }
        EDIT_ADVANCE_WAL_SEQ => {
            if src.len() < 8 {
                return Err(RexError::InvalidFormat(
                    "MANIFEST AdvanceWalSeq truncated".into(),
                ));
            }
            Ok(VersionEdit::AdvanceWalSeq(u64::from_le_bytes(
                src[0..8].try_into().unwrap(),
            )))
        }
        EDIT_UPDATE_WATERMARK => {
            if src.len() < 12 {
                return Err(RexError::InvalidFormat(
                    "MANIFEST Watermark truncated".into(),
                ));
            }
            Ok(VersionEdit::UpdateExpiredWatermark {
                table_id: u32::from_le_bytes(src[0..4].try_into().unwrap()),
                watermark: i64::from_le_bytes(src[4..12].try_into().unwrap()),
            })
        }
        EDIT_SET_GLOBAL_TTL => {
            if src.len() < 9 {
                return Err(RexError::InvalidFormat("MANIFEST GlobalTtl truncated".into()));
            }
            let present = src[0] != 0;
            let ms = i64::from_le_bytes(src[1..9].try_into().unwrap());
            Ok(VersionEdit::SetGlobalTtl(if present { Some(ms) } else { None }))
        }
        EDIT_SET_TABLE_TTL => {
            if src.len() < 12 {
                return Err(RexError::InvalidFormat("MANIFEST TableTtl truncated".into()));
            }
            Ok(VersionEdit::SetTableTtl {
                table_id: u32::from_le_bytes(src[0..4].try_into().unwrap()),
                ttl_ms: i64::from_le_bytes(src[4..12].try_into().unwrap()),
            })
        }
        EDIT_SET_DEVICE_TTL => {
            if src.len() < 16 {
                return Err(RexError::InvalidFormat("MANIFEST DeviceTtl truncated".into()));
            }
            Ok(VersionEdit::SetDeviceTtl {
                device_id: u64::from_le_bytes(src[0..8].try_into().unwrap()),
                ttl_ms: i64::from_le_bytes(src[8..16].try_into().unwrap()),
            })
        }
        _ => Err(RexError::InvalidFormat(format!(
            "Unknown MANIFEST edit kind: {kind}"
        ))),
    }
}
