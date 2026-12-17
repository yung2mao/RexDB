use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use rexdb_common::{Result, RexError, TableId, Timestamp};

const EDIT_ADD_FILE: u8 = 1;
const EDIT_REMOVE_FILE: u8 = 2;
const EDIT_ADVANCE_WAL_SEQ: u8 = 3;
const EDIT_UPDATE_WATERMARK: u8 = 4;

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
    UpdateExpiredWatermark { table_id: TableId, watermark: Timestamp },
}

#[derive(Debug, Clone, Default)]
pub struct VersionState {
    pub files: BTreeMap<u64, FileMeta>,
    pub flushed_wal_seq: u64,
    pub next_file_id: u64,
    pub expired_watermarks: HashMap<TableId, Timestamp>,
}

/// Append-only CRC32-protected MANIFEST tracking atomic file visibility & WAL watermarks.
pub struct Manifest {
    path: PathBuf,
    file: File,
    pub state: VersionState,
}

impl Manifest {
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self> {
        let dir = data_dir.as_ref();
        fs::create_dir_all(dir)?;
        let path = dir.join("MANIFEST");

        let mut state = VersionState {
            next_file_id: 1,
            ..Default::default()
        };

        if path.exists() {
            let mut raw = Vec::new();
            File::open(&path)?.read_to_end(&mut raw)?;
            let mut pos = 0usize;
            let mut valid_end = 0usize;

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

                let edit = decode_edit(kind, payload)?;
                apply_edit(&mut state, edit);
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

        Ok(Self { path, file, state })
    }

    pub fn allocate_file_id(&mut self) -> u64 {
        let id = self.state.next_file_id;
        self.state.next_file_id += 1;
        id
    }

    /// Atomically commits a batch of `VersionEdit`s to `MANIFEST` and `fsync`s.
    pub fn commit_edits(&mut self, edits: Vec<VersionEdit>) -> Result<()> {
        for edit in edits {
            let (kind, payload) = encode_edit(&edit);
            let crc = crc32fast::hash(&payload);
            let mut hdr = [0u8; 9];
            hdr[0..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
            hdr[4..8].copy_from_slice(&crc.to_le_bytes());
            hdr[8] = kind;
            self.file.write_all(&hdr)?;
            self.file.write_all(&payload)?;
            apply_edit(&mut self.state, edit);
        }
        self.file.sync_all()?;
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
    }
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
        _ => Err(RexError::InvalidFormat(format!(
            "Unknown MANIFEST edit kind: {kind}"
        ))),
    }
}
