use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use rexdb_common::{sha256_file, sha256_hex, Result, RexError, Sha256};

pub const BACKUP_MANIFEST_FILENAME: &str = "backup_manifest.json";
pub const BACKUP_MANIFEST_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupFileEntry {
    pub path: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupManifest {
    pub version: u32,
    pub created_at_ms: i64,
    pub file_count: usize,
    pub total_bytes: u64,
    pub files: Vec<BackupFileEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupReport {
    pub target_dir: String,
    pub files_copied: usize,
    pub total_bytes: u64,
    pub duration_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    pub backup_dir: String,
    pub data_dir: String,
    pub files_restored: usize,
    pub total_bytes: u64,
}

impl BackupManifest {
    pub fn to_json(&self) -> String {
        let mut out = String::with_capacity(256 + self.files.len() * 128);
        out.push_str("{\n");
        out.push_str(&format!("  \"version\": {},\n", self.version));
        out.push_str(&format!("  \"created_at_ms\": {},\n", self.created_at_ms));
        out.push_str(&format!("  \"file_count\": {},\n", self.file_count));
        out.push_str(&format!("  \"total_bytes\": {},\n", self.total_bytes));
        out.push_str("  \"files\": [\n");
        for (idx, f) in self.files.iter().enumerate() {
            let comma = if idx + 1 < self.files.len() { "," } else { "" };
            out.push_str(&format!(
                "    {{\"path\": \"{}\", \"size\": {}, \"sha256\": \"{}\"}}{comma}\n",
                escape_json_str(&f.path),
                f.size,
                escape_json_str(&f.sha256)
            ));
        }
        out.push_str("  ]\n}\n");
        out
    }

    pub fn from_json(raw: &str) -> Result<Self> {
        let mut parser = JsonParser::new(raw);
        let root = parser.parse_value()?;
        parser.skip_ws();
        if !parser.is_eof() {
            return Err(RexError::InvalidFormat(
                "Trailing characters in backup_manifest.json".into(),
            ));
        }
        let obj = match root {
            JsonVal::Object(entries) => entries,
            _ => {
                return Err(RexError::InvalidFormat(
                    "backup_manifest.json root must be a JSON object".into(),
                ));
            }
        };

        let version = find_u64(&obj, "version")? as u32;
        if version != BACKUP_MANIFEST_VERSION {
            return Err(RexError::InvalidFormat(format!(
                "Unsupported backup manifest version: {version}"
            )));
        }
        let created_at_ms = find_i64(&obj, "created_at_ms")?;
        let file_count = find_u64(&obj, "file_count")? as usize;
        let total_bytes = find_u64(&obj, "total_bytes")?;

        let files_val = obj
            .iter()
            .find(|(k, _)| k == "files")
            .map(|(_, v)| v)
            .ok_or_else(|| {
                RexError::InvalidFormat("backup_manifest.json missing 'files' array".into())
            })?;
        let JsonVal::Array(items) = files_val else {
            return Err(RexError::InvalidFormat(
                "backup_manifest.json 'files' must be an array".into(),
            ));
        };

        let mut files = Vec::with_capacity(items.len());
        let mut seen = HashSet::with_capacity(items.len());
        for item in items {
            let JsonVal::Object(entry_obj) = item else {
                return Err(RexError::InvalidFormat(
                    "backup_manifest.json file entry must be an object".into(),
                ));
            };
            let path = find_str(entry_obj, "path")?;
            validate_rel_path(&path)?;
            if !seen.insert(path.clone()) {
                return Err(RexError::InvalidFormat(format!(
                    "Duplicate file path in backup_manifest.json: {path}"
                )));
            }
            let size = find_u64(entry_obj, "size")?;
            let sha256 = find_str(entry_obj, "sha256")?;
            if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(RexError::InvalidFormat(format!(
                    "Invalid SHA256 digest for '{path}' in backup_manifest.json"
                )));
            }
            files.push(BackupFileEntry { path, size, sha256 });
        }

        if files.len() != file_count {
            return Err(RexError::InvalidFormat(format!(
                "backup_manifest.json file_count mismatch: header={file_count}, actual={}",
                files.len()
            )));
        }

        Ok(Self {
            version,
            created_at_ms,
            file_count,
            total_bytes,
            files,
        })
    }
}

/// Validates a relative path from `backup_manifest.json` against path traversal.
pub fn validate_rel_path(rel: &str) -> Result<()> {
    if rel.is_empty() || rel.starts_with('/') || rel.contains('\\') || rel.contains(':') {
        return Err(RexError::InvalidFormat(format!(
            "Unsafe relative path in backup manifest: '{rel}'"
        )));
    }
    for comp in rel.split('/') {
        if comp.is_empty() || comp == "." || comp == ".." {
            return Err(RexError::InvalidFormat(format!(
                "Unsafe path component in backup manifest: '{rel}'"
            )));
        }
    }
    Ok(())
}

/// Writes `data` to `dst`, fsyncs, and returns `(byte_len, lowercase_sha256_hex)`.
pub(crate) fn write_bytes_with_sha256(dst: &Path, data: &[u8]) -> Result<(u64, String)> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut f = File::create(dst)?;
    f.write_all(data)?;
    f.sync_all()?;
    Ok((data.len() as u64, sha256_hex(data)))
}

/// Stream-copies `src` to `dst` in 64 KiB chunks, computing SHA-256 on the fly and fsyncing `dst`.
pub(crate) fn copy_file_with_sha256(src: &Path, dst: &Path) -> Result<(u64, String)> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut reader = File::open(src)?;
    let mut writer = File::create(dst)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        writer.write_all(&buf[..n])?;
        total += n as u64;
    }
    writer.sync_all()?;
    Ok((total, hasher.finalize_hex()))
}

fn rel_to_os_path(base: &Path, rel: &str) -> PathBuf {
    let mut p = base.to_path_buf();
    for seg in rel.split('/') {
        p.push(seg);
    }
    p
}

/// Verifies every file listed in `<backup_dir>/backup_manifest.json` (existence, byte size, SHA-256)
/// BEFORE touching `data_dir`, refuses to overwrite a non-empty `data_dir`, and stages+commits
/// restored files cleanly so a failure never leaves half-finished files in `data_dir`.
pub fn restore_backup(
    backup_dir: impl AsRef<Path>,
    data_dir: impl AsRef<Path>,
) -> Result<RestoreReport> {
    let backup_dir = backup_dir.as_ref();
    let data_dir = data_dir.as_ref();

    if !backup_dir.is_dir() {
        return Err(RexError::InvalidArgument(format!(
            "Backup directory does not exist or is not a directory: {}",
            backup_dir.display()
        )));
    }
    let manifest_path = backup_dir.join(BACKUP_MANIFEST_FILENAME);
    if !manifest_path.is_file() {
        return Err(RexError::InvalidFormat(format!(
            "Missing {} in {}",
            BACKUP_MANIFEST_FILENAME,
            backup_dir.display()
        )));
    }
    let raw_manifest = fs::read_to_string(&manifest_path)?;
    let manifest = BackupManifest::from_json(&raw_manifest)?;

    if !manifest.files.iter().any(|f| f.path == "MANIFEST") {
        return Err(RexError::InvalidFormat(
            "backup_manifest.json does not contain required MANIFEST file".into(),
        ));
    }

    // Refuse to overwrite a non-empty target data_dir
    let data_dir_existed = data_dir.exists();
    if data_dir_existed {
        if !data_dir.is_dir() {
            return Err(RexError::InvalidArgument(format!(
                "Target data_dir exists and is not a directory: {}",
                data_dir.display()
            )));
        }
        if fs::read_dir(data_dir)?.next().is_some() {
            return Err(RexError::InvalidArgument(format!(
                "Target data_dir is not empty (refusing to overwrite): {}",
                data_dir.display()
            )));
        }
    }

    // Phase 1: Full read-only integrity check of all backup files BEFORE touching data_dir.
    let mut verified_total_bytes = 0u64;
    for entry in &manifest.files {
        let src = rel_to_os_path(backup_dir, &entry.path);
        if !src.is_file() {
            return Err(RexError::InvalidFormat(format!(
                "Backup file missing: {}",
                entry.path
            )));
        }
        let (actual_size, actual_sha) = sha256_file(&src)?;
        if actual_size != entry.size {
            return Err(RexError::InvalidFormat(format!(
                "Backup file size mismatch for '{}': expected {}, actual {}",
                entry.path, entry.size, actual_size
            )));
        }
        if !actual_sha.eq_ignore_ascii_case(&entry.sha256) {
            return Err(RexError::InvalidFormat(format!(
                "Backup file SHA256 mismatch for '{}': expected {}, actual {}",
                entry.path, entry.sha256, actual_sha
            )));
        }
        verified_total_bytes = verified_total_bytes.saturating_add(actual_size);
    }
    if verified_total_bytes != manifest.total_bytes {
        return Err(RexError::InvalidFormat(format!(
            "Backup total_bytes mismatch: manifest={}, verified={}",
            manifest.total_bytes, verified_total_bytes
        )));
    }

    // Phase 2: Copy into a sibling staging directory and atomically commit into data_dir.
    let parent_dir = match data_dir.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    };
    fs::create_dir_all(&parent_dir)?;

    static STAGE_SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let stage_dir = parent_dir.join(format!(
        ".rexdb_restore_stage_{}_{}_{}",
        std::process::id(),
        seq,
        nanos
    ));

    let stage_res: Result<()> = (|| {
        fs::create_dir_all(stage_dir.join("data"))?;
        fs::create_dir_all(stage_dir.join("wal"))?;

        for entry in &manifest.files {
            let src = rel_to_os_path(backup_dir, &entry.path);
            let dst = rel_to_os_path(&stage_dir, &entry.path);
            let (copied_size, copied_sha) = copy_file_with_sha256(&src, &dst)?;
            if copied_size != entry.size || !copied_sha.eq_ignore_ascii_case(&entry.sha256) {
                return Err(RexError::InvalidFormat(format!(
                    "Backup file '{}' changed during restore",
                    entry.path
                )));
            }
        }
        Ok(())
    })();

    if let Err(e) = stage_res {
        let _ = fs::remove_dir_all(&stage_dir);
        return Err(e);
    }

    // Commit staging directory into data_dir without leaving half-finished state.
    let commit_res: Result<()> = if !data_dir_existed {
        fs::rename(&stage_dir, data_dir).map_err(RexError::from)
    } else {
        // data_dir already existed as an empty directory: remove empty dir + atomic rename;
        // fall back to moving staged entries if removing the empty dir fails (e.g. mount point).
        match fs::remove_dir(data_dir) {
            Ok(()) => fs::rename(&stage_dir, data_dir).map_err(RexError::from),
            Err(_) => move_dir_contents_with_rollback(&stage_dir, data_dir),
        }
    };

    if let Err(e) = commit_res {
        let _ = fs::remove_dir_all(&stage_dir);
        return Err(e);
    }
    if stage_dir.exists() {
        let _ = fs::remove_dir_all(&stage_dir);
    }

    Ok(RestoreReport {
        backup_dir: backup_dir.display().to_string(),
        data_dir: data_dir.display().to_string(),
        files_restored: manifest.files.len(),
        total_bytes: verified_total_bytes,
    })
}

fn move_dir_contents_with_rollback(stage_dir: &Path, dst_dir: &Path) -> Result<()> {
    let mut moved: Vec<PathBuf> = Vec::new();
    for entry in fs::read_dir(stage_dir)? {
        let entry = entry?;
        let src = entry.path();
        let dst = dst_dir.join(entry.file_name());
        if let Err(e) = fs::rename(&src, &dst) {
            for p in moved {
                if p.is_dir() {
                    let _ = fs::remove_dir_all(p);
                } else {
                    let _ = fs::remove_file(p);
                }
            }
            return Err(RexError::from(e));
        }
        moved.push(dst);
    }
    Ok(())
}

/// Strictly parses a JSON object and extracts the named string field (used by `POST /api/v1/admin/backup`).
pub fn extract_json_string_field(json: &str, field: &str) -> Result<Option<String>> {
    let mut parser = JsonParser::new(json);
    let root = parser
        .parse_value()
        .map_err(|e| RexError::InvalidArgument(format!("Invalid JSON body: {e}")))?;
    parser.skip_ws();
    if !parser.is_eof() {
        return Err(RexError::InvalidArgument(
            "Invalid JSON body: trailing characters".into(),
        ));
    }
    let JsonVal::Object(entries) = root else {
        return Err(RexError::InvalidArgument(
            "JSON request body must be an object".into(),
        ));
    };
    for (k, v) in entries {
        if k == field {
            return match v {
                JsonVal::String(s) => Ok(Some(s)),
                _ => Err(RexError::InvalidArgument(format!(
                    "JSON field '{field}' must be a string"
                ))),
            };
        }
    }
    Ok(None)
}

fn escape_json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out
}

fn find_str(obj: &[(String, JsonVal)], key: &str) -> Result<String> {
    match obj.iter().find(|(k, _)| k == key).map(|(_, v)| v) {
        Some(JsonVal::String(s)) => Ok(s.clone()),
        _ => Err(RexError::InvalidFormat(format!(
            "backup_manifest.json missing string field '{key}'"
        ))),
    }
}

fn find_u64(obj: &[(String, JsonVal)], key: &str) -> Result<u64> {
    match obj.iter().find(|(k, _)| k == key).map(|(_, v)| v) {
        Some(JsonVal::Int(n)) if *n >= 0 => Ok(*n as u64),
        _ => Err(RexError::InvalidFormat(format!(
            "backup_manifest.json missing non-negative integer field '{key}'"
        ))),
    }
}

fn find_i64(obj: &[(String, JsonVal)], key: &str) -> Result<i64> {
    match obj.iter().find(|(k, _)| k == key).map(|(_, v)| v) {
        Some(JsonVal::Int(n)) => Ok(*n),
        _ => Err(RexError::InvalidFormat(format!(
            "backup_manifest.json missing integer field '{key}'"
        ))),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum JsonVal {
    Null,
    Bool(bool),
    Int(i64),
    String(String),
    Array(Vec<JsonVal>),
    Object(Vec<(String, JsonVal)>),
}

struct JsonParser<'a> {
    src: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            src: input.as_bytes(),
            pos: 0,
        }
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.src.len()
    }

    fn peek(&self) -> Option<u8> {
        self.src.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn parse_value(&mut self) -> Result<JsonVal> {
        self.skip_ws();
        let Some(b) = self.peek() else {
            return Err(RexError::InvalidFormat("Unexpected end of JSON".into()));
        };
        match b {
            b'{' => self.parse_object(),
            b'[' => self.parse_array(),
            b'"' => self.parse_string().map(JsonVal::String),
            b't' => self.expect_lit(b"true", JsonVal::Bool(true)),
            b'f' => self.expect_lit(b"false", JsonVal::Bool(false)),
            b'n' => self.expect_lit(b"null", JsonVal::Null),
            b'-' | b'0'..=b'9' => self.parse_int().map(JsonVal::Int),
            _ => Err(RexError::InvalidFormat(format!(
                "Unexpected character '{}' at byte {}",
                b as char, self.pos
            ))),
        }
    }

    fn expect_lit(&mut self, lit: &[u8], val: JsonVal) -> Result<JsonVal> {
        if self.src[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            Ok(val)
        } else {
            Err(RexError::InvalidFormat(format!(
                "Invalid JSON literal at byte {}",
                self.pos
            )))
        }
    }

    fn parse_object(&mut self) -> Result<JsonVal> {
        self.pos += 1; // '{'
        let mut entries = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonVal::Object(entries));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(RexError::InvalidFormat(format!(
                    "Expected string key in JSON object at byte {}",
                    self.pos
                )));
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(RexError::InvalidFormat(format!(
                    "Expected ':' after key '{key}'"
                )));
            }
            self.pos += 1;
            let val = self.parse_value()?;
            entries.push((key, val));
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(JsonVal::Object(entries));
                }
                _ => {
                    return Err(RexError::InvalidFormat(format!(
                        "Expected ',' or '}}' in JSON object at byte {}",
                        self.pos
                    )));
                }
            }
        }
    }

    fn parse_array(&mut self) -> Result<JsonVal> {
        self.pos += 1; // '['
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonVal::Array(items));
        }
        loop {
            let val = self.parse_value()?;
            items.push(val);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(JsonVal::Array(items));
                }
                _ => {
                    return Err(RexError::InvalidFormat(format!(
                        "Expected ',' or ']' in JSON array at byte {}",
                        self.pos
                    )));
                }
            }
        }
    }

    fn parse_string(&mut self) -> Result<String> {
        self.pos += 1; // '"'
        let mut out = String::new();
        while let Some(b) = self.peek() {
            if b == b'"' {
                self.pos += 1;
                return Ok(out);
            }
            if b == b'\\' {
                self.pos += 1;
                let Some(esc) = self.peek() else {
                    return Err(RexError::InvalidFormat("Unterminated escape in JSON string".into()));
                };
                self.pos += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{0008}'),
                    b'f' => out.push('\u{000C}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        if self.pos + 4 > self.src.len() {
                            return Err(RexError::InvalidFormat("Truncated \\u escape".into()));
                        }
                        let hex = std::str::from_utf8(&self.src[self.pos..self.pos + 4])
                            .map_err(|_| RexError::InvalidFormat("Invalid \\u escape".into()))?;
                        let code = u32::from_str_radix(hex, 16)
                            .map_err(|_| RexError::InvalidFormat("Invalid \\u hex".into()))?;
                        let ch = char::from_u32(code)
                            .ok_or_else(|| RexError::InvalidFormat("Invalid unicode scalar".into()))?;
                        out.push(ch);
                        self.pos += 4;
                    }
                    _ => {
                        return Err(RexError::InvalidFormat(format!(
                            "Invalid escape '\\{}' in JSON string",
                            esc as char
                        )));
                    }
                }
            } else if b < 0x20 {
                return Err(RexError::InvalidFormat("Unescaped control char in JSON string".into()));
            } else {
                // Consume valid UTF-8 char
                let rest = std::str::from_utf8(&self.src[self.pos..])
                    .map_err(|e| RexError::InvalidFormat(format!("Invalid UTF-8 in JSON: {e}")))?;
                let ch = rest.chars().next().unwrap();
                out.push(ch);
                self.pos += ch.len_utf8();
            }
        }
        Err(RexError::InvalidFormat("Unterminated JSON string".into()))
    }

    fn parse_int(&mut self) -> Result<i64> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let digits_start = self.pos;
        while let Some(b) = self.peek() {
            if b.is_ascii_digit() {
                self.pos += 1;
            } else {
                break;
            }
        }
        if self.pos == digits_start {
            return Err(RexError::InvalidFormat(format!(
                "Invalid JSON integer at byte {start}"
            )));
        }
        let s = std::str::from_utf8(&self.src[start..self.pos]).unwrap();
        s.parse::<i64>()
            .map_err(|_| RexError::InvalidFormat(format!("Out-of-range JSON integer: {s}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_backup_manifest_json_roundtrip_and_path_validation() {
        let m = BackupManifest {
            version: BACKUP_MANIFEST_VERSION,
            created_at_ms: 1_766_278_000_000,
            file_count: 2,
            total_bytes: 300,
            files: vec![
                BackupFileEntry {
                    path: "MANIFEST".into(),
                    size: 100,
                    sha256: "a".repeat(64),
                },
                BackupFileEntry {
                    path: "data/p_1000/seq_000001.rxf".into(),
                    size: 200,
                    sha256: "b".repeat(64),
                },
            ],
        };
        let json = m.to_json();
        let parsed = BackupManifest::from_json(&json).unwrap();
        assert_eq!(parsed, m);

        // Windows escaped path in JSON request body
        let target = extract_json_string_field(
            r#"{"target_dir": "C:\\Users\\test\\backup_01"}"#,
            "target_dir",
        )
        .unwrap();
        assert_eq!(target.as_deref(), Some(r"C:\Users\test\backup_01"));

        // Reject unsafe traversal paths
        assert!(validate_rel_path("../etc/passwd").is_err());
        assert!(validate_rel_path("/abs/path").is_err());
        assert!(validate_rel_path("a\\b").is_err());
        assert!(validate_rel_path("C:/foo").is_err());
        assert!(validate_rel_path("data/p_1/seq_000001.rxf").is_ok());
    }

    #[test]
    fn test_restore_into_existing_empty_dir_and_reject_traversal() {
        let root = std::env::temp_dir().join("rexdb_a2_3_backup_unit");
        let _ = fs::remove_dir_all(&root);
        let bkp = root.join("bkp");
        fs::create_dir_all(&bkp).unwrap();

        let (sz, sha) = write_bytes_with_sha256(&bkp.join("MANIFEST"), b"").unwrap();
        let manifest = BackupManifest {
            version: BACKUP_MANIFEST_VERSION,
            created_at_ms: 1,
            file_count: 1,
            total_bytes: sz,
            files: vec![BackupFileEntry {
                path: "MANIFEST".into(),
                size: sz,
                sha256: sha.clone(),
            }],
        };
        fs::write(bkp.join(BACKUP_MANIFEST_FILENAME), manifest.to_json()).unwrap();

        // Restore into an existing empty directory succeeds
        let empty_dst = root.join("empty_dst");
        fs::create_dir_all(&empty_dst).unwrap();
        let rep = restore_backup(&bkp, &empty_dst).unwrap();
        assert_eq!(rep.files_restored, 1);
        assert!(empty_dst.join("MANIFEST").is_file());
        assert!(empty_dst.join("wal").is_dir());

        // Manifest with traversal path is rejected before touching destination
        let bad_bkp = root.join("bad_bkp");
        fs::create_dir_all(&bad_bkp).unwrap();
        let bad_manifest = BackupManifest {
            version: BACKUP_MANIFEST_VERSION,
            created_at_ms: 1,
            file_count: 1,
            total_bytes: sz,
            files: vec![BackupFileEntry {
                path: "../escape.txt".into(),
                size: sz,
                sha256: sha,
            }],
        };
        fs::write(bad_bkp.join(BACKUP_MANIFEST_FILENAME), bad_manifest.to_json()).unwrap();
        let bad_dst = root.join("bad_dst");
        assert!(restore_backup(&bad_bkp, &bad_dst).is_err());
        assert!(!bad_dst.exists());

        let _ = fs::remove_dir_all(&root);
    }
}
