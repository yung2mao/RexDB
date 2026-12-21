use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use rexdb_common::{Result, RexError};

const REC_CREATE_ROLE: u8 = 1;
const REC_GRANT_RULE: u8 = 2;
const REC_CREATE_USER: u8 = 3;
const REC_GRANT_ROLE: u8 = 4;
const REC_SET_USER_DISABLED: u8 = 5;
const REC_CHANGE_PASSWORD: u8 = 6;

/// Access privilege levels enforced by `AuthStore`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Privilege {
    Read = 1,
    Write = 2,
    Delete = 3,
    Admin = 4,
}

impl Privilege {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Read),
            2 => Some(Self::Write),
            3 => Some(Self::Delete),
            4 => Some(Self::Admin),
            _ => None,
        }
    }
}

/// Resource scope for fine-grained IIoT / multi-tenant ACLs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AclScope {
    /// Full instance access (`*`).
    Global,
    /// Tree path prefix match (e.g. `"root.st01."` matches `"root.st01.inv01"`).
    PathPrefix(String),
    /// Table-level access (`tbl::<table>/...`).
    Table(String),
    /// Multi-tenant Tag-level access (`tbl::<table>/.../<tag_key>=<tag_val>`).
    TenantTag {
        table: String,
        tag_key: String,
        tag_val: String,
    },
}

impl AclScope {
    pub fn matches_target(&self, target_path: &str) -> bool {
        match self {
            AclScope::Global => true,
            AclScope::PathPrefix(prefix) => {
                if let Some(base) = prefix.strip_suffix('*') {
                    target_path.starts_with(base)
                } else {
                    target_path == prefix || target_path.starts_with(&format!("{prefix}."))
                }
            }
            AclScope::Table(table) => {
                target_path == table || target_path.starts_with(&format!("tbl::{table}/"))
            }
            AclScope::TenantTag {
                table,
                tag_key,
                tag_val,
            } => {
                if !target_path.starts_with(&format!("tbl::{table}/")) {
                    return false;
                }
                let needle = format!("/{tag_key}={tag_val}");
                target_path.ends_with(&needle) || target_path.contains(&format!("{needle}/"))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclRule {
    pub scope: AclScope,
    pub privilege: Privilege,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Role {
    pub name: String,
    pub rules: Vec<AclRule>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserRecord {
    pub username: String,
    pub salt: String,
    pub password_hash: String,
    pub roles: Vec<String>,
    pub disabled: bool,
}

/// Safe public user view containing only username, roles, and disabled flag (never hash or salt).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserSummary {
    pub username: String,
    pub roles: Vec<String>,
    pub disabled: bool,
}

/// Authenticated user session passed into `AuthStore::authorize`.
#[derive(Debug, Clone)]
pub struct AuthSession {
    pub username: String,
    pub roles: Vec<String>,
}

/// Immutable snapshot cloned via `Arc` on hot authorization paths.
#[derive(Debug, Clone, Default)]
struct AuthSnapshot {
    roles: HashMap<String, Role>,
    users: HashMap<String, UserRecord>,
}

/// Persistent RBAC + Path/Table/Tenant-Tag ACL store backed by CRC32-protected `auth.wal`.
pub struct AuthStore {
    wal_path: PathBuf,
    wal_file: std::sync::Mutex<File>,
    synced_wal_len: AtomicU64,
    snapshot: RwLock<Arc<AuthSnapshot>>,
    /// Bounded fast-path cache mapping `(username, stored_password_hash) -> sha256(salt:password)`
    /// so repeated HTTP Basic Auth requests avoid re-running PBKDF2 on every packet while
    /// keeping 10,000-round PBKDF2-HMAC-SHA256 at rest and instant revocation on user disable/update.
    verified_cache: RwLock<HashMap<(String, String), [u8; 32]>>,
}

impl AuthStore {
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self> {
        let dir = data_dir.as_ref();
        fs::create_dir_all(dir)?;
        let wal_path = dir.join("auth.wal");

        let (snap, valid_end) = replay_auth_wal(&wal_path, true)?;

        #[cfg(unix)]
        let created_new = !wal_path.exists();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&wal_path)?;
        #[cfg(unix)]
        if created_new {
            if let Ok(dir_file) = File::open(dir) {
                let _ = dir_file.sync_all();
            }
        }

        Ok(Self {
            wal_path,
            wal_file: std::sync::Mutex::new(file),
            synced_wal_len: AtomicU64::new(valid_end as u64),
            snapshot: RwLock::new(Arc::new(snap)),
            verified_cache: RwLock::new(HashMap::new()),
        })
    }

    /// Detects external appends to `auth.wal` (e.g. from `rexdb-server user disable-user`
    /// or `change-password` CLI invoked while the server is running), reloads the snapshot,
    /// and immediately clears `verified_cache` so revoked/changed credentials cannot bypass auth.
    fn reload_if_changed_on_disk(&self) {
        let Ok(meta) = fs::metadata(&self.wal_path) else {
            return;
        };
        let disk_len = meta.len();
        if disk_len == self.synced_wal_len.load(Ordering::Acquire) {
            return;
        }
        let _wal_guard = self.wal_file.lock().unwrap();
        let Ok(meta2) = fs::metadata(&self.wal_path) else {
            return;
        };
        let disk_len2 = meta2.len();
        if disk_len2 == self.synced_wal_len.load(Ordering::Acquire) {
            return;
        }
        if let Ok((fresh_snap, valid_end)) = replay_auth_wal(&self.wal_path, false) {
            *self.snapshot.write().unwrap() = Arc::new(fresh_snap);
            self.verified_cache.write().unwrap().clear();
            self.synced_wal_len
                .store(valid_end as u64, Ordering::Release);
        }
    }

    /// Returns a consistent byte snapshot of `auth.wal` for online hot backups.
    pub fn snapshot_wal_bytes(&self) -> Result<Vec<u8>> {
        self.reload_if_changed_on_disk();
        let _wal_guard = self.wal_file.lock().unwrap();
        if !self.wal_path.exists() {
            return Ok(Vec::new());
        }
        Ok(fs::read(&self.wal_path)?)
    }

    pub fn create_role(&self, name: impl Into<String>) -> Result<()> {
        let name = name.into();
        let mut payload = Vec::new();
        write_str(&mut payload, &name);
        self.append_and_apply(REC_CREATE_ROLE, &payload)
    }

    pub fn grant_rule(&self, role_name: &str, rule: AclRule) -> Result<()> {
        let mut payload = Vec::new();
        write_str(&mut payload, role_name);
        payload.push(rule.privilege as u8);
        match &rule.scope {
            AclScope::Global => payload.push(0),
            AclScope::PathPrefix(p) => {
                payload.push(1);
                write_str(&mut payload, p);
            }
            AclScope::Table(t) => {
                payload.push(2);
                write_str(&mut payload, t);
            }
            AclScope::TenantTag {
                table,
                tag_key,
                tag_val,
            } => {
                payload.push(3);
                write_str(&mut payload, table);
                write_str(&mut payload, tag_key);
                write_str(&mut payload, tag_val);
            }
        }
        self.append_and_apply(REC_GRANT_RULE, &payload)
    }

    pub fn create_user(&self, username: impl Into<String>, password: &str) -> Result<()> {
        let username = username.into();
        // H6: creating over an existing user used to wipe their password and
        // roles; it must fail instead.
        if self.snapshot.read().unwrap().users.contains_key(&username) {
            return Err(RexError::InvalidArgument(format!(
                "user already exists: {username}"
            )));
        }
        let salt = generate_random_pbkdf2_salt();
        let hash = hash_password(&salt, password);
        let mut payload = Vec::new();
        write_str(&mut payload, &username);
        write_str(&mut payload, &salt);
        write_str(&mut payload, &hash);
        self.append_and_apply(REC_CREATE_USER, &payload)
    }

    pub fn grant_role(&self, username: &str, role_name: &str) -> Result<()> {
        // H6: granting a role to a missing user used to write a WAL record
        // that silently matched nobody; it must fail instead.
        if !self.snapshot.read().unwrap().users.contains_key(username) {
            return Err(RexError::InvalidArgument(format!(
                "user not found: {username}"
            )));
        }
        let mut payload = Vec::new();
        write_str(&mut payload, username);
        write_str(&mut payload, role_name);
        self.append_and_apply(REC_GRANT_ROLE, &payload)
    }

    /// Whether `username` currently exists in the store.
    pub fn user_exists(&self, username: &str) -> bool {
        self.snapshot
            .read()
            .unwrap()
            .users
            .contains_key(username)
    }

    /// Lists all users (username, roles, disabled flag) sorted by username.
    /// Never exposes password hashes or salts.
    pub fn list_users(&self) -> Vec<UserSummary> {
        self.reload_if_changed_on_disk();
        let snap = self.snapshot.read().unwrap();
        let mut out: Vec<UserSummary> = snap
            .users
            .values()
            .map(|u| UserSummary {
                username: u.username.clone(),
                roles: u.roles.clone(),
                disabled: u.disabled,
            })
            .collect();
        out.sort_by(|a, b| a.username.cmp(&b.username));
        out
    }

    /// Returns a safe `UserSummary` for a single user without password hash or salt.
    pub fn get_user_summary(&self, username: &str) -> Option<UserSummary> {
        self.reload_if_changed_on_disk();
        let snap = self.snapshot.read().unwrap();
        snap.users.get(username).map(|u| UserSummary {
            username: u.username.clone(),
            roles: u.roles.clone(),
            disabled: u.disabled,
        })
    }

    /// Evicts all cached password verification tokens for `username`.
    pub fn invalidate_user_cache(&self, username: &str) {
        let mut cache = self.verified_cache.write().unwrap();
        cache.retain(|(u, _), _| u != username);
    }

    /// Returns `true` if `verified_cache` currently holds an entry for `username`.
    pub fn verified_cache_contains(&self, username: &str) -> bool {
        let cache = self.verified_cache.read().unwrap();
        cache.keys().any(|(u, _)| u == username)
    }

    pub fn set_user_disabled(&self, username: &str, disabled: bool) -> Result<()> {
        self.reload_if_changed_on_disk();
        if !self.snapshot.read().unwrap().users.contains_key(username) {
            return Err(RexError::InvalidArgument(format!(
                "user not found: {username}"
            )));
        }
        let mut payload = Vec::new();
        write_str(&mut payload, username);
        payload.push(if disabled { 1 } else { 0 });
        self.append_and_apply(REC_SET_USER_DISABLED, &payload)?;
        self.invalidate_user_cache(username);
        Ok(())
    }

    /// Updates a user's password with a fresh PBKDF2-HMAC-SHA256 salt & hash,
    /// preserving roles and disabled status, and immediately invalidating `verified_cache`.
    pub fn change_password(&self, username: &str, new_password: &str) -> Result<()> {
        if new_password.is_empty() {
            return Err(RexError::InvalidArgument(
                "password cannot be empty".into(),
            ));
        }
        self.reload_if_changed_on_disk();
        if !self.snapshot.read().unwrap().users.contains_key(username) {
            return Err(RexError::InvalidArgument(format!(
                "user not found: {username}"
            )));
        }
        let salt = generate_random_pbkdf2_salt();
        let hash = hash_password(&salt, new_password);
        let mut payload = Vec::new();
        write_str(&mut payload, username);
        write_str(&mut payload, &salt);
        write_str(&mut payload, &hash);
        self.append_and_apply(REC_CHANGE_PASSWORD, &payload)?;
        self.invalidate_user_cache(username);
        Ok(())
    }

    /// Authenticates `username` + `password` against the lock-free `Arc<AuthSnapshot>`.
    pub fn authenticate(&self, username: &str, password: &str) -> Result<AuthSession> {
        self.reload_if_changed_on_disk();
        let snap = Arc::clone(&self.snapshot.read().unwrap());
        let user = snap
            .users
            .get(username)
            .ok_or_else(|| RexError::InvalidArgument("Invalid username or password".into()))?;
        if user.disabled {
            self.invalidate_user_cache(username);
            return Err(RexError::InvalidArgument("User account is disabled".into()));
        }
        let cache_key = (user.username.clone(), user.password_hash.clone());
        let fast_token = fast_verify_token(&user.salt, password);
        let cache_hit = {
            let cache = self.verified_cache.read().unwrap();
            cache
                .get(&cache_key)
                .map(|cached| constant_time_eq(cached, &fast_token))
                .unwrap_or(false)
        };
        if !cache_hit {
            let expected = hash_password(&user.salt, password);
            if !constant_time_eq(expected.as_bytes(), user.password_hash.as_bytes()) {
                return Err(RexError::InvalidArgument("Invalid username or password".into()));
            }
            let mut cache = self.verified_cache.write().unwrap();
            if cache.len() >= 4096 {
                cache.clear();
            }
            cache.insert(cache_key, fast_token);
        }
        Ok(AuthSession {
            username: user.username.clone(),
            roles: user.roles.clone(),
        })
    }

    /// Authorizes `session` to perform `privilege` on `target_path` (Tree path or `tbl::...`).
    /// `Privilege::Admin` on a matching scope implies all lower privileges.
    /// Also checks live `disabled` status in `AuthSnapshot` so disabled users lose access immediately.
    pub fn authorize(
        &self,
        session: &AuthSession,
        privilege: Privilege,
        target_path: &str,
    ) -> Result<()> {
        self.reload_if_changed_on_disk();
        let snap = Arc::clone(&self.snapshot.read().unwrap());
        if let Some(u) = snap.users.get(&session.username) {
            if u.disabled {
                return Err(RexError::InvalidArgument(format!(
                    "Permission denied: user '{}' is disabled",
                    session.username
                )));
            }
        }
        for role_name in &session.roles {
            if let Some(role) = snap.roles.get(role_name) {
                for rule in &role.rules {
                    let priv_ok =
                        rule.privilege == Privilege::Admin || rule.privilege == privilege;
                    if priv_ok && rule.scope.matches_target(target_path) {
                        return Ok(());
                    }
                }
            }
        }
        Err(RexError::InvalidArgument(format!(
            "Permission denied: user '{}' lacks {:?} on '{}'",
            session.username, privilege, target_path
        )))
    }

    fn append_and_apply(&self, kind: u8, payload: &[u8]) -> Result<()> {
        let crc = crc32fast::hash(payload);
        let mut hdr = [0u8; 9];
        hdr[0..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        hdr[4..8].copy_from_slice(&crc.to_le_bytes());
        hdr[8] = kind;

        {
            let mut f = self.wal_file.lock().unwrap();
            f.write_all(&hdr)?;
            f.write_all(payload)?;
            f.sync_all()?;
            if let Ok(meta) = f.metadata() {
                self.synced_wal_len.store(meta.len(), Ordering::Release);
            }
        }

        let mut guard = self.snapshot.write().unwrap();
        let mut next = (**guard).clone();
        apply_auth_record(&mut next, kind, payload)?;
        *guard = Arc::new(next);
        Ok(())
    }
}

fn replay_auth_wal(wal_path: &Path, truncate_tail: bool) -> Result<(AuthSnapshot, usize)> {
    let mut snap = AuthSnapshot::default();
    let mut valid_end = 0usize;
    if wal_path.exists() {
        let mut raw = Vec::new();
        File::open(wal_path)?.read_to_end(&mut raw)?;
        let mut pos = 0usize;

        while pos + 9 <= raw.len() {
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
            apply_auth_record(&mut snap, kind, payload)?;
            pos = rec_end;
            valid_end = pos;
        }

        if truncate_tail && valid_end < raw.len() {
            let f = OpenOptions::new().write(true).open(wal_path)?;
            f.set_len(valid_end as u64)?;
            f.sync_all()?;
        }
    }
    Ok((snap, valid_end))
}

fn apply_auth_record(snap: &mut AuthSnapshot, kind: u8, payload: &[u8]) -> Result<()> {
    let mut pos = 0usize;
    match kind {
        REC_CREATE_ROLE => {
            let name = read_str(payload, &mut pos)?;
            snap.roles
                .entry(name.clone())
                .or_insert_with(|| Role { name, rules: Vec::new() });
        }
        REC_GRANT_RULE => {
            let role_name = read_str(payload, &mut pos)?;
            if pos + 2 > payload.len() {
                return Err(RexError::InvalidFormat("Auth rule truncated".into()));
            }
            let privilege = Privilege::from_u8(payload[pos])
                .ok_or_else(|| RexError::InvalidFormat("Invalid privilege byte".into()))?;
            let scope_tag = payload[pos + 1];
            pos += 2;
            let scope = match scope_tag {
                0 => AclScope::Global,
                1 => AclScope::PathPrefix(read_str(payload, &mut pos)?),
                2 => AclScope::Table(read_str(payload, &mut pos)?),
                3 => {
                    let table = read_str(payload, &mut pos)?;
                    let tag_key = read_str(payload, &mut pos)?;
                    let tag_val = read_str(payload, &mut pos)?;
                    AclScope::TenantTag {
                        table,
                        tag_key,
                        tag_val,
                    }
                }
                _ => return Err(RexError::InvalidFormat("Unknown ACL scope tag".into())),
            };
            let role = snap
                .roles
                .entry(role_name.clone())
                .or_insert_with(|| Role {
                    name: role_name,
                    rules: Vec::new(),
                });
            role.rules.push(AclRule { scope, privilege });
        }
        REC_CREATE_USER => {
            let username = read_str(payload, &mut pos)?;
            let salt = read_str(payload, &mut pos)?;
            let password_hash = read_str(payload, &mut pos)?;
            snap.users.insert(
                username.clone(),
                UserRecord {
                    username,
                    salt,
                    password_hash,
                    roles: Vec::new(),
                    disabled: false,
                },
            );
        }
        REC_GRANT_ROLE => {
            let username = read_str(payload, &mut pos)?;
            let role_name = read_str(payload, &mut pos)?;
            if let Some(u) = snap.users.get_mut(&username) {
                if !u.roles.contains(&role_name) {
                    u.roles.push(role_name);
                }
            }
        }
        REC_SET_USER_DISABLED => {
            let username = read_str(payload, &mut pos)?;
            if pos >= payload.len() {
                return Err(RexError::InvalidFormat("Auth disable record truncated".into()));
            }
            if let Some(u) = snap.users.get_mut(&username) {
                u.disabled = payload[pos] != 0;
            }
        }
        REC_CHANGE_PASSWORD => {
            let username = read_str(payload, &mut pos)?;
            let salt = read_str(payload, &mut pos)?;
            let password_hash = read_str(payload, &mut pos)?;
            if let Some(u) = snap.users.get_mut(&username) {
                u.salt = salt;
                u.password_hash = password_hash;
            }
        }
        _ => return Err(RexError::InvalidFormat(format!("Unknown auth WAL kind {kind}"))),
    }
    Ok(())
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    let b = s.as_bytes();
    out.extend_from_slice(&(b.len() as u16).to_le_bytes());
    out.extend_from_slice(b);
}

fn read_str(src: &[u8], pos: &mut usize) -> Result<String> {
    if *pos + 2 > src.len() {
        return Err(RexError::InvalidFormat("Auth string len truncated".into()));
    }
    let len = u16::from_le_bytes(src[*pos..*pos + 2].try_into().unwrap()) as usize;
    *pos += 2;
    if *pos + len > src.len() {
        return Err(RexError::InvalidFormat("Auth string body truncated".into()));
    }
    let s = std::str::from_utf8(&src[*pos..*pos + len])
        .map_err(|e| RexError::InvalidFormat(format!("Invalid UTF-8 in auth WAL: {e}")))?
        .to_string();
    *pos += len;
    Ok(s)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

const PBKDF2_PREFIX: &str = "pbkdf2_sha256$";
const PBKDF2_DEFAULT_ITERS: u32 = 10_000;

fn fast_verify_token(salt: &str, password: &str) -> [u8; 32] {
    let mut buf = Vec::with_capacity(salt.len() + password.len() + 1);
    buf.extend_from_slice(salt.as_bytes());
    buf.push(b':');
    buf.extend_from_slice(password.as_bytes());
    sha256(&buf)
}

#[cfg(unix)]
fn fill_random_salt_bytes(raw: &mut [u8; 16]) -> bool {
    if let Ok(mut f) = File::open("/dev/urandom") {
        return f.read_exact(raw).is_ok();
    }
    false
}

#[cfg(not(unix))]
fn fill_random_salt_bytes(_raw: &mut [u8; 16]) -> bool {
    false
}

/// Generates a per-user random 128-bit salt encoded as `pbkdf2_sha256$<iters>$<32-hex>`.
fn generate_random_pbkdf2_salt() -> String {
    let mut raw = [0u8; 16];
    if !fill_random_salt_bytes(&mut raw) {
        use std::collections::hash_map::RandomState;
        use std::hash::{BuildHasher, Hasher};
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::time::{SystemTime, UNIX_EPOCH};

        static SALT_SEQ: AtomicU64 = AtomicU64::new(1);
        let mut entropy = Vec::with_capacity(48);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        entropy.extend_from_slice(&nanos.to_le_bytes());
        entropy.extend_from_slice(&std::process::id().to_le_bytes());
        entropy.extend_from_slice(&SALT_SEQ.fetch_add(1, Ordering::Relaxed).to_le_bytes());
        let rs1 = RandomState::new().build_hasher().finish();
        let rs2 = RandomState::new().build_hasher().finish();
        entropy.extend_from_slice(&rs1.to_le_bytes());
        entropy.extend_from_slice(&rs2.to_le_bytes());
        let digest = sha256(&entropy);
        raw.copy_from_slice(&digest[..16]);
    }
    let mut hex = String::with_capacity(32);
    for byte in raw {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    format!("{PBKDF2_PREFIX}{PBKDF2_DEFAULT_ITERS}${hex}")
}

/// Computes password hash using PBKDF2-HMAC-SHA256 for modern random salts,
/// while preserving backward compatibility with legacy `rex_salt_*` entries.
fn hash_password(salt: &str, password: &str) -> String {
    if let Some(rest) = salt.strip_prefix(PBKDF2_PREFIX) {
        if let Some((iters_str, salt_hex)) = rest.split_once('$') {
            if let Ok(iters) = iters_str.parse::<u32>() {
                return pbkdf2_hmac_sha256_hex(password.as_bytes(), salt_hex.as_bytes(), iters.max(1));
            }
        }
    }
    salted_sha256_hex(salt, password)
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        let hashed = sha256(key);
        k_block[..32].copy_from_slice(&hashed);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = Vec::with_capacity(64 + data.len());
    for b in k_block {
        ipad.push(b ^ 0x36);
    }
    ipad.extend_from_slice(data);
    let inner = sha256(&ipad);

    let mut opad = Vec::with_capacity(64 + 32);
    for b in k_block {
        opad.push(b ^ 0x5c);
    }
    opad.extend_from_slice(&inner);
    sha256(&opad)
}

/// Pure-Rust RFC 2898 PBKDF2-HMAC-SHA256 (32-byte derived key, hex-encoded).
fn pbkdf2_hmac_sha256_hex(password: &[u8], salt: &[u8], iterations: u32) -> String {
    let mut salt_block = Vec::with_capacity(salt.len() + 4);
    salt_block.extend_from_slice(salt);
    salt_block.extend_from_slice(&1u32.to_be_bytes());

    let mut u = hmac_sha256(password, &salt_block);
    let mut out = u;
    for _ in 1..iterations {
        u = hmac_sha256(password, &u);
        for (o, &x) in out.iter_mut().zip(u.iter()) {
            *o ^= x;
        }
    }

    let mut hex = String::with_capacity(64);
    for byte in out {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

/// Legacy pure-Rust salted iterated SHA-256 (retained for backward-compatible auth.wal replay).
fn salted_sha256_hex(salt: &str, password: &str) -> String {
    let mut input = Vec::with_capacity(salt.len() + password.len() + 1);
    input.extend_from_slice(salt.as_bytes());
    input.push(b':');
    input.extend_from_slice(password.as_bytes());
    let mut digest = sha256(&input);
    for _ in 0..1000 {
        digest = sha256(&digest);
    }
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = data.to_vec();
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_m4_auth_rbac_path_and_tenant_tag_acl() {
        let dir = std::env::temp_dir().join("rexdb_m4_auth_rbac");
        let _ = fs::remove_dir_all(&dir);

        {
            let auth = AuthStore::open(&dir).unwrap();
            auth.create_role("station_op").unwrap();
            auth.grant_rule(
                "station_op",
                AclRule {
                    scope: AclScope::PathPrefix("root.st01.*".into()),
                    privilege: Privilege::Read,
                },
            )
            .unwrap();
            auth.grant_rule(
                "station_op",
                AclRule {
                    scope: AclScope::TenantTag {
                        table: "pv_plant".into(),
                        tag_key: "station".into(),
                        tag_val: "st01".into(),
                    },
                    privilege: Privilege::Write,
                },
            )
            .unwrap();

            auth.create_user("alice", "s3cr3t!").unwrap();
            auth.grant_role("alice", "station_op").unwrap();

            assert!(auth.authenticate("alice", "wrong").is_err());
            let sess = auth.authenticate("alice", "s3cr3t!").unwrap();
            assert!(auth.authorize(&sess, Privilege::Read, "root.st01.inv01").is_ok());
            assert!(auth.authorize(&sess, Privilege::Read, "root.st02.inv01").is_err());
            assert!(auth.authorize(&sess, Privilege::Write, "root.st01.inv01").is_err());
            assert!(auth
                .authorize(&sess, Privilege::Write, "tbl::pv_plant/station=st01/inv=inv01")
                .is_ok());
            assert!(auth
                .authorize(&sess, Privilege::Write, "tbl::pv_plant/station=st02/inv=inv01")
                .is_err());
        }

        // Restart recovery of auth.wal + disable user check
        let recovered = AuthStore::open(&dir).unwrap();
        let sess = recovered.authenticate("alice", "s3cr3t!").unwrap();
        assert!(recovered.authorize(&sess, Privilege::Read, "root.st01.inv99").is_ok());
        recovered.set_user_disabled("alice", true).unwrap();
        assert!(recovered.authenticate("alice", "s3cr3t!").is_err());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_h6_user_management_rejects_missing_and_duplicate_users() {
        let dir = std::env::temp_dir().join("rexdb_h6_user_mgmt");
        let _ = fs::remove_dir_all(&dir);

        let auth = AuthStore::open(&dir).unwrap();
        auth.create_role("reader").unwrap();

        // grant-role on a missing user fails without writing anything.
        let err = auth.grant_role("ghost", "reader").unwrap_err().to_string();
        assert!(err.contains("user not found: ghost"), "err={err}");

        auth.create_user("alice", "pw-original").unwrap();
        auth.grant_role("alice", "reader").unwrap();

        // Re-creating the same user fails and leaves password + roles intact.
        let err = auth
            .create_user("alice", "pw-invasive")
            .unwrap_err()
            .to_string();
        assert!(err.contains("user already exists: alice"), "err={err}");

        assert!(auth.user_exists("alice"));
        assert!(!auth.user_exists("ghost"));

        // Existing credentials still authenticate; the invasive password does not.
        auth.authenticate("alice", "pw-original").unwrap();
        assert!(auth.authenticate("alice", "pw-invasive").is_err());

        // Roles survived the failed re-create.
        let sess = auth.authenticate("alice", "pw-original").unwrap();
        assert_eq!(sess.roles, vec!["reader".to_string()]);

        // Same guarantees after reopening from auth.wal.
        drop(auth);
        let reopened = AuthStore::open(&dir).unwrap();
        assert!(reopened.user_exists("alice"));
        let sess = reopened.authenticate("alice", "pw-original").unwrap();
        assert_eq!(sess.roles, vec!["reader".to_string()]);
        assert!(reopened
            .create_user("alice", "x")
            .unwrap_err()
            .to_string()
            .contains("user already exists: alice"));
        assert!(reopened
            .grant_role("ghost", "reader")
            .unwrap_err()
            .to_string()
            .contains("user not found: ghost"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_a2_1_user_mgmt_list_disable_enable_change_password_and_cache_revocation() {
        let dir = std::env::temp_dir().join("rexdb_a2_1_auth_mgmt");
        let _ = fs::remove_dir_all(&dir);

        let auth = AuthStore::open(&dir).unwrap();
        auth.create_role("ops").unwrap();
        auth.grant_rule(
            "ops",
            AclRule {
                scope: AclScope::Global,
                privilege: Privilege::Read,
            },
        )
        .unwrap();
        auth.create_user("bob", "pw1").unwrap();
        auth.create_user("alice", "pwA").unwrap();
        auth.grant_role("alice", "ops").unwrap();

        // list_users sorted by username, never includes password hash or salt
        let list = auth.list_users();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].username, "alice");
        assert_eq!(list[0].roles, vec!["ops".to_string()]);
        assert!(!list[0].disabled);
        assert_eq!(list[1].username, "bob");
        assert!(list[1].roles.is_empty());
        assert!(!list[1].disabled);

        // Authenticate alice -> populates verified_cache
        let sess = auth.authenticate("alice", "pwA").unwrap();
        assert!(auth.verified_cache_contains("alice"));
        assert!(auth.authorize(&sess, Privilege::Read, "root.a").is_ok());

        // Disable missing user -> Err
        assert!(auth
            .set_user_disabled("ghost", true)
            .unwrap_err()
            .to_string()
            .contains("user not found: ghost"));

        // Disable alice -> immediately evicts verified_cache and rejects auth & authorize
        auth.set_user_disabled("alice", true).unwrap();
        assert!(!auth.verified_cache_contains("alice"));
        assert!(auth.authenticate("alice", "pwA").is_err());
        assert!(auth.authorize(&sess, Privilege::Read, "root.a").is_err());
        assert!(auth.get_user_summary("alice").unwrap().disabled);

        // Enable alice -> succeeds again
        auth.set_user_disabled("alice", false).unwrap();
        let sess2 = auth.authenticate("alice", "pwA").unwrap();
        assert!(auth.verified_cache_contains("alice"));
        assert!(auth.authorize(&sess2, Privilege::Read, "root.a").is_ok());

        // change_password validation: empty password & missing user rejected
        assert!(auth
            .change_password("alice", "")
            .unwrap_err()
            .to_string()
            .contains("password cannot be empty"));
        assert!(auth
            .change_password("ghost", "newpw")
            .unwrap_err()
            .to_string()
            .contains("user not found: ghost"));

        // change_password rotates hash, evicts verified_cache, preserves roles
        auth.change_password("alice", "pwA-new").unwrap();
        assert!(!auth.verified_cache_contains("alice"));
        assert!(auth.authenticate("alice", "pwA").is_err());
        let sess3 = auth.authenticate("alice", "pwA-new").unwrap();
        assert_eq!(sess3.roles, vec!["ops".to_string()]);
        assert!(auth.verified_cache_contains("alice"));

        // External process (second AuthStore on same data_dir) disables alice ->
        // first AuthStore detects auth.wal change and rejects immediately!
        let external_cli = AuthStore::open(&dir).unwrap();
        external_cli.set_user_disabled("alice", true).unwrap();
        assert!(auth.authenticate("alice", "pwA-new").is_err());
        assert!(!auth.verified_cache_contains("alice"));

        // Reopen from scratch verifies durability of change_password & disabled state
        drop(auth);
        drop(external_cli);
        let reopened = AuthStore::open(&dir).unwrap();
        assert!(reopened.get_user_summary("alice").unwrap().disabled);
        assert!(reopened.authenticate("alice", "pwA-new").is_err());
        reopened.set_user_disabled("alice", false).unwrap();
        let sess4 = reopened.authenticate("alice", "pwA-new").unwrap();
        assert_eq!(sess4.roles, vec!["ops".to_string()]);
        assert!(reopened.authenticate("alice", "pwA").is_err());

        let _ = fs::remove_dir_all(&dir);
    }
}
