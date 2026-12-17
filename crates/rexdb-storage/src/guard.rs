use std::path::Path;
use std::time::{Duration, Instant};

use rexdb_common::{Result, RexError, Timestamp};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskMode {
    /// Normal read/write/compaction operation.
    Normal,
    /// Soft disk threshold reached (<10% or <1GB): pause compaction, optional ring-buffer eviction.
    Degraded,
    /// Hard disk threshold reached (<3% or <256MB): reject writes, allow reads & deletion only.
    ReadOnly,
}

#[derive(Debug, Clone, Copy)]
pub struct DiskSpaceInfo {
    pub total_bytes: u64,
    pub available_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct DiskGuardConfig {
    pub auto_probe: bool,
    pub soft_free_ratio: f64,
    pub soft_free_bytes: u64,
    pub hard_free_ratio: f64,
    pub hard_free_bytes: u64,
    pub probe_interval_ms: u64,
}

impl Default for DiskGuardConfig {
    fn default() -> Self {
        Self {
            auto_probe: true,
            soft_free_ratio: 0.10,
            soft_free_bytes: 1024 * 1024 * 1024, // 1 GB
            hard_free_ratio: 0.03,
            hard_free_bytes: 256 * 1024 * 1024,  // 256 MB
            probe_interval_ms: 5_000,
        }
    }
}

/// Real OS disk-space monitor with automatic Normal -> Degraded -> ReadOnly transitions.
pub struct DiskGuard {
    config: DiskGuardConfig,
    manual_override: Option<DiskMode>,
    cached_mode: DiskMode,
    last_probe: Option<Instant>,
}

impl DiskGuard {
    pub fn new(config: DiskGuardConfig) -> Self {
        Self {
            config,
            manual_override: None,
            cached_mode: DiskMode::Normal,
            last_probe: None,
        }
    }

    pub fn set_manual_override(&mut self, mode: Option<DiskMode>) {
        self.manual_override = mode;
        if let Some(m) = mode {
            self.cached_mode = m;
        }
    }

    /// Pure evaluation function for deterministic threshold testing.
    pub fn evaluate(&self, info: DiskSpaceInfo) -> DiskMode {
        if info.total_bytes == 0 {
            return DiskMode::Normal;
        }
        let free_ratio = (info.available_bytes as f64) / (info.total_bytes as f64);
        if free_ratio < self.config.hard_free_ratio
            || info.available_bytes < self.config.hard_free_bytes
        {
            DiskMode::ReadOnly
        } else if free_ratio < self.config.soft_free_ratio
            || info.available_bytes < self.config.soft_free_bytes
        {
            DiskMode::Degraded
        } else {
            DiskMode::Normal
        }
    }

    /// Checks current disk mode, refreshing from OS at most once per `probe_interval_ms`.
    pub fn current_mode(&mut self, path: &Path) -> DiskMode {
        if let Some(m) = self.manual_override {
            return m;
        }
        if !self.config.auto_probe {
            return self.cached_mode;
        }
        let should_probe = match self.last_probe {
            None => true,
            Some(t) => t.elapsed() >= Duration::from_millis(self.config.probe_interval_ms),
        };
        if should_probe {
            if let Some(info) = query_os_disk_space(path) {
                self.cached_mode = self.evaluate(info);
            }
            self.last_probe = Some(Instant::now());
        }
        self.cached_mode
    }
}

/// Queries real OS filesystem free/total space without external crates.
#[cfg(windows)]
pub fn query_os_disk_space(path: &Path) -> Option<DiskSpaceInfo> {
    use std::os::windows::ffi::OsStrExt;

    extern "system" {
        fn GetDiskFreeSpaceExW(
            lp_directory_name: *const u16,
            lp_free_bytes_available_to_caller: *mut u64,
            lp_total_number_of_bytes: *mut u64,
            lp_total_number_of_free_bytes: *mut u64,
        ) -> i32;
    }

    let wide: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let mut avail: u64 = 0;
    let mut total: u64 = 0;
    let mut free: u64 = 0;
    let ok = unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut avail as *mut u64,
            &mut total as *mut u64,
            &mut free as *mut u64,
        )
    };
    if ok != 0 {
        Some(DiskSpaceInfo {
            total_bytes: total,
            available_bytes: avail,
        })
    } else {
        None
    }
}

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
pub fn query_os_disk_space(path: &Path) -> Option<DiskSpaceInfo> {
    use std::ffi::{c_char, CString};
    use std::os::unix::ffi::OsStrExt;

    #[repr(C)]
    #[allow(dead_code)]
    struct Statvfs {
        f_bsize: u64,
        f_frsize: u64,
        f_blocks: u64,
        f_bfree: u64,
        f_bavail: u64,
        f_files: u64,
        f_ffree: u64,
        f_favail: u64,
        f_fsid: u64,
        f_flag: u64,
        f_namemax: u64,
        __f_spare: [i32; 6],
    }

    extern "C" {
        fn statvfs(path: *const c_char, buf: *mut Statvfs) -> i32;
    }

    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut stat = std::mem::MaybeUninit::<Statvfs>::zeroed();
    let rc = unsafe { statvfs(c_path.as_ptr(), stat.as_mut_ptr()) };
    if rc == 0 {
        let s = unsafe { stat.assume_init() };
        let block_size = if s.f_frsize > 0 { s.f_frsize } else { s.f_bsize };
        Some(DiskSpaceInfo {
            total_bytes: s.f_blocks.saturating_mul(block_size),
            available_bytes: s.f_bavail.saturating_mul(block_size),
        })
    } else {
        None
    }
}

#[cfg(not(any(windows, all(target_os = "linux", target_pointer_width = "64"))))]
pub fn query_os_disk_space(_path: &Path) -> Option<DiskSpaceInfo> {
    None
}

#[derive(Debug, Clone, Copy)]
pub struct ClockSkewConfig {
    pub enabled: bool,
    /// Reject timestamps earlier than `reference_now_ms - max_past_ms` (e.g. 1970 RTC battery loss).
    pub max_past_ms: i64,
    /// Reject timestamps later than `reference_now_ms + max_future_ms` (e.g. 2099 clock jump).
    pub max_future_ms: i64,
}

impl Default for ClockSkewConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_past_ms: 365 * 86_400_000, // 1 year
            max_future_ms: 3_600_000,      // 1 hour
        }
    }
}

impl ClockSkewConfig {
    pub fn validate(&self, timestamps: &[Timestamp], now_ms: Timestamp) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        let min_allowed = now_ms.saturating_sub(self.max_past_ms);
        let max_allowed = now_ms.saturating_add(self.max_future_ms);
        for &t in timestamps {
            if t < min_allowed || t > max_allowed {
                return Err(RexError::InvalidArgument(format!(
                    "Timestamp {t} outside allowed clock-skew window [{min_allowed}, {max_allowed}]"
                )));
            }
        }
        Ok(())
    }
}
