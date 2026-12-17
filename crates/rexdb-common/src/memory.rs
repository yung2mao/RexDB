use std::alloc::{GlobalAlloc, Layout, System};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use crate::error::{Result, RexError};

static GLOBAL_ALLOC_ACTIVE: AtomicBool = AtomicBool::new(false);
static GLOBAL_ALLOCATED_BYTES: AtomicUsize = AtomicUsize::new(0);
static GLOBAL_PEAK_ALLOCATED_BYTES: AtomicUsize = AtomicUsize::new(0);

/// Zero-dependency process-wide heap tracking allocator wrapping `std::alloc::System`.
/// Install via `#[global_allocator] static ALLOC: TrackingAllocator = TrackingAllocator;`
/// in binaries to enable real process-heap RSS backstop in `GlobalMemoryPool::watermark_level()`.
pub struct TrackingAllocator;

#[inline]
fn record_alloc(bytes: usize) {
    GLOBAL_ALLOC_ACTIVE.store(true, Ordering::Relaxed);
    let cur = GLOBAL_ALLOCATED_BYTES.fetch_add(bytes, Ordering::Relaxed) + bytes;
    let mut peak = GLOBAL_PEAK_ALLOCATED_BYTES.load(Ordering::Relaxed);
    while cur > peak {
        match GLOBAL_PEAK_ALLOCATED_BYTES.compare_exchange_weak(
            peak,
            cur,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break,
            Err(actual) => peak = actual,
        }
    }
}

#[inline]
fn record_dealloc(bytes: usize) {
    let mut cur = GLOBAL_ALLOCATED_BYTES.load(Ordering::Relaxed);
    loop {
        let next = cur.saturating_sub(bytes);
        match GLOBAL_ALLOCATED_BYTES.compare_exchange_weak(
            cur,
            next,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break,
            Err(actual) => cur = actual,
        }
    }
}

unsafe impl GlobalAlloc for TrackingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout);
        record_dealloc(layout.size());
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc_zeroed(layout);
        if !ptr.is_null() {
            record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new_ptr = System.realloc(ptr, layout, new_size);
        if !new_ptr.is_null() {
            let old_size = layout.size();
            if new_size >= old_size {
                record_alloc(new_size - old_size);
            } else {
                record_dealloc(old_size - new_size);
            }
        }
        new_ptr
    }
}

/// Current live heap bytes tracked by `TrackingAllocator` (0 if not installed).
pub fn global_allocated_bytes() -> usize {
    GLOBAL_ALLOCATED_BYTES.load(Ordering::Relaxed)
}

/// Peak live heap bytes observed by `TrackingAllocator`.
pub fn global_peak_allocated_bytes() -> usize {
    GLOBAL_PEAK_ALLOCATED_BYTES.load(Ordering::Relaxed)
}

/// Resets peak counter to the current live allocation value.
pub fn reset_global_peak_allocated_bytes() {
    let cur = GLOBAL_ALLOCATED_BYTES.load(Ordering::Relaxed);
    GLOBAL_PEAK_ALLOCATED_BYTES.store(cur, Ordering::Relaxed);
}

/// Returns `true` if `TrackingAllocator` has been invoked as `#[global_allocator]`.
pub fn global_allocator_active() -> bool {
    GLOBAL_ALLOC_ACTIVE.load(Ordering::Relaxed)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MemoryPoolKind {
    WriteBuffer = 0,
    MetaAndIndex = 1,
    QueryExecution = 2,
    Compaction = 3,
}

impl fmt::Display for MemoryPoolKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WriteBuffer => write!(f, "WriteBufferPool"),
            Self::MetaAndIndex => write!(f, "MetaAndIndexCache"),
            Self::QueryExecution => write!(f, "QueryExecutionPool"),
            Self::Compaction => write!(f, "CompactionPool"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum WatermarkLevel {
    /// Below 75% of max memory.
    Normal,
    /// 75%..90%: trigger aggressive flush and cache eviction.
    Warning75,
    /// 90%..95%: write backpressure and force query spill-to-disk.
    Throttle90,
    /// >= 95%: circuit breaker, cancel heaviest read queries to protect writes.
    CircuitBreak95,
}

#[derive(Debug, Clone, Copy)]
pub struct MemoryPoolConfig {
    pub max_memory_bytes: usize,
    pub write_buffer_ratio: f64,
    pub meta_index_ratio: f64,
    pub query_exec_ratio: f64,
    pub compaction_ratio: f64,
}

impl MemoryPoolConfig {
    /// Default balanced budget (40% Write, 20% Meta/Index, 30% Query, 10% Compaction).
    pub fn with_max_bytes(max_memory_bytes: usize) -> Self {
        Self {
            max_memory_bytes,
            write_buffer_ratio: 0.40,
            meta_index_ratio: 0.20,
            query_exec_ratio: 0.30,
            compaction_ratio: 0.10,
        }
    }

    pub fn limit_for(&self, kind: MemoryPoolKind) -> usize {
        let ratio = match kind {
            MemoryPoolKind::WriteBuffer => self.write_buffer_ratio,
            MemoryPoolKind::MetaAndIndex => self.meta_index_ratio,
            MemoryPoolKind::QueryExecution => self.query_exec_ratio,
            MemoryPoolKind::Compaction => self.compaction_ratio,
        };
        ((self.max_memory_bytes as f64) * ratio) as usize
    }
}

/// Global byte-level memory budget tracker with hard limits and 3-tier watermarks.
#[derive(Debug)]
pub struct GlobalMemoryPool {
    config: MemoryPoolConfig,
    pool_limits: [usize; 4],
    pool_used: [AtomicUsize; 4],
    total_used: AtomicUsize,
}

impl GlobalMemoryPool {
    pub fn new(config: MemoryPoolConfig) -> Arc<Self> {
        let pool_limits = [
            config.limit_for(MemoryPoolKind::WriteBuffer),
            config.limit_for(MemoryPoolKind::MetaAndIndex),
            config.limit_for(MemoryPoolKind::QueryExecution),
            config.limit_for(MemoryPoolKind::Compaction),
        ];
        Arc::new(Self {
            config,
            pool_limits,
            pool_used: [
                AtomicUsize::new(0),
                AtomicUsize::new(0),
                AtomicUsize::new(0),
                AtomicUsize::new(0),
            ],
            total_used: AtomicUsize::new(0),
        })
    }

    pub fn max_memory_bytes(&self) -> usize {
        self.config.max_memory_bytes
    }

    pub fn total_used_bytes(&self) -> usize {
        self.total_used.load(Ordering::Relaxed)
    }

    pub fn pool_used_bytes(&self, kind: MemoryPoolKind) -> usize {
        self.pool_used[kind as usize].load(Ordering::Relaxed)
    }

    pub fn pool_limit_bytes(&self, kind: MemoryPoolKind) -> usize {
        self.pool_limits[kind as usize]
    }

    /// Effective memory usage: takes `max(tracked_pool_bytes, global_allocated_bytes)`
    /// when `TrackingAllocator` is installed as `#[global_allocator]`, providing a true
    /// process-wide heap backstop for watermark decisions.
    pub fn effective_used_bytes(&self) -> usize {
        let tracked = self.total_used_bytes();
        if global_allocator_active() {
            tracked.max(global_allocated_bytes())
        } else {
            tracked
        }
    }

    pub fn watermark_level(&self) -> WatermarkLevel {
        let used = self.effective_used_bytes();
        let max = self.config.max_memory_bytes.max(1);
        let pct = (used as f64) / (max as f64);
        if pct >= 0.95 {
            WatermarkLevel::CircuitBreak95
        } else if pct >= 0.90 {
            WatermarkLevel::Throttle90
        } else if pct >= 0.75 {
            WatermarkLevel::Warning75
        } else {
            WatermarkLevel::Normal
        }
    }

    /// Atomically reserve `bytes` from the specified pool. Fails immediately if pool or global cap is exceeded.
    pub fn try_reserve(
        self: &Arc<Self>,
        kind: MemoryPoolKind,
        bytes: usize,
    ) -> Result<MemoryReservation> {
        if bytes == 0 {
            return Ok(MemoryReservation {
                pool: Arc::clone(self),
                kind,
                bytes: 0,
            });
        }

        let idx = kind as usize;
        let pool_limit = self.pool_limits[idx];

        // CAS loop on sub-pool
        loop {
            let cur = self.pool_used[idx].load(Ordering::Acquire);
            if cur.saturating_add(bytes) > pool_limit {
                return Err(RexError::MemoryLimitExceeded {
                    pool: kind.to_string(),
                    requested: bytes,
                    available: pool_limit.saturating_sub(cur),
                });
            }
            if self.pool_used[idx]
                .compare_exchange_weak(cur, cur + bytes, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break;
            }
        }

        // CAS loop on global total
        loop {
            let cur = self.total_used.load(Ordering::Acquire);
            if cur.saturating_add(bytes) > self.config.max_memory_bytes {
                // Roll back sub-pool reservation
                self.pool_used[idx].fetch_sub(bytes, Ordering::AcqRel);
                return Err(RexError::MemoryLimitExceeded {
                    pool: "GlobalMemoryPool".to_string(),
                    requested: bytes,
                    available: self.config.max_memory_bytes.saturating_sub(cur),
                });
            }
            if self
                .total_used
                .compare_exchange_weak(cur, cur + bytes, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break;
            }
        }

        Ok(MemoryReservation {
            pool: Arc::clone(self),
            kind,
            bytes,
        })
    }

    fn release(&self, kind: MemoryPoolKind, bytes: usize) {
        if bytes > 0 {
            self.pool_used[kind as usize].fetch_sub(bytes, Ordering::AcqRel);
            self.total_used.fetch_sub(bytes, Ordering::AcqRel);
        }
    }
}

/// RAII memory reservation guard; releases accounted bytes automatically on Drop.
#[derive(Debug)]
pub struct MemoryReservation {
    pool: Arc<GlobalMemoryPool>,
    kind: MemoryPoolKind,
    bytes: usize,
}

impl MemoryReservation {
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn shrink(&mut self, release_bytes: usize) {
        let to_release = release_bytes.min(self.bytes);
        if to_release > 0 {
            self.pool.release(self.kind, to_release);
            self.bytes -= to_release;
        }
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.pool.release(self.kind, self.bytes);
            self.bytes = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hard_memory_budget_and_raii() {
        let pool = GlobalMemoryPool::new(MemoryPoolConfig::with_max_bytes(1000));
        assert_eq!(pool.pool_limit_bytes(MemoryPoolKind::WriteBuffer), 400);
        assert_eq!(pool.watermark_level(), WatermarkLevel::Normal);

        let r1 = pool.try_reserve(MemoryPoolKind::WriteBuffer, 350).unwrap();
        assert_eq!(pool.pool_used_bytes(MemoryPoolKind::WriteBuffer), 350);

        // Exceeds WriteBuffer limit (400)
        assert!(pool.try_reserve(MemoryPoolKind::WriteBuffer, 100).is_err());

        // Reserve in other pools to cross 75% watermark (350 + 200 + 250 = 800 = 80%)
        let r2 = pool.try_reserve(MemoryPoolKind::MetaAndIndex, 200).unwrap();
        let r3 = pool.try_reserve(MemoryPoolKind::QueryExecution, 250).unwrap();
        assert_eq!(pool.watermark_level(), WatermarkLevel::Warning75);

        drop(r1);
        drop(r2);
        drop(r3);
        assert_eq!(pool.total_used_bytes(), 0);
        assert_eq!(pool.watermark_level(), WatermarkLevel::Normal);
    }

    #[test]
    fn test_tracking_allocator_live_and_peak_counters() {
        let alloc = TrackingAllocator;
        let layout = Layout::from_size_align(128, 8).unwrap();
        let before = global_allocated_bytes();
        unsafe {
            let ptr = alloc.alloc(layout);
            assert!(!ptr.is_null());
            assert!(global_allocator_active());
            assert!(global_allocated_bytes() >= before + 128);
            assert!(global_peak_allocated_bytes() >= before + 128);
            alloc.dealloc(ptr, layout);
        }
        assert_eq!(global_allocated_bytes(), before);
    }
}
