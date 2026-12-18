use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rexdb_common::{GlobalMemoryPool, MemoryPoolKind, MemoryReservation, Result};
use rexdb_file::RxfReader;

use crate::manifest::FileMeta;

struct CachedReader {
    reader: Arc<RxfReader>,
    _reservation: Option<MemoryReservation>,
}

struct ReaderCacheInner {
    max_entries: usize,
    entries: HashMap<u64, CachedReader>,
    lru: VecDeque<u64>,
}

/// Bounded LRU cache of `Arc<RxfReader>` handles + parsed `IndexRegion`s,
/// accounted against `MemoryPoolKind::MetaAndIndex`.
pub struct ReaderCache {
    inner: Mutex<ReaderCacheInner>,
    memory_pool: Arc<GlobalMemoryPool>,
}

impl ReaderCache {
    pub fn new(max_entries: usize, memory_pool: Arc<GlobalMemoryPool>) -> Self {
        Self {
            inner: Mutex::new(ReaderCacheInner {
                max_entries: max_entries.max(8),
                entries: HashMap::new(),
                lru: VecDeque::new(),
            }),
            memory_pool,
        }
    }

    /// Returns a cached `Arc<RxfReader>` or opens it on demand, accounting its index RAM
    /// in `MetaAndIndexCache` and evicting LRU entries when over capacity or memory budget.
    pub fn get_or_open(&self, file_id: u64, full_path: &Path) -> Result<Arc<RxfReader>> {
        {
            let mut guard = self.inner.lock().unwrap();
            if let Some(entry) = guard.entries.get(&file_id) {
                let reader = Arc::clone(&entry.reader);
                touch_lru(&mut guard.lru, file_id);
                return Ok(reader);
            }
        }

        // Open outside the cache lock so concurrent threads do not block on disk I/O
        let reader = Arc::new(RxfReader::open(full_path)?);
        let idx_bytes = reader.index_memory_bytes();

        let mut guard = self.inner.lock().unwrap();
        if let Some(existing) = guard.entries.get(&file_id) {
            let r = Arc::clone(&existing.reader);
            touch_lru(&mut guard.lru, file_id);
            return Ok(r);
        }

        // Reserve memory in MetaAndIndex; evict LRU entries if pool is tight
        let mut reservation = self
            .memory_pool
            .try_reserve(MemoryPoolKind::MetaAndIndex, idx_bytes)
            .ok();
        while reservation.is_none() && !guard.lru.is_empty() {
            evict_oldest(&mut guard);
            reservation = self
                .memory_pool
                .try_reserve(MemoryPoolKind::MetaAndIndex, idx_bytes)
                .ok();
        }

        // Only cache if we could account for it (or pool allows); otherwise return uncached handle
        if reservation.is_some() {
            while guard.entries.len() >= guard.max_entries {
                evict_oldest(&mut guard);
            }
            guard.entries.insert(
                file_id,
                CachedReader {
                    reader: Arc::clone(&reader),
                    _reservation: reservation,
                },
            );
            guard.lru.push_back(file_id);
        }

        Ok(reader)
    }

    /// Evicts a retired file handle immediately (required before unlinking on Windows).
    pub fn invalidate(&self, file_id: u64) {
        let mut guard = self.inner.lock().unwrap();
        if guard.entries.remove(&file_id).is_some() {
            if let Some(pos) = guard.lru.iter().position(|&id| id == file_id) {
                guard.lru.remove(pos);
            }
        }
    }

    /// Clears all cached readers (used under L1/L2 memory pressure).
    pub fn clear(&self) {
        let mut guard = self.inner.lock().unwrap();
        guard.entries.clear();
        guard.lru.clear();
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn touch_lru(lru: &mut VecDeque<u64>, file_id: u64) {
    if let Some(pos) = lru.iter().position(|&id| id == file_id) {
        lru.remove(pos);
    }
    lru.push_back(file_id);
}

fn evict_oldest(guard: &mut ReaderCacheInner) {
    if let Some(oldest_id) = guard.lru.pop_front() {
        guard.entries.remove(&oldest_id);
    }
}

/// Immutable snapshot of active `.rxf` files pinned by concurrent readers.
/// Retired files attached to this `Version` are physically unlinked only when the
/// last `Arc<Version>` reference drops, preventing `ENOENT` on Linux and sharing violations on Windows.
pub struct Version {
    pub files: BTreeMap<u64, FileMeta>,
    retired_paths: Mutex<Vec<PathBuf>>,
}

impl Version {
    pub fn new(files: BTreeMap<u64, FileMeta>) -> Arc<Self> {
        Arc::new(Self {
            files,
            retired_paths: Mutex::new(Vec::new()),
        })
    }

    /// Schedules obsolete `.rxf` paths to be unlinked as soon as this `Version` is no longer referenced.
    pub fn retire_files(&self, paths: Vec<PathBuf>) {
        if paths.is_empty() {
            return;
        }
        self.retired_paths.lock().unwrap().extend(paths);
    }
}

impl Drop for Version {
    fn drop(&mut self) {
        if let Ok(paths) = self.retired_paths.get_mut() {
            for p in paths.drain(..) {
                let _ = fs::remove_file(p);
            }
        }
    }
}
