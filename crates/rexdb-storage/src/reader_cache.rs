use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::io::ErrorKind;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use rexdb_common::{GlobalMemoryPool, MemoryPoolKind, MemoryReservation, Result};
use rexdb_file::RxfReader;

use crate::manifest::FileMeta;

/// Best-effort retry queue for retired `.rxf` paths whose unlink transiently failed
/// (e.g., Windows sharing violation from external processes).
#[derive(Default)]
pub struct PendingUnlinks {
    paths: Mutex<Vec<PathBuf>>,
}

impl PendingUnlinks {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn push(&self, path: PathBuf) {
        let mut guard = self.paths.lock().unwrap();
        if !guard.contains(&path) {
            guard.push(path);
        }
    }

    /// Retries unlinking any previously deferred retired `.rxf` files. Fast no-op when empty.
    pub fn retry_all(&self) {
        let pending = {
            let mut guard = self.paths.lock().unwrap();
            if guard.is_empty() {
                return;
            }
            std::mem::take(&mut *guard)
        };

        let mut still_pending = Vec::new();
        for p in pending {
            if let Err(e) = fs::remove_file(&p) {
                if e.kind() != ErrorKind::NotFound {
                    still_pending.push(p);
                }
            }
        }

        if !still_pending.is_empty() {
            let mut guard = self.paths.lock().unwrap();
            for p in still_pending {
                if !guard.contains(&p) {
                    guard.push(p);
                }
            }
        }
    }
}

impl Drop for PendingUnlinks {
    fn drop(&mut self) {
        self.retry_all();
    }
}

/// Per-file lifetime guard shared across all live `Version` snapshots, `ReaderCache` entries,
/// and active `PinnedReader` handles referencing a `.rxf` file.
///
/// A retired file is physically unlinked only when the **last** `Arc<FileGuard>` drops across
/// all concurrent versions and readers, preventing ENOENT across multi-version chains on Linux
/// and file-sharing unlink failures on Windows.
pub struct FileGuard {
    pub meta: FileMeta,
    full_path: PathBuf,
    retired: AtomicBool,
    pending_unlinks: Arc<PendingUnlinks>,
}

impl FileGuard {
    pub fn new(
        meta: FileMeta,
        full_path: PathBuf,
        pending_unlinks: Arc<PendingUnlinks>,
    ) -> Arc<Self> {
        Arc::new(Self {
            meta,
            full_path,
            retired: AtomicBool::new(false),
            pending_unlinks,
        })
    }

    pub fn file_id(&self) -> u64 {
        self.meta.file_id
    }

    pub fn full_path(&self) -> &Path {
        &self.full_path
    }

    pub fn mark_retired(&self) {
        self.retired.store(true, Ordering::Release);
    }

    pub fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }
}

impl Drop for FileGuard {
    fn drop(&mut self) {
        if self.retired.load(Ordering::Acquire) {
            if let Err(e) = fs::remove_file(&self.full_path) {
                if e.kind() != ErrorKind::NotFound {
                    self.pending_unlinks.push(self.full_path.clone());
                }
            }
        }
    }
}

/// Borrow-safe handle to an open `RxfReader` pinned to its `FileGuard`.
///
/// Field drop order is load-bearing: `reader` drops BEFORE `_guard`, guaranteeing the OS
/// file handle is closed before `FileGuard::drop` can call `fs::remove_file`.
pub struct PinnedReader {
    reader: Arc<RxfReader>,
    _guard: Arc<FileGuard>,
}

impl Deref for PinnedReader {
    type Target = RxfReader;

    fn deref(&self) -> &Self::Target {
        &self.reader
    }
}

struct CachedReader {
    reader: Arc<RxfReader>,
    _guard: Arc<FileGuard>,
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

    /// Returns a cached `PinnedReader` or opens the `.rxf` file on demand, accounting its
    /// index RAM in `MetaAndIndexCache` and evicting LRU entries when over capacity or memory budget.
    ///
    /// Retired `FileGuard`s are never inserted into the cache so invalidated handles cannot be
    /// resurrected after compaction retires them.
    pub fn get_or_open(&self, file_guard: &Arc<FileGuard>) -> Result<PinnedReader> {
        let file_id = file_guard.file_id();
        {
            let mut guard = self.inner.lock().unwrap();
            if let Some(entry) = guard.entries.get(&file_id) {
                let reader = Arc::clone(&entry.reader);
                touch_lru(&mut guard.lru, file_id);
                return Ok(PinnedReader {
                    reader,
                    _guard: Arc::clone(file_guard),
                });
            }
        }

        // Open outside the cache lock so concurrent threads do not block on disk I/O.
        // Safe against concurrent compaction unlink because `file_guard` pins the file on disk.
        let reader = Arc::new(RxfReader::open(file_guard.full_path())?);
        let idx_bytes = reader.index_memory_bytes();

        let mut evicted: Vec<CachedReader> = Vec::new();
        let pinned = {
            let mut guard = self.inner.lock().unwrap();
            if file_guard.is_retired() {
                PinnedReader {
                    reader,
                    _guard: Arc::clone(file_guard),
                }
            } else if let Some(existing) = guard.entries.get(&file_id) {
                let r = Arc::clone(&existing.reader);
                touch_lru(&mut guard.lru, file_id);
                PinnedReader {
                    reader: r,
                    _guard: Arc::clone(file_guard),
                }
            } else {
                // Reserve memory in MetaAndIndex; evict LRU entries if pool is tight
                let mut reservation = self
                    .memory_pool
                    .try_reserve(MemoryPoolKind::MetaAndIndex, idx_bytes)
                    .ok();
                while reservation.is_none() && !guard.lru.is_empty() {
                    if let Some(mut old) = evict_oldest(&mut guard) {
                        // Release pool bytes immediately while deferring handle close/unlink until after unlock.
                        old._reservation.take();
                        evicted.push(old);
                    }
                    reservation = self
                        .memory_pool
                        .try_reserve(MemoryPoolKind::MetaAndIndex, idx_bytes)
                        .ok();
                }

                // Only cache if we could account for it (or pool allows); otherwise return uncached handle
                if reservation.is_some() {
                    while guard.entries.len() >= guard.max_entries {
                        if let Some(mut old) = evict_oldest(&mut guard) {
                            old._reservation.take();
                            evicted.push(old);
                        }
                    }
                    guard.entries.insert(
                        file_id,
                        CachedReader {
                            reader: Arc::clone(&reader),
                            _guard: Arc::clone(file_guard),
                            _reservation: reservation,
                        },
                    );
                    guard.lru.push_back(file_id);
                }

                PinnedReader {
                    reader,
                    _guard: Arc::clone(file_guard),
                }
            }
        };
        drop(evicted);

        Ok(pinned)
    }

    /// Evicts a retired file handle immediately (required before unlinking on Windows),
    /// dropping the handle outside the cache lock.
    pub fn invalidate(&self, file_id: u64) {
        let removed = {
            let mut guard = self.inner.lock().unwrap();
            let entry = guard.entries.remove(&file_id);
            if entry.is_some() {
                if let Some(pos) = guard.lru.iter().position(|&id| id == file_id) {
                    guard.lru.remove(pos);
                }
            }
            entry
        };
        drop(removed);
    }

    /// Clears all cached readers (used under L1/L2 memory pressure), dropping outside the lock.
    pub fn clear(&self) {
        let evicted = {
            let mut guard = self.inner.lock().unwrap();
            guard.lru.clear();
            std::mem::take(&mut guard.entries)
        };
        drop(evicted);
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

fn evict_oldest(guard: &mut ReaderCacheInner) -> Option<CachedReader> {
    guard
        .lru
        .pop_front()
        .and_then(|oldest_id| guard.entries.remove(&oldest_id))
}

/// Immutable snapshot of active `.rxf` files pinned by concurrent readers.
/// Each file entry is an `Arc<FileGuard>` shared across versions; retired files are physically
/// unlinked only when the last `Arc<FileGuard>` reference drops across all live versions and readers.
pub struct Version {
    pub files: BTreeMap<u64, Arc<FileGuard>>,
}

impl Version {
    pub fn new(files: BTreeMap<u64, Arc<FileGuard>>) -> Arc<Self> {
        Arc::new(Self { files })
    }

    pub fn from_manifest_files(
        files: &BTreeMap<u64, FileMeta>,
        rxf_root: &Path,
        pending_unlinks: &Arc<PendingUnlinks>,
    ) -> Arc<Self> {
        let map = files
            .iter()
            .map(|(&fid, meta)| {
                let full_path = rxf_root.join(&meta.rel_path);
                (
                    fid,
                    FileGuard::new(meta.clone(), full_path, Arc::clone(pending_unlinks)),
                )
            })
            .collect();
        Self::new(map)
    }
}
