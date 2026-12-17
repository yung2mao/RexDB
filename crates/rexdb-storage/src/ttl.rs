use std::collections::HashMap;

use rexdb_common::{DeviceId, TableId, Timestamp};

/// 3-level hierarchical TTL policy with precedence: `Device/Path > Table > Global`.
#[derive(Debug, Clone, Default)]
pub struct TtlPolicy {
    pub global_ttl_ms: Option<i64>,
    pub table_ttls: HashMap<TableId, i64>,
    pub device_ttls: HashMap<DeviceId, i64>,
}

impl TtlPolicy {
    pub fn set_global_ttl(&mut self, ttl_ms: Option<i64>) {
        self.global_ttl_ms = ttl_ms;
    }

    pub fn set_table_ttl(&mut self, table_id: TableId, ttl_ms: i64) {
        self.table_ttls.insert(table_id, ttl_ms);
    }

    pub fn set_device_ttl(&mut self, device_id: DeviceId, ttl_ms: i64) {
        self.device_ttls.insert(device_id, ttl_ms);
    }

    /// Resolves effective TTL in milliseconds (`Device > Table > Global`).
    pub fn effective_ttl_ms(&self, table_id: TableId, device_id: DeviceId) -> Option<i64> {
        if let Some(&ttl) = self.device_ttls.get(&device_id) {
            return Some(ttl);
        }
        if let Some(&ttl) = self.table_ttls.get(&table_id) {
            return Some(ttl);
        }
        self.global_ttl_ms
    }

    /// Computes expiration cutoff timestamp (`now_ms - effective_ttl_ms`).
    /// Any point with `ts <= cutoff` is considered expired.
    pub fn expired_cutoff(
        &self,
        table_id: TableId,
        device_id: DeviceId,
        now_ms: Timestamp,
    ) -> Option<Timestamp> {
        self.effective_ttl_ms(table_id, device_id)
            .map(|ttl| now_ms.saturating_sub(ttl))
    }

    /// Returns the most conservative (minimum) cutoff across all configured TTLs for whole-file Tier-1 drop.
    /// A file with `max_time <= conservative_cutoff` is guaranteed expired for every device/table.
    pub fn conservative_whole_file_cutoff(&self, now_ms: Timestamp) -> Option<Timestamp> {
        let mut max_ttl = self.global_ttl_ms?;
        for &ttl in self.table_ttls.values() {
            max_ttl = max_ttl.max(ttl);
        }
        for &ttl in self.device_ttls.values() {
            max_ttl = max_ttl.max(ttl);
        }
        Some(now_ms.saturating_sub(max_ttl))
    }
}

/// Summary returned by a TTL reclamation cycle.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TtlReclaimStats {
    /// Tier 1: whole `.rxf` files dropped with zero data-page IO.
    pub files_dropped: usize,
    /// Tier 2: partial `.rxf` files rewritten via compaction to physically strip expired rows.
    pub files_compacted: usize,
    /// Number of monotonic `expired_watermark` updates persisted to `MANIFEST`.
    pub watermarks_updated: usize,
    /// Rows physically stripped during Tier 2 compaction.
    pub rows_purged: usize,
}
