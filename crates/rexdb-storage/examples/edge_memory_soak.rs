use std::fs;
use std::time::Instant;

use rexdb_common::{
    global_allocated_bytes, global_peak_allocated_bytes, ColumnSchema, DataType, TrackingAllocator,
};
use rexdb_file::{ColumnData, RollupGranularity};
use rexdb_storage::{EngineConfig, RexEngine, WalSyncMode};

#[global_allocator]
static ALLOC: TrackingAllocator = TrackingAllocator;

/// Edge low-memory soak benchmark:
/// Simulates 100 PV inverters × 6 metrics × 3,600 samples/device = 2,160,000 points per round
/// ingested under a strict `max_memory_bytes` budget (default 16 MB), triggering multiple
/// automatic flushes, streaming per-device compaction, optional TTL reclamation across rounds,
/// and 15m rollup queries.
///
/// Configuration (CLI positional args override env vars):
///   - Budget (MB) : `args[1]` or `REXDB_MAX_MEM_MB` (default: 16)
///   - Rounds      : `args[2]` or `REXDB_SOAK_ROUNDS` (default: 1; e.g. 5 = 10.8M pts)
///   - TTL keep    : `REXDB_SOAK_TTL_KEEP_ROUNDS` (optional, e.g. 2 keeps latest 2 rounds)
fn main() {
    let args: Vec<String> = std::env::args().collect();

    let max_mem_mb: usize = args
        .get(1)
        .and_then(|s| s.parse().ok())
        .or_else(|| {
            std::env::var("REXDB_MAX_MEM_MB")
                .ok()
                .and_then(|s| s.parse().ok())
        })
        .unwrap_or(16);

    let rounds: usize = args
        .get(2)
        .and_then(|s| s.parse().ok())
        .or_else(|| {
            std::env::var("REXDB_SOAK_ROUNDS")
                .ok()
                .and_then(|s| s.parse().ok())
        })
        .unwrap_or(1)
        .max(1);

    let ttl_keep_rounds: Option<usize> = std::env::var("REXDB_SOAK_TTL_KEEP_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&k| k > 0);

    let dir = std::env::temp_dir().join(format!("rexdb_m4_edge_soak_{max_mem_mb}mb"));
    let _ = fs::remove_dir_all(&dir);

    let cfg = EngineConfig {
        max_memory_bytes: max_mem_mb * 1024 * 1024,
        wal_sync_mode: WalSyncMode::Async,
        ..Default::default()
    };

    let engine = RexEngine::open(&dir, cfg).expect("open RexEngine");
    let cols = vec![
        ColumnSchema::new(0, "power_kw", DataType::Float64),
        ColumnSchema::new(1, "total_kwh", DataType::Float64),
        ColumnSchema::new(2, "voltage_v", DataType::Float64),
        ColumnSchema::new(3, "current_a", DataType::Float64),
        ColumnSchema::new(4, "temp_c", DataType::Float64),
        ColumnSchema::new(5, "status", DataType::Int32),
    ];
    let tpl = engine.register_template("pv_inverter", cols).unwrap();

    let num_devices = 100usize;
    let total_rows_per_dev = 3_600usize; // 5 hours @ 5s interval per round
    let round_span_ms: i64 = (total_rows_per_dev as i64) * 5_000;
    let chunk_rows = 360usize;
    let chunks = total_rows_per_dev / chunk_rows;
    let base_ts: i64 = 1_765_814_400_000;

    for d in 0..num_devices {
        engine
            .register_device(1, tpl, format!("root.edge01.inv{d:03}"))
            .unwrap();
    }

    if let Some(keep) = ttl_keep_rounds {
        engine.set_global_ttl(Some(round_span_ms * (keep as i64)));
    }

    let mut total_write_secs = 0.0f64;
    let mut peak_tracked_bytes = 0usize;
    let mut total_comp_ms = 0.0f64;
    let mut total_ttl_ms = 0.0f64;
    let mut last_cstats = rexdb_storage::CompactionStats::default();
    let mut total_ttl_files_dropped = 0usize;
    let mut total_ttl_files_compacted = 0usize;
    let mut total_ttl_rows_purged = 0usize;

    for round in 0..rounds {
        let round_base_ts = base_ts + (round as i64) * round_span_ms;
        let t_w = Instant::now();
        for c in 0..chunks {
            let row_start = c * chunk_rows;
            for d in 0..num_devices {
                let dev_path = format!("root.edge01.inv{d:03}");
                let ts: Vec<i64> = (row_start..row_start + chunk_rows)
                    .map(|r| round_base_ts + (r as i64) * 5_000)
                    .collect();
                let pw: Vec<f64> = (0..chunk_rows)
                    .map(|i| 40.0 + ((d + i) % 20) as f64 * 0.5)
                    .collect();
                let en: Vec<f64> = (row_start..row_start + chunk_rows)
                    .map(|r| 1000.0 + (round * total_rows_per_dev + r) as f64 * 0.05)
                    .collect();
                let v: Vec<f64> = vec![380.2; chunk_rows];
                let a: Vec<f64> = vec![105.4; chunk_rows];
                let tmp: Vec<f64> = vec![46.5; chunk_rows];
                let st: Vec<i32> = vec![1; chunk_rows];

                engine
                    .write_batch(
                        &dev_path,
                        ts,
                        vec![
                            (0, ColumnData::Float64(pw)),
                            (1, ColumnData::Float64(en)),
                            (2, ColumnData::Float64(v)),
                            (3, ColumnData::Float64(a)),
                            (4, ColumnData::Float64(tmp)),
                            (5, ColumnData::Int32(st)),
                        ],
                    )
                    .unwrap();

                let used = engine.memory_pool().total_used_bytes();
                if used > peak_tracked_bytes {
                    peak_tracked_bytes = used;
                }
            }
        }

        engine.flush().unwrap();
        total_write_secs += t_w.elapsed().as_secs_f64();

        let t_comp = Instant::now();
        last_cstats = engine.compact().unwrap();
        total_comp_ms += t_comp.elapsed().as_secs_f64() * 1000.0;

        let mut ttl_stats = rexdb_storage::TtlReclaimStats::default();
        if ttl_keep_rounds.is_some() {
            let t_ttl = Instant::now();
            let sim_now = round_base_ts + round_span_ms;
            ttl_stats = engine.reclaim_expired(sim_now).unwrap();
            total_ttl_ms += t_ttl.elapsed().as_secs_f64() * 1000.0;
            total_ttl_files_dropped += ttl_stats.files_dropped;
            total_ttl_files_compacted += ttl_stats.files_compacted;
            total_ttl_rows_purged += ttl_stats.rows_purged;
        }

        if rounds > 1 {
            println!(
                "  [Round {}/{}] heap_live={:.2} MB | heap_peak={:.2} MB | pool={:.2} MB | active_files={} | ttl_t1_drop={} | ttl_t2_compact={} | ttl_rows_purged={}",
                round + 1,
                rounds,
                global_allocated_bytes() as f64 / (1024.0 * 1024.0),
                global_peak_allocated_bytes() as f64 / (1024.0 * 1024.0),
                engine.memory_pool().total_used_bytes() as f64 / (1024.0 * 1024.0),
                engine.active_file_count(),
                ttl_stats.files_dropped,
                ttl_stats.files_compacted,
                ttl_stats.rows_purged
            );
        }
    }

    let last_round_start = base_ts + ((rounds - 1) as i64) * round_span_ms;
    let t_q = Instant::now();
    let mut total_buckets = 0usize;
    for d in 0..num_devices {
        let dev_path = format!("root.edge01.inv{d:03}");
        let buckets = engine
            .query_rollup(
                &dev_path,
                0,
                RollupGranularity::FifteenMin,
                last_round_start,
                last_round_start + round_span_ms,
            )
            .unwrap();
        total_buckets += buckets.len();
    }
    let query_elapsed = t_q.elapsed();

    let total_points = num_devices * total_rows_per_dev * 6 * rounds;
    println!("=== RexDB M4 Edge Low-Memory Soak ===");
    println!(
        "Configured Budget    : {} MB (rounds={}, ttl_keep_rounds={:?})",
        max_mem_mb, rounds, ttl_keep_rounds
    );
    println!(
        "Ingested Points      : {} ({:.2} M pts/sec pure write+flush in {:.2}s)",
        total_points,
        (total_points as f64 / 1_000_000.0) / total_write_secs.max(1e-6),
        total_write_secs
    );
    println!(
        "Peak Pool Tracked    : {:.2} MB (current after flush: {:.2} MB)",
        peak_tracked_bytes as f64 / (1024.0 * 1024.0),
        engine.memory_pool().total_used_bytes() as f64 / (1024.0 * 1024.0)
    );
    println!(
        "Global Allocator Heap: peak {:.2} MB (live now: {:.2} MB)",
        global_peak_allocated_bytes() as f64 / (1024.0 * 1024.0),
        global_allocated_bytes() as f64 / (1024.0 * 1024.0)
    );
    println!(
        "Compaction           : last={:?}, total_time={:.2}ms (active files: {})",
        last_cstats,
        total_comp_ms,
        engine.active_file_count()
    );
    println!(
        "TTL Reclamation      : t1_dropped={}, t2_compacted={}, rows_purged={}, total_time={:.2}ms",
        total_ttl_files_dropped, total_ttl_files_compacted, total_ttl_rows_purged, total_ttl_ms
    );
    println!(
        "100-Device 15m Query : {} buckets in {:.2}ms",
        total_buckets,
        query_elapsed.as_secs_f64() * 1000.0
    );

    let _ = fs::remove_dir_all(&dir);
}
