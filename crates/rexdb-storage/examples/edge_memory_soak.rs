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
/// Simulates 100 PV inverters × 6 metrics × 3,600 samples/device = 2,160,000 points
/// ingested under a strict 16 MB default `max_memory_bytes` budget (well below 256 MB edge ceiling),
/// triggering multiple automatic flushes, streaming per-device compaction, and 15m rollup queries.
fn main() {
    let dir = std::env::temp_dir().join("rexdb_m4_edge_soak");
    let _ = fs::remove_dir_all(&dir);

    let max_mem_mb: usize = std::env::var("REXDB_MAX_MEM_MB")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(16);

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
    let total_rows_per_dev = 3_600usize; // 5 hours @ 5s interval
    let chunk_rows = 360usize;
    let chunks = total_rows_per_dev / chunk_rows;
    let base_ts: i64 = 1_765_814_400_000;

    for d in 0..num_devices {
        engine
            .register_device(1, tpl, format!("root.edge01.inv{d:03}"))
            .unwrap();
    }

    let t0 = Instant::now();
    let mut peak_tracked_bytes = 0usize;

    for c in 0..chunks {
        let row_start = c * chunk_rows;
        for d in 0..num_devices {
            let dev_path = format!("root.edge01.inv{d:03}");
            let ts: Vec<i64> = (row_start..row_start + chunk_rows)
                .map(|r| base_ts + (r as i64) * 5_000)
                .collect();
            let pw: Vec<f64> = (0..chunk_rows)
                .map(|i| 40.0 + ((d + i) % 20) as f64 * 0.5)
                .collect();
            let en: Vec<f64> = (row_start..row_start + chunk_rows)
                .map(|r| 1000.0 + r as f64 * 0.05)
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
    let write_elapsed = t0.elapsed();

    let t_comp = Instant::now();
    let cstats = engine.compact().unwrap();
    let comp_elapsed = t_comp.elapsed();

    let t_q = Instant::now();
    let mut total_buckets = 0usize;
    for d in 0..num_devices {
        let dev_path = format!("root.edge01.inv{d:03}");
        let buckets = engine
            .query_rollup(
                &dev_path,
                0,
                RollupGranularity::FifteenMin,
                base_ts,
                base_ts + (total_rows_per_dev as i64) * 5_000,
            )
            .unwrap();
        total_buckets += buckets.len();
    }
    let query_elapsed = t_q.elapsed();

    let total_points = num_devices * total_rows_per_dev * 6;
    println!("=== RexDB M4 Edge Low-Memory Soak ===");
    println!("Configured Budget    : {} MB", max_mem_mb);
    println!(
        "Ingested Points      : {} ({:.2} M pts/sec in {:.2}s)",
        total_points,
        (total_points as f64 / 1_000_000.0) / write_elapsed.as_secs_f64(),
        write_elapsed.as_secs_f64()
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
        "Compaction           : {:?} in {:.2}ms (active files: {})",
        cstats,
        comp_elapsed.as_secs_f64() * 1000.0,
        engine.active_file_count()
    );
    println!(
        "100-Device 15m Query : {} buckets in {:.2}ms",
        total_buckets,
        query_elapsed.as_secs_f64() * 1000.0
    );

    let _ = fs::remove_dir_all(&dir);
}
