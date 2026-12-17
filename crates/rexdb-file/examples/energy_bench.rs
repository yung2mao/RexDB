use std::time::Instant;

use rexdb_file::{
    ColumnData, DeviceBatch, RollupGranularity, RxfReader, RxfWriteOptions, RxfWriter,
};

fn main() {
    // Realistic energy plant simulation:
    // 50 PV inverters x 24 hours x 5-second sampling = 864,000 rows x 6 columns = 5,184,000 data points
    let num_devices = 50usize;
    let rows_per_day = 17_280usize; // 24 * 3600 / 5
    let base_ts: i64 = 1_765_814_400_000; // 2025-12-16 00:00:00 UTC+8
    let tz_offset_ms: i64 = 8 * 3_600_000;

    let path = std::env::temp_dir().join("rexdb_energy_bench.rxf");
    println!("=== RexDB M1 Energy Benchmark ===");
    println!(
        "Dataset: {} PV inverters x {} rows (24h @ 5s) x 6 columns = {} data points",
        num_devices,
        rows_per_day,
        num_devices * rows_per_day * 6
    );

    let write_start = Instant::now();
    let mut writer = RxfWriter::create_atomic(&path, RxfWriteOptions::default()).unwrap();

    for d in 0..num_devices {
        let mut timestamps = Vec::with_capacity(rows_per_day);
        let mut pv_power_kw = Vec::with_capacity(rows_per_day);
        let mut voltage_v = Vec::with_capacity(rows_per_day);
        let mut temp_c = Vec::with_capacity(rows_per_day);
        let mut total_kwh = Vec::with_capacity(rows_per_day);
        let mut status = Vec::with_capacity(rows_per_day);
        let mut grid_ok = Vec::with_capacity(rows_per_day);

        let mut cumulative_kwh = 12_500.0 + (d as f64) * 100.0;

        for i in 0..rows_per_day {
            let ts = base_ts + (i as i64) * 5_000;
            timestamps.push(ts);

            let hour = (i as f64) * 5.0 / 3600.0;
            // Realistic PV bell curve (0.0 at night 0..6 and 18..24, peak ~50kW at noon)
            let power = if hour >= 6.0 && hour <= 18.0 {
                let rad = ((hour - 6.0) / 12.0) * std::f64::consts::PI;
                let raw = 50.0 * rad.sin() + (((i * 13 + d * 7) % 100) as f64 - 50.0) * 0.02;
                (raw.max(0.0) * 100.0).round() / 100.0
            } else {
                0.0
            };
            pv_power_kw.push(power);

            let volt = ((22000 + ((i + d * 11) % 350) as i32 - 175) as f64) / 100.0;
            voltage_v.push(volt);

            let temp = ((250 + ((power * 0.5) as i32) + ((i / 120) % 10) as i32) as f64) / 10.0;
            temp_c.push(temp);

            cumulative_kwh = ((cumulative_kwh + power * (5.0 / 3600.0)) * 1000.0).round() / 1000.0;
            total_kwh.push(cumulative_kwh);

            let st = if power > 0.0 { "RUNNING" } else { "NIGHT_SLEEP" };
            status.push(st.to_string());
            grid_ok.push(true);
        }

        let batch = DeviceBatch {
            device_id: 10_000 + d as u64,
            timestamps,
            columns: vec![
                (0, ColumnData::Float64(pv_power_kw)),
                (1, ColumnData::Float64(voltage_v)),
                (2, ColumnData::Float64(temp_c)),
                (3, ColumnData::Float64(total_kwh)),
                (4, ColumnData::String(status)),
                (5, ColumnData::Bool(grid_ok)),
            ],
        };
        writer.write_device_batch(&batch).unwrap();
    }

    let stats = writer.finish().unwrap();
    let write_elapsed = write_start.elapsed();
    let throughput = (stats.total_points as f64) / write_elapsed.as_secs_f64();

    println!("\n--- Write & Compression Results ---");
    println!(
        "Write time:           {:.2} ms ({:.0} points/sec)",
        write_elapsed.as_secs_f64() * 1000.0,
        throughput
    );
    println!(
        "Raw binary size:      {:.2} MB",
        stats.raw_binary_bytes as f64 / (1024.0 * 1024.0)
    );
    println!(
        "Total .rxf file size: {:.2} MB (Data: {:.2} MB | Rollup 1m+15m: {:.2} MB | Index: {:.2} KB)",
        stats.total_file_bytes as f64 / (1024.0 * 1024.0),
        stats.data_region_bytes as f64 / (1024.0 * 1024.0),
        stats.rollup_region_bytes as f64 / (1024.0 * 1024.0),
        stats.index_region_bytes as f64 / 1024.0,
    );
    println!(
        "Compression ratio:    {:.2}x total (Data-only: {:.2}x)",
        stats.compression_ratio(),
        stats.data_only_compression_ratio()
    );

    // Query benchmarks
    let open_start = Instant::now();
    let mut reader = RxfReader::open(&path).unwrap();
    println!(
        "\n--- Query Results (File open + index load: {:.2} ms) ---",
        open_start.elapsed().as_secs_f64() * 1000.0
    );

    let t0 = Instant::now();
    let last = reader.read_last_value(10_025, 3).unwrap();
    println!(
        "Zero-decode LAST(total_kwh): {:.3} ms -> ts={}, val={:.3} kWh",
        t0.elapsed().as_secs_f64() * 1000.0,
        last.0,
        last.1
    );

    for (label, gran) in [
        ("1m ", RollupGranularity::OneMin),
        ("5m ", RollupGranularity::FiveMin),
        ("15m", RollupGranularity::FifteenMin),
        ("1h ", RollupGranularity::OneHour),
    ] {
        let qt = Instant::now();
        let mut total_buckets = 0usize;
        for d in 0..num_devices {
            let buckets = reader
                .read_rollup(
                    10_000 + d as u64,
                    0,
                    gran,
                    base_ts,
                    base_ts + 86_400_000,
                    tz_offset_ms,
                )
                .unwrap();
            total_buckets += buckets.len();
        }
        println!(
            "All {} devices 24h {} rollup: {:.2} ms ({} buckets)",
            num_devices,
            label,
            qt.elapsed().as_secs_f64() * 1000.0,
            total_buckets
        );
    }

    let _ = std::fs::remove_file(&path);
}
