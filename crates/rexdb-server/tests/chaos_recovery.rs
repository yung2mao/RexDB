use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rexdb_common::{ColumnSchema, DataType};
use rexdb_file::ColumnData;
use rexdb_schema::AuthStore;
use rexdb_server::{RexServer, ServerConfig};
use rexdb_storage::{DiskMode, EngineConfig, RexEngine};

const SERVER_BIN: &str = env!("CARGO_BIN_EXE_rexdb-server");

fn fresh_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rexdb_chaos_{tag}"));
    let _ = remove_dir_force(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// Clears readonly flags on any files before removing `dir` (required on Windows).
fn remove_dir_force(dir: &Path) -> std::io::Result<()> {
    if !dir.exists() {
        return Ok(());
    }
    if dir.is_file() {
        if let Ok(meta) = fs::metadata(dir) {
            let mut perms = meta.permissions();
            if perms.readonly() {
                perms.set_readonly(false);
                let _ = fs::set_permissions(dir, perms);
            }
        }
        return fs::remove_file(dir);
    }
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                let _ = remove_dir_force(&p);
            } else if let Ok(meta) = fs::metadata(&p) {
                let mut perms = meta.permissions();
                if perms.readonly() {
                    perms.set_readonly(false);
                    let _ = fs::set_permissions(&p, perms);
                }
            }
        }
    }
    fs::remove_dir_all(dir)
}

fn send_http(addr: SocketAddr, method: &str, path: &str, body: &str) -> Result<(u16, String), String> {
    let mut stream =
        TcpStream::connect_timeout(&addr, Duration::from_secs(3)).map_err(|e| e.to_string())?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).map_err(|e| e.to_string())?;
    stream.flush().map_err(|e| e.to_string())?;

    let mut resp = String::new();
    stream.read_to_string(&mut resp).map_err(|e| e.to_string())?;
    let status_code = resp
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("Malformed HTTP response: {resp:?}"))?;
    let body_out = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    Ok((status_code, body_out))
}

fn spawn_server_process(data_dir: &Path, extra_args: &[&str]) -> (Child, SocketAddr) {
    let mut cmd = Command::new(SERVER_BIN);
    cmd.arg("--data-dir")
        .arg(data_dir)
        .arg("--bind")
        .arg("127.0.0.1:0")
        .args(extra_args)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());

    let mut child = cmd.spawn().expect("Failed to spawn rexdb-server subprocess");
    let stdout = child.stdout.take().expect("Missing child stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .expect("Failed to read rexdb-server startup line");

    // Startup line contains "RexDB server listening on <scheme>://<ip>:<port> (...)"
    let addr_str = line
        .split("://")
        .nth(1)
        .and_then(|s| s.split_whitespace().next())
        .unwrap_or_else(|| panic!("Could not parse listen address from stdout line: {line:?}"));
    let addr: SocketAddr = addr_str
        .parse()
        .unwrap_or_else(|e| panic!("Invalid socket addr '{addr_str}': {e}"));

    // Keep draining child stdout in a background thread so the child never blocks on a full pipe
    thread::spawn(move || {
        let mut sink = String::new();
        while let Ok(n) = reader.read_line(&mut sink) {
            if n == 0 {
                break;
            }
            sink.clear();
        }
    });

    // Wait for /health readiness
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok((200, _)) = send_http(addr, "GET", "/health", "") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "rexdb-server subprocess did not become healthy within 10s"
        );
        thread::sleep(Duration::from_millis(25));
    }

    (child, addr)
}

fn list_files_with_ext(dir: &Path, ext: &str) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                out.extend(list_files_with_ext(&p, ext));
            } else if p.extension().and_then(|s| s.to_str()) == Some(ext) {
                out.push(p);
            }
        }
    }
    out.sort();
    out
}

/// Scenario 1: Real `rexdb-server` subprocess crash recovery under `kill()` (TerminateProcess / SIGKILL).
/// Every HTTP ILP batch that returned 200 with `rejected == []` before the kill MUST be 100%
/// recoverable after restart with zero data loss and zero duplicate timestamps.
#[test]
fn chaos_01_subprocess_sigkill_crash_recovery() {
    let dir = fresh_dir("01_sigkill_recovery");

    let (mut child, addr) =
        spawn_server_process(&dir, &["--max-memory-mb", "32", "--compact-interval-secs", "1"]);

    // Confirmed writes recorded per device: device_path -> (ts -> val)
    let confirmed: Arc<Mutex<BTreeMap<String, BTreeMap<i64, f64>>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let base_ts = 1_765_814_400_000i64;

    // Phase A: Deterministic confirmed writes + an active flush before chaos writers start
    for d in 0..4usize {
        let dev = format!("root.chaos01.dev{d}");
        let mut payload = String::new();
        let mut batch_pts = Vec::new();
        for i in 0..25i64 {
            let ts = base_ts + i * 1_000;
            let val = (d * 1000) as f64 + (i as f64) * 1.5;
            payload.push_str(&format!("{dev} power_kw={val:.3} {ts}\n"));
            batch_pts.push((ts, val));
        }
        let (code, body) = send_http(addr, "POST", "/api/v1/write/ilp", &payload)
            .expect("Phase A write failed");
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains(r#""rejected":[]"#), "body={body}");
        let mut map = confirmed.lock().unwrap();
        let dev_map = map.entry(dev).or_default();
        for (ts, val) in batch_pts {
            dev_map.insert(ts, val);
        }
    }

    // Trigger one explicit flush so both `.rxf` files and live WAL/MemTable exist
    let (code, body) = send_http(addr, "POST", "/api/v1/admin/flush", "").unwrap();
    assert_eq!(code, 200, "flush failed: {body}");

    // Phase B: Spawn 2 concurrent writers continuously sending ILP batches while main thread kills the server
    let stop_writers = Arc::new(AtomicBool::new(false));
    let mut writer_handles = Vec::new();
    for worker in 0..2usize {
        let conf = Arc::clone(&confirmed);
        let stop = Arc::clone(&stop_writers);
        writer_handles.push(thread::spawn(move || {
            let mut seq = 0i64;
            while !stop.load(Ordering::Relaxed) && seq < 120 {
                let d = worker * 2 + (seq as usize % 2);
                let dev = format!("root.chaos01.dev{d}");
                let mut payload = String::new();
                let mut batch_pts = Vec::new();
                for j in 0..5i64 {
                    let ts = base_ts + 100_000 + (seq * 10 + j) * 1_000;
                    let val = (d * 10_000) as f64 + (seq * 10 + j) as f64 + 0.25;
                    payload.push_str(&format!("{dev} power_kw={val:.3} {ts}\n"));
                    batch_pts.push((ts, val));
                }
                match send_http(addr, "POST", "/api/v1/write/ilp", &payload) {
                    Ok((200, body)) if body.contains(r#""rejected":[]"#) => {
                        let mut map = conf.lock().unwrap();
                        let dev_map = map.entry(dev).or_default();
                        for (ts, val) in batch_pts {
                            dev_map.insert(ts, val);
                        }
                    }
                    _ => {
                        // Server killed mid-request; stop cleanly
                        break;
                    }
                }
                seq += 1;
            }
        }));
    }

    // Let concurrent writes run briefly (and trigger an in-flight flush), then SIGKILL / TerminateProcess
    thread::sleep(Duration::from_millis(80));
    let _ = send_http(addr, "POST", "/api/v1/admin/flush", "");
    thread::sleep(Duration::from_millis(20));

    child.kill().expect("Failed to kill rexdb-server subprocess");
    let _ = child.wait();
    stop_writers.store(true, Ordering::Relaxed);
    for h in writer_handles {
        h.join().unwrap();
    }

    let confirmed_snapshot = confirmed.lock().unwrap().clone();
    let total_confirmed: usize = confirmed_snapshot.values().map(|m| m.len()).sum();
    assert!(
        total_confirmed >= 100,
        "Expected at least 100 confirmed points before crash, got {total_confirmed}"
    );

    // Phase C: Reopen engine on the crashed data_dir and verify 100% of confirmed writes recovered
    {
        let eng = RexEngine::open(&dir, EngineConfig::default())
            .expect("RexEngine failed to recover after SIGKILL/TerminateProcess");

        let report = eng.verify_all_files().unwrap();
        assert!(
            report.corrupted_files.is_empty(),
            "Corrupted .rxf files after crash recovery: {:?}",
            report.corrupted_files
        );

        for (dev, expected_pts) in &confirmed_snapshot {
            let col_id = eng
                .resolve_column_id(dev, "power_kw")
                .unwrap_or_else(|e| panic!("Missing column after recovery for {dev}: {e}"));
            let (ts_vec, col_data) = eng
                .query_range(dev, col_id, i64::MIN, i64::MAX)
                .unwrap_or_else(|e| panic!("Query failed after recovery for {dev}: {e}"));

            // Verify strictly monotonic timestamps (no duplicates)
            for w in ts_vec.windows(2) {
                assert!(
                    w[0] < w[1],
                    "Duplicate or unsorted timestamp in {dev}: {} >= {}",
                    w[0],
                    w[1]
                );
            }

            let vals = match col_data {
                ColumnData::Float64(v) => v,
                other => panic!("Expected Float64 for {dev}, got {other:?}"),
            };
            assert_eq!(ts_vec.len(), vals.len());
            assert!(
                ts_vec.len() >= expected_pts.len(),
                "Data loss in {dev}: recovered {} < confirmed {}",
                ts_vec.len(),
                expected_pts.len()
            );

            let recovered_map: BTreeMap<i64, f64> =
                ts_vec.into_iter().zip(vals.into_iter()).collect();
            for (&exp_ts, &exp_val) in expected_pts {
                let actual = recovered_map
                    .get(&exp_ts)
                    .unwrap_or_else(|| panic!("Lost confirmed point ({dev}, ts={exp_ts})"));
                assert!(
                    (actual - exp_val).abs() < 1e-3,
                    "Value mismatch in {dev} at ts={exp_ts}: expected {exp_val}, got {actual}"
                );
            }
        }
    }

    // Phase D: Restart a second real `rexdb-server` subprocess on the recovered dir and query via HTTP
    {
        let (mut child2, addr2) = spawn_server_process(&dir, &[]);
        let (code, body) = send_http(
            addr2,
            "POST",
            "/api/v1/query",
            "SELECT LAST(power_kw) FROM root.chaos01.dev0",
        )
        .unwrap();
        assert_eq!(code, 200, "Post-recovery HTTP query failed: {body}");
        assert!(body.contains(r#""type":"last""#), "body={body}");
        let _ = child2.kill();
        let _ = child2.wait();
    }

    let _ = remove_dir_force(&dir);
}

/// Scenario 2: Truncated mid-frame WAL tail and CRC-corrupted WAL tail record tolerance.
/// `RexEngine::open` must safely replay all prior committed records, truncate the torn/corrupt tail,
/// and accept new writes without panicking or blocking startup.
#[test]
fn chaos_02_wal_truncated_and_corrupted_tail_recovery() {
    // 2A: Truncated mid-frame WAL tail (valid 17-byte header claiming 256-byte payload, only 12 bytes present)
    let dir_trunc = fresh_dir("02_wal_trunc");
    {
        let eng = RexEngine::open(&dir_trunc, EngineConfig::default()).unwrap();
        let tpl = eng
            .register_template("t", vec![ColumnSchema::new(0, "v", DataType::Float64)])
            .unwrap();
        eng.register_device(1, tpl, "root.chaos02.trunc").unwrap();
        for i in 1..=5i64 {
            eng.write_batch(
                "root.chaos02.trunc",
                vec![1_700_000_000_000 + i * 1_000],
                vec![(0, ColumnData::Float64(vec![i as f64 * 10.0]))],
            )
            .unwrap();
        }
        // Intentionally drop without flush so all 5 records live in WAL
    }

    let wal_files = list_files_with_ext(&dir_trunc.join("wal"), "wal");
    assert!(!wal_files.is_empty(), "Expected active .wal file");
    let last_wal = wal_files.last().unwrap();
    {
        let mut f = OpenOptions::new().append(true).open(last_wal).unwrap();
        let mut fake_hdr = [0u8; 17];
        fake_hdr[0..4].copy_from_slice(&256u32.to_le_bytes()); // claims 256 bytes payload
        fake_hdr[4..8].copy_from_slice(&0x1234_5678u32.to_le_bytes()); // arbitrary CRC
        fake_hdr[8..16].copy_from_slice(&999u64.to_le_bytes()); // seq_no
        fake_hdr[16] = 1; // WAL_REC_WRITE_BATCH
        f.write_all(&fake_hdr).unwrap();
        f.write_all(&[0xAAu8; 12]).unwrap(); // only 12 of 256 bytes written
        f.sync_all().unwrap();
    }

    {
        let eng = RexEngine::open(&dir_trunc, EngineConfig::default())
            .expect("Engine should recover cleanly from truncated WAL tail");
        let (ts, vals) = eng
            .query_range(
                "root.chaos02.trunc",
                0,
                1_700_000_000_000,
                1_700_000_010_000,
            )
            .unwrap();
        assert_eq!(
            ts,
            vec![
                1_700_000_001_000,
                1_700_000_002_000,
                1_700_000_003_000,
                1_700_000_004_000,
                1_700_000_005_000,
            ]
        );
        assert_eq!(vals, ColumnData::Float64(vec![10.0, 20.0, 30.0, 40.0, 50.0]));

        // Subsequent writes after truncation must continue working cleanly
        eng.write_batch(
            "root.chaos02.trunc",
            vec![1_700_000_006_000],
            vec![(0, ColumnData::Float64(vec![60.0]))],
        )
        .unwrap();
        assert_eq!(
            eng.query_last("root.chaos02.trunc", 0).unwrap(),
            Some((1_700_000_006_000, 60.0))
        );
    }
    let _ = remove_dir_force(&dir_trunc);

    // 2B: CRC-corrupted final WAL record (full length present at EOF, payload bytes flipped)
    let dir_crc = fresh_dir("02_wal_crc");
    {
        let eng = RexEngine::open(&dir_crc, EngineConfig::default()).unwrap();
        let tpl = eng
            .register_template("t", vec![ColumnSchema::new(0, "v", DataType::Float64)])
            .unwrap();
        eng.register_device(1, tpl, "root.chaos02.crc").unwrap();
        for i in 1..=3i64 {
            eng.write_batch(
                "root.chaos02.crc",
                vec![1_700_000_000_000 + i * 1_000],
                vec![(0, ColumnData::Float64(vec![i as f64 * 100.0]))],
            )
            .unwrap();
        }
    }

    let wal_files = list_files_with_ext(&dir_crc.join("wal"), "wal");
    let last_wal = wal_files.last().unwrap();
    {
        let len = fs::metadata(last_wal).unwrap().len();
        assert!(len > 8);
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(last_wal)
            .unwrap();
        f.seek(SeekFrom::Start(len - 4)).unwrap();
        let mut tail = [0u8; 4];
        f.read_exact(&mut tail).unwrap();
        for b in &mut tail {
            *b ^= 0xFF;
        }
        f.seek(SeekFrom::Start(len - 4)).unwrap();
        f.write_all(&tail).unwrap();
        f.sync_all().unwrap();
    }

    {
        let eng = RexEngine::open(&dir_crc, EngineConfig::default())
            .expect("Engine should drop CRC-corrupted tail record and recover prior records");
        let (ts, vals) = eng
            .query_range("root.chaos02.crc", 0, 1_700_000_000_000, 1_700_000_010_000)
            .unwrap();
        assert_eq!(ts, vec![1_700_000_001_000, 1_700_000_002_000]);
        assert_eq!(vals, ColumnData::Float64(vec![100.0, 200.0]));

        // Subsequent write succeeds cleanly
        eng.write_batch(
            "root.chaos02.crc",
            vec![1_700_000_004_000],
            vec![(0, ColumnData::Float64(vec![400.0]))],
        )
        .unwrap();
        assert_eq!(
            eng.query_last("root.chaos02.crc", 0).unwrap(),
            Some((1_700_000_004_000, 400.0))
        );
    }
    let _ = remove_dir_force(&dir_crc);
}

/// Scenario 3: Corrupted `.rxf` file detection and `rexdb-server repair` CLI drill.
/// Verifies structured error reporting (no panic) on tampered `.rxf` files and non-zero exit code.
#[test]
fn chaos_03_corrupted_rxf_detection_and_repair_cli() {
    let dir = fresh_dir("03_rxf_repair");
    {
        let eng = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = eng
            .register_template("t", vec![ColumnSchema::new(0, "p", DataType::Float64)])
            .unwrap();
        eng.register_device(1, tpl, "root.chaos03.d1").unwrap();
        eng.register_device(1, tpl, "root.chaos03.d2").unwrap();

        eng.write_batch(
            "root.chaos03.d1",
            vec![1_700_000_001_000, 1_700_000_002_000],
            vec![(0, ColumnData::Float64(vec![11.0, 12.0]))],
        )
        .unwrap();
        eng.flush().unwrap();

        eng.write_batch(
            "root.chaos03.d2",
            vec![1_700_000_003_000, 1_700_000_004_000],
            vec![(0, ColumnData::Float64(vec![21.0, 22.0]))],
        )
        .unwrap();
        eng.flush().unwrap();
    }

    // 3A: Healthy `rexdb-server repair` exits 0 with status=ok
    let ok_out = Command::new(SERVER_BIN)
        .arg("repair")
        .arg("--data-dir")
        .arg(&dir)
        .output()
        .expect("Failed to execute rexdb-server repair");
    let ok_stdout = String::from_utf8_lossy(&ok_out.stdout);
    assert!(
        ok_out.status.success(),
        "Expected healthy repair exit 0, got {:?}, stdout={ok_stdout}, stderr={}",
        ok_out.status,
        String::from_utf8_lossy(&ok_out.stderr)
    );
    assert!(ok_stdout.contains(r#""status":"ok""#), "stdout={ok_stdout}");
    assert!(
        ok_stdout.contains(r#""total_rxf_files":2"#),
        "stdout={ok_stdout}"
    );
    assert!(
        ok_stdout.contains(r#""corrupted_rxf_files":0"#),
        "stdout={ok_stdout}"
    );

    // 3B: Tamper with the first `.rxf` file (flip bytes in Footer/Index CRC region)
    let rxf_files = list_files_with_ext(&dir.join("data"), "rxf");
    assert_eq!(rxf_files.len(), 2);
    let victim = &rxf_files[0];
    {
        let len = fs::metadata(victim).unwrap().len();
        assert!(len > 24);
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(victim)
            .unwrap();
        f.seek(SeekFrom::Start(len - 16)).unwrap();
        let mut buf = [0u8; 8];
        f.read_exact(&mut buf).unwrap();
        for b in &mut buf {
            *b ^= 0xFF;
        }
        f.seek(SeekFrom::Start(len - 16)).unwrap();
        f.write_all(&buf).unwrap();
        f.sync_all().unwrap();
    }

    // Engine verify_all_files returns structured VerifyReport with 1 ok, 1 corrupted (no panic)
    {
        let eng = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let report = eng.verify_all_files().unwrap();
        assert_eq!(report.total_files, 2);
        assert_eq!(report.ok_files, 1);
        assert_eq!(report.corrupted_files.len(), 1);
    }

    // 3C: `rexdb-server repair` detects the corruption, exits non-zero, and prints structured JSON + stderr detail
    let bad_out = Command::new(SERVER_BIN)
        .arg("repair")
        .arg("--data-dir")
        .arg(&dir)
        .output()
        .expect("Failed to execute rexdb-server repair on corrupted dir");
    let bad_stdout = String::from_utf8_lossy(&bad_out.stdout);
    let bad_stderr = String::from_utf8_lossy(&bad_out.stderr);
    assert!(
        !bad_out.status.success(),
        "Expected non-zero exit code for corrupted .rxf, got 0"
    );
    assert!(
        bad_stdout.contains(r#""status":"corrupted""#),
        "stdout={bad_stdout}"
    );
    assert!(
        bad_stdout.contains(r#""ok_rxf_files":1"#),
        "stdout={bad_stdout}"
    );
    assert!(
        bad_stdout.contains(r#""corrupted_rxf_files":1"#),
        "stdout={bad_stdout}"
    );
    assert!(
        bad_stderr.contains("CORRUPTED"),
        "stderr={bad_stderr}"
    );

    let _ = remove_dir_force(&dir);
}

/// Scenario 4: Read-only / unwritable path degradation.
/// Verifies clear I/O errors (no silent swallow or panic) when paths are unwritable,
/// when metadata files are read-only, and when `DiskMode::ReadOnly` is active over HTTP.
#[test]
fn chaos_04_readonly_and_unwritable_path_degradation() {
    // 4A: Regular file obstructing data_dir creation -> guaranteed I/O error on all OS/privileges
    let base = fresh_dir("04_unwritable");
    let blocked_path = base.join("not_a_directory");
    fs::write(&blocked_path, b"blocker").unwrap();

    let open_err = RexEngine::open(&blocked_path, EngineConfig::default());
    assert!(
        open_err.is_err(),
        "Expected RexEngine::open on file path to return Err"
    );
    let auth_err = AuthStore::open(&blocked_path);
    assert!(
        auth_err.is_err(),
        "Expected AuthStore::open on file path to return Err"
    );

    // `rexdb-server repair` against unwritable/invalid data_dir must exit non-zero with clear stderr
    let rep_out = Command::new(SERVER_BIN)
        .arg("repair")
        .arg("--data-dir")
        .arg(&blocked_path)
        .output()
        .expect("Failed to run repair on blocked path");
    assert!(!rep_out.status.success());
    let rep_stderr = String::from_utf8_lossy(&rep_out.stderr);
    assert!(
        rep_stderr.contains("Repair failed"),
        "Expected clear repair error in stderr, got: {rep_stderr}"
    );

    // 4B: Read-only schema.wal permission error check
    let ro_dir = base.join("ro_schema");
    fs::create_dir_all(&ro_dir).unwrap();
    {
        let eng = RexEngine::open(&ro_dir, EngineConfig::default()).unwrap();
        let tpl = eng
            .register_template("t", vec![ColumnSchema::new(0, "v", DataType::Float64)])
            .unwrap();
        eng.register_device(1, tpl, "root.chaos04.d1").unwrap();
    }
    let schema_wal = ro_dir.join("schema.wal");
    assert!(schema_wal.exists());
    let mut perms = fs::metadata(&schema_wal).unwrap().permissions();
    perms.set_readonly(true);
    fs::set_permissions(&schema_wal, perms).unwrap();

    // Check if the current OS/user actually enforces readonly on files (e.g. non-root Linux & Windows)
    let probe_write = OpenOptions::new().append(true).open(&schema_wal);
    if probe_write.is_err() {
        let ro_open = RexEngine::open(&ro_dir, EngineConfig::default());
        assert!(
            ro_open.is_err(),
            "Expected RexEngine::open to surface permission error when schema.wal is read-only"
        );
    }

    // Restore writable permission before cleanup
    let mut perms = fs::metadata(&schema_wal).unwrap().permissions();
    perms.set_readonly(false);
    fs::set_permissions(&schema_wal, perms).unwrap();

    // 4C: Runtime DiskMode::ReadOnly over HTTP returns clear error (no silent 200), reads remain live
    let http_dir = base.join("http_readonly");
    fs::create_dir_all(&http_dir).unwrap();
    let eng = Arc::new(RexEngine::open(&http_dir, EngineConfig::default()).unwrap());
    let auth = Arc::new(AuthStore::open(&http_dir).unwrap());
    let handle = RexServer::new(
        Arc::clone(&eng),
        auth,
        ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            ..Default::default()
        },
    )
    .spawn()
    .unwrap();

    let (code, body) = send_http(
        handle.addr(),
        "POST",
        "/api/v1/write/ilp",
        "root.chaos04.http v=42.0 1700000001000\n",
    )
    .unwrap();
    assert_eq!(code, 200, "body={body}");

    eng.set_disk_mode(DiskMode::ReadOnly);

    let (code, body) = send_http(
        handle.addr(),
        "POST",
        "/api/v1/write/ilp",
        "root.chaos04.http v=43.0 1700000002000\n",
    )
    .unwrap();
    assert_eq!(
        code, 400,
        "Expected HTTP 400 under DiskMode::ReadOnly, got {code} body={body}"
    );
    assert!(body.contains("ReadOnly"), "body={body}");

    // Health and read queries must remain available during ReadOnly degradation
    let (h_code, _) = send_http(handle.addr(), "GET", "/health", "").unwrap();
    assert_eq!(h_code, 200);
    let (q_code, q_body) = send_http(
        handle.addr(),
        "POST",
        "/api/v1/query",
        "SELECT LAST(v) FROM root.chaos04.http",
    )
    .unwrap();
    assert_eq!(q_code, 200, "q_body={q_body}");
    assert!(q_body.contains("42"), "q_body={q_body}");

    handle.shutdown();
    let _ = remove_dir_force(&base);
}
