//! H1 acceptance: SIGTERM/SIGINT trigger a graceful shutdown — the process
//! stops accepting connections, drains in-flight work within the 8 second
//! grace, exits with code 0, and every write the server acknowledged with
//! HTTP 200 is queryable after reopen. A second signal during the grace
//! period exits immediately.
//!
//! Unix only: on Windows targets this file compiles to nothing.

#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rexdb_file::ColumnData;
use rexdb_storage::{EngineConfig, RexEngine};

const SERVER_BIN: &str = env!("CARGO_BIN_EXE_rexdb-server");

fn fresh_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rexdb_h1_{tag}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn send_http(addr: SocketAddr, body: &str) -> Result<(u16, String), String> {
    let mut stream =
        TcpStream::connect_timeout(&addr, Duration::from_secs(3)).map_err(|e| e.to_string())?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let req = format!(
        "POST /api/v1/write/ilp HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).map_err(|e| e.to_string())?;
    stream.flush().map_err(|e| e.to_string())?;
    let mut resp = String::new();
    stream.read_to_string(&mut resp).map_err(|e| e.to_string())?;
    let status = resp
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("malformed response: {resp:?}"))?;
    let body = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    Ok((status, body))
}

fn spawn_server(data_dir: &std::path::Path) -> (Child, SocketAddr) {
    let mut cmd = Command::new(SERVER_BIN);
    cmd.arg("--data-dir")
        .arg(data_dir)
        .arg("--bind")
        .arg("127.0.0.1:0")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("failed to spawn rexdb-server");
    let stdout = child.stdout.take().expect("missing stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .expect("failed to read startup line");
    let addr_str = line
        .split("://")
        .nth(1)
        .and_then(|s| s.split_whitespace().next())
        .unwrap_or_else(|| panic!("no listen address in startup line: {line:?}"));
    let addr: SocketAddr = addr_str.parse().expect("invalid addr");
    // Drain stdout in the background so the child never blocks on a full pipe.
    thread::spawn(move || {
        let mut sink = String::new();
        while let Ok(n) = reader.read_line(&mut sink) {
            if n == 0 {
                break;
            }
            sink.clear();
        }
    });
    // Wait for /health readiness.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(mut s) = TcpStream::connect_timeout(&addr, Duration::from_secs(1)) {
            let req = "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
            if s.write_all(req.as_bytes()).is_ok() {
                let mut resp = String::new();
                let _ = s.read_to_string(&mut resp);
                if resp.starts_with("HTTP/1.1 200") {
                    break;
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "server did not become healthy within 10s"
        );
        thread::sleep(Duration::from_millis(25));
    }
    (child, addr)
}

fn send_signal(pid: u32, sig: &str) {
    let status = Command::new("sh")
        .arg("-c")
        .arg(format!("kill -{sig} {pid}"))
        .status()
        .expect("failed to run kill");
    assert!(status.success(), "kill -{sig} failed");
}

fn wait_exit(child: &mut Child, limit: Duration) -> (Duration, Option<i32>) {
    let started = Instant::now();
    loop {
        match child.try_wait().expect("try_wait failed") {
            Some(st) => return (started.elapsed(), st.code()),
            None => {
                assert!(
                    started.elapsed() < limit,
                    "server did not exit within {limit:?}"
                );
                thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

/// Continuously writes ILP batches until `stop` is set; records the batch
/// sequence numbers the server acknowledged with 200.
fn spawn_writer(
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    confirmed: Arc<Mutex<Vec<i64>>>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let base: i64 = 1_765_814_400_000;
        let mut seq = 0i64;
        while !stop.load(Ordering::SeqCst) {
            let ts = base + seq * 1_000;
            let line = format!("root.h1.dev power_kw={}.0 {ts}\n", 100 + seq % 50);
            if let Ok((200, body)) = send_http(addr, &line) {
                if body.contains("\"written_points\":1") {
                    confirmed.lock().unwrap().push(ts);
                }
            }
            seq += 1;
            thread::sleep(Duration::from_millis(25));
        }
    })
}

#[test]
fn test_h1_sigterm_graceful_shutdown_confirmed_data_queryable() {
    let dir = fresh_dir("sigterm");
    let (mut child, addr) = spawn_server(&dir);

    // Batch A: confirmed before any signal.
    let base: i64 = 1_765_814_400_000;
    let ilp_a = format!(
        "root.h1.dev power_kw=1.0 {}\nroot.h1.dev power_kw=2.0 {}\n",
        base - 2_000,
        base - 1_000
    );
    let (code, body) = send_http(addr, &ilp_a).expect("batch A write failed");
    assert_eq!(code, 200, "body={body}");
    assert!(body.contains("\"written_points\":2"), "body={body}");

    // Continuous writer while the shutdown signal arrives.
    let stop = Arc::new(AtomicBool::new(false));
    let confirmed = Arc::new(Mutex::new(Vec::new()));
    let writer = spawn_writer(addr, Arc::clone(&stop), Arc::clone(&confirmed));
    thread::sleep(Duration::from_millis(400));

    send_signal(child.id(), "TERM");
    let (elapsed, code) = wait_exit(&mut child, Duration::from_secs(8));
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();

    assert_eq!(code, Some(0), "exit code must be 0 after SIGTERM");
    assert!(
        elapsed <= Duration::from_secs(8),
        "exit took {elapsed:?}, grace is 8s"
    );

    // Every acknowledged write (batch A + all confirmed writer batches)
    // must be queryable after reopening the engine.
    let mut expected: Vec<i64> = vec![base - 2_000, base - 1_000];
    expected.extend(confirmed.lock().unwrap().iter().copied());
    expected.sort_unstable();
    expected.dedup();

    let engine = RexEngine::open(&dir, EngineConfig::default()).expect("reopen failed");
    let col_id = engine.resolve_column_id("root.h1.dev", "power_kw").unwrap();
    assert!(
        expected.len() >= 10,
        "writer should have confirmed multiple batches, got {}",
        expected.len()
    );
    for (i, ts) in expected.iter().enumerate() {
        let (ts_out, col) = engine
            .query_range("root.h1.dev", col_id, *ts, *ts)
            .expect("query_range failed");
        assert_eq!(ts_out, vec![*ts], "missing confirmed point #{i} at {ts}");
        match &col {
            ColumnData::Float64(v) => assert_eq!(v.len(), 1, "point #{i} at {ts}"),
            other => panic!("unexpected column {other:?}"),
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_h1_sigint_graceful_shutdown_exit_zero() {
    let dir = fresh_dir("sigint");
    let (mut child, addr) = spawn_server(&dir);

    let base: i64 = 1_765_814_400_000;
    let (code, body) = send_http(addr, &format!("root.h1.dev power_kw=5.0 {}\n", base + 9_000))
        .expect("write failed");
    assert_eq!(code, 200, "body={body}");

    send_signal(child.id(), "INT");
    let (elapsed, code) = wait_exit(&mut child, Duration::from_secs(8));
    assert_eq!(code, Some(0), "exit code must be 0 after SIGINT");
    assert!(elapsed <= Duration::from_secs(8), "exit took {elapsed:?}");

    let engine = RexEngine::open(&dir, EngineConfig::default()).expect("reopen failed");
    let col_id = engine.resolve_column_id("root.h1.dev", "power_kw").unwrap();
    let (ts_out, col) = engine
        .query_range("root.h1.dev", col_id, base + 9_000, base + 9_000)
        .unwrap();
    assert_eq!(ts_out, vec![base + 9_000]);
    assert_eq!(col, ColumnData::Float64(vec![5.0]));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_h1_second_signal_during_grace_exits_immediately() {
    let dir = fresh_dir("second_signal");
    let (mut child, addr) = spawn_server(&dir);

    // Hold an idle keep-alive connection open so the server has an active
    // connection to drain (bounded by the 2s idle timeout).
    let mut ka = TcpStream::connect_timeout(&addr, Duration::from_secs(3)).unwrap();
    let req = format!(
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n"
    );
    ka.write_all(req.as_bytes()).unwrap();
    ka.flush().unwrap();
    let mut resp = String::new();
    ka.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    ka.read_to_string(&mut resp).unwrap();
    assert!(resp.starts_with("HTTP/1.1 200"));

    // First signal starts the grace period; the second one must cut it short.
    send_signal(child.id(), "TERM");
    thread::sleep(Duration::from_millis(150));
    let second_at = Instant::now();
    send_signal(child.id(), "TERM");

    let (elapsed_total, code) = wait_exit(&mut child, Duration::from_secs(8));
    assert_eq!(code, Some(0));
    // The second signal must not have waited out the full 8s grace.
    assert!(
        elapsed_total < Duration::from_secs(6),
        "second signal did not shortcut the grace: total {elapsed_total:?}"
    );
    assert!(
        second_at.elapsed() < Duration::from_secs(4),
        "exit took {:?} after the second signal",
        second_at.elapsed()
    );
    let _ = std::fs::remove_dir_all(&dir);
}
