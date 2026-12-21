//! A2.3 acceptance: online hot backup (`POST /api/v1/admin/backup`) under concurrent
//! writes and compaction + offline verified restore (`rexdb-server restore --backup-dir ... --data-dir ...`),
//! covering Admin/non-Admin/unauthenticated permissions, empty/non-empty target guards,
//! tampered/missing backup rejection without half-finished directories, and 100% data + auth recovery.

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use rexdb_schema::{AclRule, AclScope, AuthStore, Privilege};
use rexdb_server::http::{base64_encode, json_escape};
use rexdb_server::{RexServer, ServerConfig};
use rexdb_storage::{BackupManifest, EngineConfig, RexEngine, BACKUP_MANIFEST_FILENAME};

const SERVER_BIN: &str = env!("CARGO_BIN_EXE_rexdb-server");

fn send_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    basic_auth: Option<(&str, &str)>,
    body: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    let auth_hdr = match basic_auth {
        Some((u, p)) => format!(
            "Authorization: Basic {}\r\n",
            base64_encode(format!("{u}:{p}").as_bytes())
        ),
        None => String::new(),
    };
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth_hdr}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    stream.flush().unwrap();

    let mut resp = String::new();
    stream.read_to_string(&mut resp).unwrap();
    let status = resp
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body_out = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, body_out)
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let ty = entry.file_type().unwrap();
        let s = entry.path();
        let d = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&s, &d);
        } else {
            fs::copy(&s, &d).unwrap();
        }
    }
}

#[test]
fn test_a2_3_online_hot_backup_concurrent_writes_and_verified_restore() {
    let root = std::env::temp_dir().join("rexdb_a2_3_backup_restore_e2e");
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();

    let src_data = root.join("src_data");
    let backup_dir = root.join("backup_01");
    let restored_data = root.join("restored_data");

    let engine = Arc::new(RexEngine::open(&src_data, EngineConfig::default()).unwrap());
    let auth = Arc::new(AuthStore::open(&src_data).unwrap());

    // Setup Admin user ("admin") and non-Admin reader/writer ("operator")
    auth.create_role("admin_role").unwrap();
    auth.grant_rule(
        "admin_role",
        AclRule {
            scope: AclScope::Global,
            privilege: Privilege::Admin,
        },
    )
    .unwrap();
    auth.create_user("admin", "admin-secret").unwrap();
    auth.grant_role("admin", "admin_role").unwrap();

    auth.create_role("op_role").unwrap();
    auth.grant_rule(
        "op_role",
        AclRule {
            scope: AclScope::Global,
            privilege: Privilege::Read,
        },
    )
    .unwrap();
    auth.grant_rule(
        "op_role",
        AclRule {
            scope: AclScope::Global,
            privilege: Privilege::Write,
        },
    )
    .unwrap();
    auth.create_user("operator", "op-secret").unwrap();
    auth.grant_role("operator", "op_role").unwrap();

    let handle = RexServer::new(
        Arc::clone(&engine),
        Arc::clone(&auth),
        ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            auth_enabled: true,
            ..Default::default()
        },
    )
    .spawn()
    .unwrap();
    let addr = handle.addr();

    // 1. Seed baseline data across multiple flushed .rxf files + 1 tombstone deletion
    let base: i64 = 1_765_814_400_000;
    for batch in 0..4 {
        let mut ilp = String::new();
        for i in 0..25 {
            let idx = batch * 25 + i;
            let ts = base + idx * 1_000;
            ilp.push_str(&format!("root.bkp.inv01 power_kw={}.5 {ts}\n", idx + 1));
        }
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/write/ilp",
            Some(("operator", "op-secret")),
            &ilp,
        );
        assert_eq!(code, 200, "seed write failed: {body}");
        assert_eq!(
            send_http(addr, "POST", "/api/v1/admin/flush", Some(("admin", "admin-secret")), "").0,
            200
        );
    }
    // Delete a narrow range via tombstone to verify tombstones.del is also backed up!
    let del_sql = format!(
        "DELETE FROM root.bkp.inv01 WHERE time >= {} AND time <= {}",
        base + 10_000,
        base + 14_000
    );
    assert_eq!(
        send_http(addr, "POST", "/api/v1/query", Some(("admin", "admin-secret")), &del_sql).0,
        200
    );

    // 2. Auth & parameter validation on POST /api/v1/admin/backup
    let valid_payload = format!(r#"{{"target_dir":"{}"}}"#, json_escape(&backup_dir.to_string_lossy()));
    assert_eq!(
        send_http(addr, "POST", "/api/v1/admin/backup", None, &valid_payload).0,
        401,
        "unauthenticated backup must return 401"
    );
    assert_eq!(
        send_http(
            addr,
            "POST",
            "/api/v1/admin/backup",
            Some(("operator", "op-secret")),
            &valid_payload
        )
        .0,
        403,
        "non-Admin backup must return 403"
    );
    for bad_body in ["", "not json", "{}", r#"{"target_dir":""}"#, r#"{"target_dir":"   "}"#] {
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/admin/backup",
            Some(("admin", "admin-secret")),
            bad_body,
        );
        assert_eq!(code, 400, "bad_body='{bad_body}' body={body}");
    }

    // Pre-existing non-empty target directory must be rejected (409) without overwriting
    let non_empty_target = root.join("already_has_files");
    fs::create_dir_all(&non_empty_target).unwrap();
    fs::write(non_empty_target.join("keep.txt"), b"do not touch").unwrap();
    let conflict_payload = format!(
        r#"{{"target_dir":"{}"}}"#,
        json_escape(&non_empty_target.to_string_lossy())
    );
    let (code, body) = send_http(
        addr,
        "POST",
        "/api/v1/admin/backup",
        Some(("admin", "admin-secret")),
        &conflict_payload,
    );
    assert_eq!(code, 409, "non-empty target_dir must return 409: {body}");
    assert_eq!(fs::read(non_empty_target.join("keep.txt")).unwrap(), b"do not touch");

    // 3. Online hot backup under concurrent HTTP writes + concurrent compaction!
    let stop = Arc::new(AtomicBool::new(false));
    let stop_w = Arc::clone(&stop);
    let writer_thread = thread::spawn(move || {
        let mut seq = 0i64;
        while !stop_w.load(Ordering::Relaxed) {
            let ts = base + 500_000 + seq * 1_000;
            let ilp = format!("root.bkp.live v={}.0 {ts}\n", seq + 1);
            let (c, b) = send_http(
                addr,
                "POST",
                "/api/v1/write/ilp",
                Some(("operator", "op-secret")),
                &ilp,
            );
            assert_eq!(c, 200, "concurrent write failed during hot backup: {b}");
            seq += 1;
            thread::sleep(Duration::from_millis(2));
        }
        seq
    });

    let stop_c = Arc::clone(&stop);
    let comp_engine = Arc::clone(&engine);
    let compact_thread = thread::spawn(move || {
        while !stop_c.load(Ordering::Relaxed) {
            let _ = comp_engine.compact();
            thread::sleep(Duration::from_millis(5));
        }
    });

    thread::sleep(Duration::from_millis(25));
    let (code, bkp_resp) = send_http(
        addr,
        "POST",
        "/api/v1/admin/backup",
        Some(("admin", "admin-secret")),
        &valid_payload,
    );
    stop.store(true, Ordering::Relaxed);
    let writes_done = writer_thread.join().unwrap();
    compact_thread.join().unwrap();

    assert_eq!(code, 200, "hot backup failed: {bkp_resp}");
    assert!(writes_done > 0, "concurrent writer should have made progress");
    assert!(bkp_resp.contains(r#""status":"ok""#), "resp={bkp_resp}");
    assert!(bkp_resp.contains(r#""files_copied":"#), "resp={bkp_resp}");
    assert!(bkp_resp.contains(r#""total_bytes":"#), "resp={bkp_resp}");
    assert!(bkp_resp.contains(r#""duration_ms":"#), "resp={bkp_resp}");

    // Repeating backup to the same non-empty backup_dir must be rejected (409)
    let (code_dup, _) = send_http(
        addr,
        "POST",
        "/api/v1/admin/backup",
        Some(("admin", "admin-secret")),
        &valid_payload,
    );
    assert_eq!(code_dup, 409, "re-using existing backup dir must return 409");

    handle.shutdown();

    // Verify backup_manifest.json structure
    let manifest_raw = fs::read_to_string(backup_dir.join(BACKUP_MANIFEST_FILENAME)).unwrap();
    let manifest = BackupManifest::from_json(&manifest_raw).unwrap();
    assert!(
        manifest.files.iter().any(|f| f.path.ends_with(".rxf")),
        "backup must include active .rxf files"
    );

    // 4. Offline restore failure modes (exit 1, ZERO half-finished data_dir left behind!)
    // 4a. CLI argument error -> exit 2
    let out_bad_cli = Command::new(SERVER_BIN)
        .args(["restore", "--backup-dir", backup_dir.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(out_bad_cli.status.code(), Some(2));

    // 4b. Tampered .rxf file -> SHA256 mismatch -> exit 1, target dir NOT created
    let tampered_bkp = root.join("backup_tampered");
    copy_dir_recursive(&backup_dir, &tampered_bkp);
    let first_rxf = manifest
        .files
        .iter()
        .find(|f| f.path.ends_with(".rxf"))
        .unwrap();
    let mut rxf_os_path = tampered_bkp.clone();
    for seg in first_rxf.path.split('/') {
        rxf_os_path.push(seg);
    }
    let mut rxf_bytes = fs::read(&rxf_os_path).unwrap();
    rxf_bytes[0] ^= 0xFF;
    fs::write(&rxf_os_path, &rxf_bytes).unwrap();

    let tampered_dst = root.join("should_not_exist_tampered");
    let out_tampered = Command::new(SERVER_BIN)
        .args([
            "restore",
            "--backup-dir",
            tampered_bkp.to_str().unwrap(),
            "--data-dir",
            tampered_dst.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(out_tampered.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&out_tampered.stderr).contains("SHA256 mismatch"),
        "stderr={}",
        String::from_utf8_lossy(&out_tampered.stderr)
    );
    assert!(
        !tampered_dst.exists(),
        "failed restore must not leave half-finished directory"
    );

    // 4c. Missing file in backup -> exit 1, target dir NOT created
    let missing_bkp = root.join("backup_missing");
    copy_dir_recursive(&backup_dir, &missing_bkp);
    fs::remove_file(missing_bkp.join("MANIFEST")).unwrap();
    let missing_dst = root.join("should_not_exist_missing");
    let out_missing = Command::new(SERVER_BIN)
        .args([
            "restore",
            "--backup-dir",
            missing_bkp.to_str().unwrap(),
            "--data-dir",
            missing_dst.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(out_missing.status.code(), Some(1));
    assert!(!missing_dst.exists());

    // 4d. Non-empty target --data-dir -> exit 1, existing contents untouched
    let occupied_dst = root.join("occupied_data_dir");
    fs::create_dir_all(&occupied_dst).unwrap();
    fs::write(occupied_dst.join("sentinel.txt"), b"existing").unwrap();
    let out_occupied = Command::new(SERVER_BIN)
        .args([
            "restore",
            "--backup-dir",
            backup_dir.to_str().unwrap(),
            "--data-dir",
            occupied_dst.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(out_occupied.status.code(), Some(1));
    assert_eq!(fs::read(occupied_dst.join("sentinel.txt")).unwrap(), b"existing");

    // 5. Clean offline restore -> exit 0 -> boot server on restored_data -> 100% data & auth verified!
    let out_ok = Command::new(SERVER_BIN)
        .args([
            "restore",
            "--backup-dir",
            backup_dir.to_str().unwrap(),
            "--data-dir",
            restored_data.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        out_ok.status.code(),
        Some(0),
        "restore failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out_ok.stdout),
        String::from_utf8_lossy(&out_ok.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out_ok.stdout).contains(r#""status":"ok""#),
        "stdout={}",
        String::from_utf8_lossy(&out_ok.stdout)
    );

    let restored_engine = Arc::new(RexEngine::open(&restored_data, EngineConfig::default()).unwrap());
    let verify = restored_engine.verify_all_files().unwrap();
    assert!(verify.corrupted_files.is_empty(), "corrupted={:?}", verify.corrupted_files);
    assert!(verify.ok_files >= 1);

    let restored_auth = Arc::new(AuthStore::open(&restored_data).unwrap());
    let restored_handle = RexServer::new(
        Arc::clone(&restored_engine),
        restored_auth,
        ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            auth_enabled: true,
            ..Default::default()
        },
    )
    .spawn()
    .unwrap();
    let r_addr = restored_handle.addr();

    // Verify backed-up users/RBAC work immediately on restored server
    assert_eq!(
        send_http(
            r_addr,
            "POST",
            "/api/v1/query",
            None,
            "SELECT LAST(power_kw) FROM root.bkp.inv01"
        )
        .0,
        401
    );
    let (code, body) = send_http(
        r_addr,
        "POST",
        "/api/v1/query",
        Some(("operator", "op-secret")),
        "SELECT LAST(power_kw) FROM root.bkp.inv01",
    );
    assert_eq!(code, 200, "body={body}");
    assert!(body.contains("\"value\":100.5"), "body={body}");

    // Verify 95 remaining seed rows (100 written - 5 deleted via tombstone [10s..14s]) are 100% intact
    let (ts_vec, _) = restored_engine
        .query_range("root.bkp.inv01", 0, base, base + 200_000)
        .unwrap();
    assert_eq!(
        ts_vec.len(),
        95,
        "expected exact 95 non-deleted rows after restore"
    );
    for deleted_offset in 10..=14 {
        assert!(
            !ts_vec.contains(&(base + deleted_offset * 1_000)),
            "tombstone-deleted timestamp must not resurrect after restore"
        );
    }

    restored_handle.shutdown();
    drop(restored_engine);
    drop(engine);
    let _ = fs::remove_dir_all(&root);
}
