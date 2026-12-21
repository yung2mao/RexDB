//! H6 acceptance: the `user` CLI reports failures instead of silently
//! succeeding — `grant-role` on a missing user and `create-user` on an
//! existing user exit 1 with the exact stderr messages, and a rejected
//! duplicate create leaves the existing user's password and roles untouched.

use std::process::{Command, Output};

use rexdb_schema::AuthStore;

const SERVER_BIN: &str = env!("CARGO_BIN_EXE_rexdb-server");

fn run_user(args: &[&str]) -> Output {
    let mut cmd = Command::new(SERVER_BIN);
    cmd.arg("user").arg("--data-dir").arg(data_dir());
    for a in args {
        cmd.arg(a);
    }
    cmd.output().expect("failed to run rexdb-server user")
}

fn data_dir() -> std::path::PathBuf {
    std::env::temp_dir().join("rexdb_h6_user_cli")
}

#[test]
fn test_h6_user_cli_error_paths_and_preserved_user_data() {
    let dir = data_dir();
    let _ = std::fs::remove_dir_all(&dir);

    // Normal success path: create user, create role, grant role.
    let out = run_user(&["create-user", "alice", "pw-original"]);
    assert_eq!(out.status.code(), Some(0), "stdout={}", String::from_utf8_lossy(&out.stdout));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains(r#"{"status":"ok","action":"create-user","user":"alice"}"#),
        "success output format must stay unchanged: {stdout}"
    );

    let out = run_user(&["create-role", "readers"]);
    assert_eq!(out.status.code(), Some(0));
    let out = run_user(&["grant-role", "alice", "readers"]);
    assert_eq!(out.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains(r#"{"status":"ok","action":"grant-role","user":"alice","role":"readers"}"#),
        "success output format must stay unchanged: {stdout}"
    );

    // grant-role on a missing user: exit 1, exact stderr, no changes.
    let out = run_user(&["grant-role", "ghost", "readers"]);
    assert_eq!(out.status.code(), Some(1), "stdout={}", String::from_utf8_lossy(&out.stdout));
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "user not found: ghost\n",
        "stderr must be exactly the H6 message"
    );

    // create-user on an existing user: exit 1, exact stderr.
    let out = run_user(&["create-user", "alice", "pw-invasive"]);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&out.stderr),
        "user already exists: alice\n",
        "stderr must be exactly the H6 message"
    );

    // The existing user's password and roles are untouched.
    let auth = AuthStore::open(&dir).unwrap();
    auth.authenticate("alice", "pw-original").unwrap();
    assert!(auth.authenticate("alice", "pw-invasive").is_err());
    let sess = auth.authenticate("alice", "pw-original").unwrap();
    assert_eq!(sess.roles, vec!["readers".to_string()]);

    let _ = std::fs::remove_dir_all(&dir);
}

fn run_user_in(dir: &std::path::Path, args: &[&str]) -> Output {
    let mut cmd = Command::new(SERVER_BIN);
    cmd.arg("user");
    for a in args {
        cmd.arg(a);
    }
    cmd.arg("--data-dir").arg(dir);
    cmd.output().expect("failed to run rexdb-server user")
}

fn send_http_basic(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    user: &str,
    pass: &str,
) -> (u16, String) {
    use rexdb_server::http::base64_encode;
    use std::io::{Read, Write};
    use std::net::TcpStream;

    let mut stream = TcpStream::connect(addr).unwrap();
    let token = base64_encode(format!("{user}:{pass}").as_bytes());
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {token}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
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
    let body = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, body)
}

#[test]
fn test_a2_1_user_cli_list_disable_enable_change_password_and_http_revocation() {
    use rexdb_server::{RexServer, ServerConfig};
    use rexdb_storage::{EngineConfig, RexEngine};
    use std::sync::Arc;

    let dir = std::env::temp_dir().join("rexdb_a2_1_user_cli_e2e");
    let _ = std::fs::remove_dir_all(&dir);

    // Setup role + users via CLI
    assert_eq!(run_user_in(&dir, &["create-role", "global_ro"]).status.code(), Some(0));
    assert_eq!(
        run_user_in(&dir, &["grant", "global_ro", "read", "global"])
            .status
            .code(),
        Some(0)
    );
    assert_eq!(
        run_user_in(&dir, &["create-user", "alice", "init-pass"])
            .status
            .code(),
        Some(0)
    );
    assert_eq!(
        run_user_in(&dir, &["grant-role", "alice", "global_ro"])
            .status
            .code(),
        Some(0)
    );
    assert_eq!(
        run_user_in(&dir, &["create-user", "bob", "bob-pass"])
            .status
            .code(),
        Some(0)
    );

    // 1. list-users: outputs username, roles, status; NEVER leaks password hash or salt
    let out = run_user_in(&dir, &["list-users"]);
    assert_eq!(out.status.code(), Some(0), "stderr={}", String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains(r#""username":"alice""#), "stdout={stdout}");
    assert!(stdout.contains(r#""roles":["global_ro"]"#), "stdout={stdout}");
    assert!(stdout.contains(r#""username":"bob""#), "stdout={stdout}");
    assert!(stdout.contains(r#""status":"enabled""#), "stdout={stdout}");
    assert!(!stdout.contains("pbkdf2"), "salt leaked in list-users: {stdout}");
    assert!(!stdout.contains("password_hash"), "hash field leaked in list-users: {stdout}");
    assert!(!stdout.contains("salt"), "salt field leaked in list-users: {stdout}");
    assert!(!stdout.contains("init-pass"), "plaintext password leaked: {stdout}");

    // 2. Error exit codes: missing user -> 1; empty password -> 2
    assert_eq!(
        run_user_in(&dir, &["disable-user", "--username", "nobody"]).status.code(),
        Some(1)
    );
    assert_eq!(
        run_user_in(&dir, &["enable-user", "--username", "nobody"]).status.code(),
        Some(1)
    );
    assert_eq!(
        run_user_in(
            &dir,
            &["change-password", "--username", "nobody", "--password", "newpw"]
        )
        .status
        .code(),
        Some(1)
    );
    assert_eq!(
        run_user_in(
            &dir,
            &["change-password", "--username", "alice", "--password", ""]
        )
        .status
        .code(),
        Some(2)
    );

    // 3. Start live HTTP server with --auth, warm verified_cache for alice, then revoke via CLI!
    let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
    let auth = Arc::new(AuthStore::open(&dir).unwrap());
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

    // First request succeeds and warms verified_cache
    let (code, _) = send_http_basic(addr, "GET", "/api/v1/metrics", "alice", "init-pass");
    assert_eq!(code, 200);
    assert!(auth.verified_cache_contains("alice"));

    // Disable alice via CLI (idempotent second call also exits 0)
    let out = run_user_in(&dir, &["disable-user", "--username", "alice"]);
    assert_eq!(out.status.code(), Some(0), "stderr={}", String::from_utf8_lossy(&out.stderr));
    let out_idem = run_user_in(&dir, &["disable-user", "--username", "alice"]);
    assert_eq!(out_idem.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&out_idem.stdout).contains(r#""already_disabled":true"#));

    // Next HTTP request from alice MUST immediately fail (401) and verified_cache is evicted!
    let (code, body) = send_http_basic(addr, "GET", "/api/v1/metrics", "alice", "init-pass");
    assert_eq!(code, 401, "disabled user must not bypass via verified_cache: body={body}");
    assert!(!auth.verified_cache_contains("alice"));

    // list-users reflects disabled status
    let list_out = String::from_utf8_lossy(&run_user_in(&dir, &["list-users"]).stdout).into_owned();
    assert!(list_out.contains(r#""status":"disabled""#), "list={list_out}");

    // Enable alice via CLI -> HTTP succeeds again
    let out = run_user_in(&dir, &["enable-user", "--username", "alice"]);
    assert_eq!(out.status.code(), Some(0));
    let (code, _) = send_http_basic(addr, "GET", "/api/v1/metrics", "alice", "init-pass");
    assert_eq!(code, 200);
    assert!(auth.verified_cache_contains("alice"));

    // Change password via CLI -> old password immediately 401, new password 200
    let out = run_user_in(
        &dir,
        &[
            "change-password",
            "--username",
            "alice",
            "--password",
            "rotated-pass-2026",
        ],
    );
    assert_eq!(out.status.code(), Some(0), "stderr={}", String::from_utf8_lossy(&out.stderr));
    let (code_old, _) = send_http_basic(addr, "GET", "/api/v1/metrics", "alice", "init-pass");
    assert_eq!(code_old, 401, "old password must fail after change-password");
    let (code_new, _) = send_http_basic(addr, "GET", "/api/v1/metrics", "alice", "rotated-pass-2026");
    assert_eq!(code_new, 200, "new password must succeed after change-password");

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
