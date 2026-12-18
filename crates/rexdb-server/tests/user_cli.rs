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
