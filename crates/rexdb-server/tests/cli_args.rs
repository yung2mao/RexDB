//! H2 / H4 acceptance: bad CLI arguments must exit 2 with a `rexdb-server:`
//! stderr line and must not touch the data directory; `--help` / `--version`
//! exit 0; `max_rps_per_tenant = 0` is rejected from both CLI and config file.

use std::process::Command;

const SERVER_BIN: &str = env!("CARGO_BIN_EXE_rexdb-server");

fn run(args: &[&str]) -> (i32, String, String) {
    let out = Command::new(SERVER_BIN).args(args).output().unwrap();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn test_h2_help_and_version_exit_zero() {
    let (code, out, err) = run(&["--help"]);
    assert_eq!(code, 0, "out={out} err={err}");
    assert!(out.contains("--bind"), "help={out}");
    assert!(out.contains("127.0.0.1:6655"), "help={out}");
    assert!(out.contains("--max-rps-per-tenant"), "help={out}");
    assert!(err.is_empty(), "err={err}");

    let (code, out, err) = run(&["--version"]);
    assert_eq!(code, 0, "out={out} err={err}");
    assert!(out.contains("rexdb-server"), "version={out}");
    assert!(out.contains(env!("CARGO_PKG_VERSION")), "version={out}");
    assert!(err.is_empty(), "err={err}");
}

#[test]
fn test_h2_bad_args_exit_2_without_touching_data_dir() {
    let dir = std::env::temp_dir().join("rexdb_h2_bad_args");
    let _ = std::fs::remove_dir_all(&dir);
    let dir_str = dir.to_str().unwrap().to_string();

    let cases: Vec<Vec<String>> = [
        vec!["--bogus"],
        vec!["--bind=127.0.0.1:6655"],
        vec!["--data-dir"],
        vec!["--max-memory-mb", "abc"],
        vec!["--max-memory-mb", "-5"],
        vec!["--max-rps-per-tenant", "99999999999"],
        vec!["frobnicate"],
        vec!["repair", "--bogus"],
        vec!["--bind", "not a valid address", "--data-dir", &dir_str],
    ]
    .iter()
    .map(|c| c.iter().map(|s| s.to_string()).collect())
    .collect();

    for args in &cases {
        let borrowed: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
        let (code, out, err) = run(&borrowed);
        assert_eq!(code, 2, "args={borrowed:?} out={out} err={err}");
        assert!(
            err.starts_with("rexdb-server: "),
            "args={borrowed:?} err={err}"
        );
    }
    assert!(!dir.exists(), "bad arguments must not create the data dir");
}

#[test]
fn test_h4_zero_rate_limit_exit_2_from_cli_and_config() {
    let dir = std::env::temp_dir().join("rexdb_h4_zero_rps");
    let _ = std::fs::remove_dir_all(&dir);
    let dir_str = dir.to_str().unwrap().to_string();

    // Via CLI flag
    let (code, _, err) = run(&["--max-rps-per-tenant", "0", "--data-dir", &dir_str]);
    assert_eq!(code, 2, "err={err}");
    assert_eq!(
        err.trim(),
        "rexdb-server: max_rps_per_tenant must be > 0; unset it to disable rate limiting",
        "stderr must carry the exact H4 message"
    );

    // Via config file
    let cfg_path = dir.with_extension("conf");
    std::fs::write(&cfg_path, "max_rps_per_tenant = 0\n").unwrap();
    let (code, _, err) = run(&["--config", cfg_path.to_str().unwrap()]);
    assert_eq!(code, 2, "err={err}");
    assert!(err.contains("max_rps_per_tenant must be > 0"), "err={err}");

    // Non-numeric values are parse errors with the same exit code.
    let (code, _, err) = run(&["--max-rps-per-tenant", "0.5", "--data-dir", &dir_str]);
    assert_eq!(code, 2, "err={err}");
    assert!(!dir.exists(), "rejections must happen before opening the data dir");
}
