use std::env;
use std::path::{Path, PathBuf};
use std::process;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
#[cfg(unix)]
use std::time::Instant;

use rexdb_common::TrackingAllocator;
use rexdb_schema::{AclRule, AclScope, AuthStore, Privilege};
use rexdb_server::cli::{self, CliCommand, UserAction};
use rexdb_server::config::load_config_file;
use rexdb_server::http::json_escape;
use rexdb_server::{RexServer, ServerConfig};
use rexdb_storage::{EngineConfig, RexEngine};

#[global_allocator]
static ALLOC: TrackingAllocator = TrackingAllocator;

/// POSIX signal handling for graceful shutdown (H1). Unix only; the handlers
/// only flip atomic flags — everything else happens on the main thread.
#[cfg(unix)]
mod signals {
    use std::sync::atomic::{AtomicBool, Ordering};

    const SIGINT: i32 = 2;
    const SIGTERM: i32 = 15;

    static SHUTDOWN_REQUESTED: AtomicBool = AtomicBool::new(false);
    static SECOND_SIGNAL: AtomicBool = AtomicBool::new(false);

    extern "C" {
        fn signal(signum: i32, handler: extern "C" fn(i32)) -> usize;
    }

    extern "C" fn on_signal(_signum: i32) {
        // Async-signal-safe: atomics only, no allocation, no I/O.
        if SHUTDOWN_REQUESTED.swap(true, Ordering::SeqCst) {
            SECOND_SIGNAL.store(true, Ordering::SeqCst);
        }
    }

    pub fn install() {
        unsafe {
            signal(SIGTERM, on_signal);
            signal(SIGINT, on_signal);
        }
    }

    pub fn shutdown_requested() -> bool {
        SHUTDOWN_REQUESTED.load(Ordering::SeqCst)
    }

    pub fn second_signal_received() -> bool {
        SECOND_SIGNAL.load(Ordering::SeqCst)
    }
}

fn run_repair(data_dir: &Path) {
    let engine = match RexEngine::open(data_dir, EngineConfig::default()) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("Repair failed while opening RexEngine: {e}");
            process::exit(1);
        }
    };
    if let Err(e) = AuthStore::open(data_dir) {
        eprintln!("Repair failed while verifying AuthStore (auth.wal): {e}");
        process::exit(1);
    }
    let report = match engine.verify_all_files() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("Repair failed during .rxf verification: {e}");
            process::exit(1);
        }
    };

    let status = if report.corrupted_files.is_empty() {
        "ok"
    } else {
        "corrupted"
    };
    println!(
        r#"{{"status":"{}","data_dir":"{}","total_rxf_files":{},"ok_rxf_files":{},"corrupted_rxf_files":{}}}"#,
        status,
        data_dir.display(),
        report.total_files,
        report.ok_files,
        report.corrupted_files.len()
    );
    for (path, err) in &report.corrupted_files {
        eprintln!("CORRUPTED {path}: {err}");
    }
    if !report.corrupted_files.is_empty() {
        process::exit(1);
    }
}

fn run_restore(backup_dir: &Path, data_dir: &Path) {
    match rexdb_storage::restore_backup(backup_dir, data_dir) {
        Ok(rep) => {
            println!(
                r#"{{"status":"ok","backup_dir":"{}","data_dir":"{}","files_restored":{},"total_bytes":{}}}"#,
                json_escape(&rep.backup_dir),
                json_escape(&rep.data_dir),
                rep.files_restored,
                rep.total_bytes
            );
        }
        Err(e) => {
            eprintln!("Restore failed: {e}");
            process::exit(1);
        }
    }
}

fn parse_privilege(s: &str) -> Result<Privilege, String> {
    match s.to_ascii_lowercase().as_str() {
        "read" => Ok(Privilege::Read),
        "write" => Ok(Privilege::Write),
        "delete" => Ok(Privilege::Delete),
        "admin" => Ok(Privilege::Admin),
        _ => Err(format!("Unknown privilege '{s}' (expected read|write|delete|admin)")),
    }
}

fn parse_scope(s: &str) -> Result<AclScope, String> {
    if s.eq_ignore_ascii_case("global") || s == "*" {
        return Ok(AclScope::Global);
    }
    if let Some(prefix) = s.strip_prefix("path:") {
        return Ok(AclScope::PathPrefix(prefix.to_string()));
    }
    if let Some(tbl) = s.strip_prefix("table:") {
        return Ok(AclScope::Table(tbl.to_string()));
    }
    if let Some(rest) = s.strip_prefix("tag:") {
        if let Some((tbl, kv)) = rest.split_once(':') {
            if let Some((k, v)) = kv.split_once('=') {
                return Ok(AclScope::TenantTag {
                    table: tbl.to_string(),
                    tag_key: k.to_string(),
                    tag_val: v.to_string(),
                });
            }
        }
    }
    Err(format!(
        "Invalid scope '{s}' (expected global | path:<prefix> | table:<name> | tag:<table>:<key>=<val>)"
    ))
}

fn run_user_cli(data_dir: &Path, action: &UserAction) {
    // Reject empty password before touching the data directory (exit 2).
    if let UserAction::ChangePassword { password, .. } | UserAction::CreateUser { password, .. } =
        action
    {
        if password.is_empty() {
            eprintln!("rexdb-server: password cannot be empty");
            process::exit(2);
        }
    }

    let auth = match AuthStore::open(data_dir) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("Failed to open AuthStore at {}: {e}", data_dir.display());
            process::exit(1);
        }
    };

    let res: Result<String, String> = match action {
        UserAction::CreateUser { username, password } => {
            // H6: refuse to overwrite an existing user (spec stderr + exit 1).
            if auth.user_exists(username) {
                eprintln!("user already exists: {username}");
                process::exit(1);
            }
            auth.create_user(username.clone(), password)
                .map(|_| {
                    format!(
                        r#"{{"status":"ok","action":"create-user","user":"{}"}}"#,
                        json_escape(username)
                    )
                })
                .map_err(|e| e.to_string())
        }
        UserAction::CreateRole { role } => auth
            .create_role(role.clone())
            .map(|_| {
                format!(
                    r#"{{"status":"ok","action":"create-role","role":"{}"}}"#,
                    json_escape(role)
                )
            })
            .map_err(|e| e.to_string()),
        UserAction::GrantRole { username, role } => {
            // H6: a role for a missing user must fail loudly (spec stderr + exit 1).
            if !auth.user_exists(username) {
                eprintln!("user not found: {username}");
                process::exit(1);
            }
            auth.grant_role(username, role)
                .map(|_| {
                    format!(
                        r#"{{"status":"ok","action":"grant-role","user":"{}","role":"{}"}}"#,
                        json_escape(username),
                        json_escape(role)
                    )
                })
                .map_err(|e| e.to_string())
        }
        UserAction::Grant {
            role,
            privilege: priv_str,
            scope: scope_str,
        } => {
            let privilege = match parse_privilege(priv_str) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("{e}");
                    process::exit(1);
                }
            };
            let scope = match parse_scope(scope_str) {
                Ok(sc) => sc,
                Err(e) => {
                    eprintln!("{e}");
                    process::exit(1);
                }
            };
            auth.grant_rule(role, AclRule { scope, privilege })
                .map(|_| {
                    format!(
                        r#"{{"status":"ok","action":"grant","role":"{}","privilege":"{}","scope":"{}"}}"#,
                        json_escape(role),
                        json_escape(priv_str),
                        json_escape(scope_str)
                    )
                })
                .map_err(|e| e.to_string())
        }
        UserAction::ListUsers => {
            let users = auth.list_users();
            let items: Vec<String> = users
                .iter()
                .map(|u| {
                    let roles: Vec<String> = u
                        .roles
                        .iter()
                        .map(|r| format!(r#""{}""#, json_escape(r)))
                        .collect();
                    let status_str = if u.disabled { "disabled" } else { "enabled" };
                    format!(
                        r#"{{"username":"{}","roles":[{}],"disabled":{},"status":"{}"}}"#,
                        json_escape(&u.username),
                        roles.join(","),
                        u.disabled,
                        status_str
                    )
                })
                .collect();
            Ok(format!(
                r#"{{"status":"ok","action":"list-users","users":[{}]}}"#,
                items.join(",")
            ))
        }
        UserAction::DisableUser { username } => {
            let Some(summary) = auth.get_user_summary(username) else {
                eprintln!("user not found: {username}");
                process::exit(1);
            };
            if summary.disabled {
                Ok(format!(
                    r#"{{"status":"ok","action":"disable-user","user":"{}","disabled":true,"already_disabled":true}}"#,
                    json_escape(username)
                ))
            } else {
                auth.set_user_disabled(username, true)
                    .map(|_| {
                        format!(
                            r#"{{"status":"ok","action":"disable-user","user":"{}","disabled":true,"already_disabled":false}}"#,
                            json_escape(username)
                        )
                    })
                    .map_err(|e| e.to_string())
            }
        }
        UserAction::EnableUser { username } => {
            let Some(summary) = auth.get_user_summary(username) else {
                eprintln!("user not found: {username}");
                process::exit(1);
            };
            if !summary.disabled {
                Ok(format!(
                    r#"{{"status":"ok","action":"enable-user","user":"{}","disabled":false,"already_enabled":true}}"#,
                    json_escape(username)
                ))
            } else {
                auth.set_user_disabled(username, false)
                    .map(|_| {
                        format!(
                            r#"{{"status":"ok","action":"enable-user","user":"{}","disabled":false,"already_enabled":false}}"#,
                            json_escape(username)
                        )
                    })
                    .map_err(|e| e.to_string())
            }
        }
        UserAction::ChangePassword { username, password } => {
            if !auth.user_exists(username) {
                eprintln!("user not found: {username}");
                process::exit(1);
            }
            auth.change_password(username, password)
                .map(|_| {
                    format!(
                        r#"{{"status":"ok","action":"change-password","user":"{}"}}"#,
                        json_escape(username)
                    )
                })
                .map_err(|e| e.to_string())
        }
    };

    match res {
        Ok(json) => println!("{json}"),
        Err(e) => {
            eprintln!("Error: {e}");
            process::exit(1);
        }
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let command = match cli::parse_cli(&args) {
        Ok(c) => c,
        Err(msg) => {
            eprintln!("rexdb-server: {msg}");
            process::exit(2);
        }
    };
    let server_args = match command {
        CliCommand::Help => {
            print!("{}", cli::HELP_TEXT);
            return;
        }
        CliCommand::Version => {
            println!("rexdb-server {}", env!("CARGO_PKG_VERSION"));
            return;
        }
        CliCommand::Repair { data_dir } => {
            run_repair(&data_dir);
            return;
        }
        CliCommand::Restore {
            backup_dir,
            data_dir,
        } => {
            run_restore(&backup_dir, &data_dir);
            return;
        }
        CliCommand::User { data_dir, action } => {
            run_user_cli(&data_dir, &action);
            return;
        }
        CliCommand::Serve(a) => a,
    };

    let file_cfg = match server_args.config_path {
        Some(ref p) => match load_config_file(p) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("Failed to load config '{}': {e}", p.display());
                process::exit(1);
            }
        },
        None => Default::default(),
    };

    let env_console = env::var("REXDB_CONSOLE")
        .ok()
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"));

    // CLI flags override the config file, which overrides built-in defaults.
    let data_dir = server_args
        .data_dir
        .or_else(|| file_cfg.data_dir.clone())
        .unwrap_or_else(|| PathBuf::from("./rexdb_data"));
    let bind_addr = server_args
        .bind
        .or(file_cfg.bind)
        .unwrap_or_else(|| "127.0.0.1:6655".to_string());
    let max_memory_mb: usize = server_args
        .max_memory_mb
        .or(file_cfg.max_memory_mb)
        .unwrap_or(256);
    let auth_enabled = server_args.auth || file_cfg.auth.unwrap_or(false);
    let console_enabled = server_args
        .console
        .or(file_cfg.console)
        .or(env_console)
        .unwrap_or(false);
    let max_rps_per_tenant: Option<u32> = server_args
        .max_rps_per_tenant
        .or(file_cfg.max_rps_per_tenant);
    let compact_interval_secs: u64 = server_args
        .compact_interval_secs
        .or(file_cfg.compact_interval_secs)
        .unwrap_or(60);
    let ttl_reclaim_interval_secs: u64 = server_args
        .ttl_reclaim_interval_secs
        .or(file_cfg.ttl_reclaim_interval_secs)
        .unwrap_or(0);
    let global_ttl_ms: Option<i64> = server_args.global_ttl_ms.or(file_cfg.global_ttl_ms);

    if let Err(msg) = cli::validate_bind_addr(&bind_addr) {
        eprintln!("rexdb-server: {msg}");
        process::exit(2);
    }
    if let Err(msg) = cli::validate_rate_limit(max_rps_per_tenant) {
        eprintln!("rexdb-server: {msg}");
        process::exit(2);
    }

    let engine_cfg = EngineConfig {
        max_memory_bytes: max_memory_mb * 1024 * 1024,
        ..Default::default()
    };
    let engine = Arc::new(RexEngine::open(&data_dir, engine_cfg).expect("Failed to open RexEngine"));
    if let Some(ttl) = global_ttl_ms {
        engine.set_global_ttl(Some(ttl));
    }
    let auth = Arc::new(AuthStore::open(&data_dir).expect("Failed to open AuthStore"));

    let server_cfg = ServerConfig {
        bind_addr: bind_addr.clone(),
        auth_enabled,
        max_requests_per_sec_per_tenant: max_rps_per_tenant,
        console_enabled,
        compact_interval_secs: (compact_interval_secs > 0).then_some(compact_interval_secs),
        ttl_reclaim_interval_secs: (ttl_reclaim_interval_secs > 0)
            .then_some(ttl_reclaim_interval_secs),
        ..Default::default()
    };
    let handle = RexServer::new(Arc::clone(&engine), Arc::clone(&auth), server_cfg)
        .spawn()
        .expect("Failed to bind RexServer");

    println!(
        "RexDB server listening on http://{} (data_dir={}, max_memory={}MB, auth={}, console={}, compact_interval={}s, ttl_interval={}s, max_rps_per_tenant={:?})",
        handle.addr(),
        data_dir.display(),
        max_memory_mb,
        auth_enabled,
        console_enabled,
        compact_interval_secs,
        ttl_reclaim_interval_secs,
        max_rps_per_tenant
    );

    // Graceful shutdown (H1, unix only): SIGTERM/SIGINT stop the listener,
    // drain in-flight requests for at most 8 seconds, then run the regular
    // ServerHandle::shutdown() + engine Drop path and exit with code 0.
    // A second signal during the grace period exits immediately.
    #[cfg(unix)]
    {
        const SHUTDOWN_GRACE: Duration = Duration::from_secs(8);
        signals::install();
        let mut grace_deadline: Option<Instant> = None;
        loop {
            thread::sleep(Duration::from_millis(100));
            if signals::shutdown_requested() {
                if grace_deadline.is_none() {
                    eprintln!(
                        "rexdb-server: shutdown signal received, closing listener and draining in-flight requests (grace {SHUTDOWN_GRACE:?})"
                    );
                    handle.begin_shutdown();
                    grace_deadline = Some(Instant::now() + SHUTDOWN_GRACE);
                } else if signals::second_signal_received() {
                    eprintln!("rexdb-server: second shutdown signal, exiting immediately");
                    break;
                }
            }
            if let Some(deadline) = grace_deadline {
                let active = handle.active_connections();
                if active == 0 {
                    break;
                }
                if Instant::now() >= deadline {
                    eprintln!(
                        "rexdb-server: grace period elapsed with {active} request(s) unfinished, exiting"
                    );
                    break;
                }
            }
        }
        handle.shutdown();
        // Explicitly drop the engine so RexEngine::drop finishes its
        // flush/close sequence before the process exits with code 0.
        drop(auth);
        drop(engine);
    }

    #[cfg(not(unix))]
    loop {
        thread::sleep(Duration::from_secs(60));
    }
}
