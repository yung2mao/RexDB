use std::env;
use std::path::{Path, PathBuf};
use std::process;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use rexdb_common::TrackingAllocator;
use rexdb_schema::{AclRule, AclScope, AuthStore, Privilege};
use rexdb_server::config::load_config_file;
use rexdb_server::{RexServer, ServerConfig};
use rexdb_storage::{EngineConfig, RexEngine};

#[global_allocator]
static ALLOC: TrackingAllocator = TrackingAllocator;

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

fn run_user_cli(args: &[String]) {
    let mut data_dir = PathBuf::from("./rexdb_data");
    let mut pos: Vec<&str> = Vec::new();
    let mut i = 2;
    while i < args.len() {
        if args[i] == "--data-dir" && i + 1 < args.len() {
            data_dir = PathBuf::from(&args[i + 1]);
            i += 2;
        } else {
            pos.push(args[i].as_str());
            i += 1;
        }
    }

    let auth = match AuthStore::open(&data_dir) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("Failed to open AuthStore at {}: {e}", data_dir.display());
            process::exit(1);
        }
    };

    let res: Result<String, String> = match pos.as_slice() {
        ["create-user", user, pass] => auth
            .create_user(*user, *pass)
            .map(|_| format!(r#"{{"status":"ok","action":"create-user","user":"{user}"}}"#))
            .map_err(|e| e.to_string()),
        ["create-role", role] => auth
            .create_role(*role)
            .map(|_| format!(r#"{{"status":"ok","action":"create-role","role":"{role}"}}"#))
            .map_err(|e| e.to_string()),
        ["grant-role", user, role] => auth
            .grant_role(user, role)
            .map(|_| {
                format!(
                    r#"{{"status":"ok","action":"grant-role","user":"{user}","role":"{role}"}}"#
                )
            })
            .map_err(|e| e.to_string()),
        ["grant", role, priv_str, scope_str] => {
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
                        r#"{{"status":"ok","action":"grant","role":"{role}","privilege":"{priv_str}","scope":"{scope_str}"}}"#
                    )
                })
                .map_err(|e| e.to_string())
        }
        _ => Err(
            "Usage: rexdb-server user [--data-dir <dir>] <create-user <u p> | create-role <r> | grant-role <u r> | grant <r> <read|write|delete|admin> <global|path:...|table:...|tag:tbl:k=v>>"
                .to_string(),
        ),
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
    match args.get(1).map(|s| s.as_str()) {
        Some("repair") => {
            let mut data_dir = PathBuf::from("./rexdb_data");
            let mut i = 2;
            while i < args.len() {
                if args[i] == "--data-dir" && i + 1 < args.len() {
                    data_dir = PathBuf::from(&args[i + 1]);
                    i += 2;
                } else {
                    i += 1;
                }
            }
            run_repair(&data_dir);
            return;
        }
        Some("user") => {
            run_user_cli(&args);
            return;
        }
        _ => {}
    }

    // First pass: check for --config <path>
    let mut config_path: Option<PathBuf> = None;
    let mut i = 1;
    while i < args.len() {
        if args[i] == "--config" && i + 1 < args.len() {
            config_path = Some(PathBuf::from(&args[i + 1]));
            i += 2;
        } else {
            i += 1;
        }
    }

    let file_cfg = match config_path {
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

    let mut data_dir = file_cfg
        .data_dir
        .unwrap_or_else(|| PathBuf::from("./rexdb_data"));
    let mut bind_addr = file_cfg
        .bind
        .unwrap_or_else(|| "127.0.0.1:6667".to_string());
    let mut max_memory_mb: usize = file_cfg.max_memory_mb.unwrap_or(256);
    let mut auth_enabled = file_cfg.auth.unwrap_or(false);
    let mut console_enabled = file_cfg.console.or(env_console).unwrap_or(false);
    let mut max_rps_per_tenant: Option<u32> = file_cfg.max_rps_per_tenant;
    let mut compact_interval_secs: u64 = file_cfg.compact_interval_secs.unwrap_or(60);
    let mut ttl_reclaim_interval_secs: u64 = file_cfg.ttl_reclaim_interval_secs.unwrap_or(0);
    let mut global_ttl_ms: Option<i64> = file_cfg.global_ttl_ms;

    // Second pass: CLI flags override config file and env vars
    i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--config" if i + 1 < args.len() => i += 2,
            "--data-dir" if i + 1 < args.len() => {
                data_dir = PathBuf::from(&args[i + 1]);
                i += 2;
            }
            "--bind" if i + 1 < args.len() => {
                bind_addr = args[i + 1].clone();
                i += 2;
            }
            "--max-memory-mb" if i + 1 < args.len() => {
                max_memory_mb = args[i + 1].parse().unwrap_or(max_memory_mb);
                i += 2;
            }
            "--max-rps-per-tenant" if i + 1 < args.len() => {
                max_rps_per_tenant = args[i + 1].parse().ok();
                i += 2;
            }
            "--compact-interval-secs" if i + 1 < args.len() => {
                compact_interval_secs = args[i + 1].parse().unwrap_or(compact_interval_secs);
                i += 2;
            }
            "--ttl-reclaim-interval-secs" if i + 1 < args.len() => {
                ttl_reclaim_interval_secs =
                    args[i + 1].parse().unwrap_or(ttl_reclaim_interval_secs);
                i += 2;
            }
            "--global-ttl-ms" if i + 1 < args.len() => {
                global_ttl_ms = args[i + 1].parse().ok();
                i += 2;
            }
            "--auth" => {
                auth_enabled = true;
                i += 1;
            }
            "--console" => {
                console_enabled = true;
                i += 1;
            }
            "--no-console" => {
                console_enabled = false;
                i += 1;
            }
            _ => i += 1,
        }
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
    let handle = RexServer::new(engine, auth, server_cfg)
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

    loop {
        thread::sleep(Duration::from_secs(60));
    }
}
