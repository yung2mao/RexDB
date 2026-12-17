use std::env;
use std::path::{Path, PathBuf};
use std::process;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use rexdb_common::TrackingAllocator;
use rexdb_schema::AuthStore;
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

fn main() {
    let args: Vec<String> = env::args().collect();
    let is_repair = args.get(1).map(|s| s.as_str()) == Some("repair");

    let mut data_dir = PathBuf::from("./rexdb_data");
    let mut bind_addr = "127.0.0.1:6667".to_string();
    let mut max_memory_mb: usize = 256;
    let mut auth_enabled = false;
    let mut max_rps_per_tenant: Option<u32> = None;
    let mut console_enabled = env::var("REXDB_CONSOLE")
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false);

    let mut i = if is_repair { 2 } else { 1 };
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" if i + 1 < args.len() => {
                data_dir = PathBuf::from(&args[i + 1]);
                i += 2;
            }
            "--bind" if i + 1 < args.len() => {
                bind_addr = args[i + 1].clone();
                i += 2;
            }
            "--max-memory-mb" if i + 1 < args.len() => {
                max_memory_mb = args[i + 1].parse().unwrap_or(256);
                i += 2;
            }
            "--max-rps-per-tenant" if i + 1 < args.len() => {
                max_rps_per_tenant = args[i + 1].parse().ok();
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

    if is_repair {
        run_repair(&data_dir);
        return;
    }

    let engine_cfg = EngineConfig {
        max_memory_bytes: max_memory_mb * 1024 * 1024,
        ..Default::default()
    };
    let engine = Arc::new(RexEngine::open(&data_dir, engine_cfg).expect("Failed to open RexEngine"));
    let auth = Arc::new(AuthStore::open(&data_dir).expect("Failed to open AuthStore"));

    let server_cfg = ServerConfig {
        bind_addr: bind_addr.clone(),
        auth_enabled,
        max_requests_per_sec_per_tenant: max_rps_per_tenant,
        console_enabled,
        ..Default::default()
    };
    let handle = RexServer::new(engine, auth, server_cfg)
        .spawn()
        .expect("Failed to bind RexServer");

    println!(
        "RexDB server listening on http://{} (data_dir={}, max_memory={}MB, auth={}, console={}, max_rps_per_tenant={:?})",
        handle.addr(),
        data_dir.display(),
        max_memory_mb,
        auth_enabled,
        console_enabled,
        max_rps_per_tenant
    );

    loop {
        thread::sleep(Duration::from_secs(60));
    }
}
