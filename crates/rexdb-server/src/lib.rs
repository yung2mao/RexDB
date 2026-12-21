pub mod cli;
pub mod config;
pub mod http;
pub mod ilp;
pub mod server;

pub use config::{load_config_file, parse_config_str, FileConfig};
pub use server::{RexServer, ServerConfig, ServerHandle};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::base64_encode;
    use rexdb_common::{ColumnSchema, DataType};
    use rexdb_file::ColumnData;
    use rexdb_schema::{AclRule, AclScope, AuthStore, Privilege};
    use rexdb_storage::{EngineConfig, RexEngine};
    use std::fs;
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpStream};
    use std::sync::{Arc, Barrier};
    use std::thread;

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
        let status_code = resp
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        let body_out = resp
            .split_once("\r\n\r\n")
            .map(|(_, b)| b.to_string())
            .unwrap_or_default();
        (status_code, body_out)
    }

    #[test]
    fn test_m4_server_http_ilp_write_and_sql_query() {
        let dir = std::env::temp_dir().join("rexdb_m4_server_ilp_sql");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                auth_enabled: false,
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        let (code, health) = send_http(addr, "GET", "/health", None, "");
        assert_eq!(code, 200);
        assert!(health.contains("\"status\":\"ok\""));

        let base: i64 = 1_765_814_400_000;
        let b15 = 900_000i64;
        let ilp = format!(
            "root.st01.inv01 power_kw=10.0,total_kwh=100.0 {}\nroot.st01.inv01 power_kw=30.0,total_kwh=125.0 {}\n",
            base + 5_000,
            base + 2 * b15 + 5_000
        );
        let (code, body) = send_http(addr, "POST", "/api/v1/write/ilp", None, &ilp);
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains("\"written_points\":2"));

        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/query",
            None,
            "SELECT LAST(power_kw) FROM root.st01.inv01",
        );
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains("\"value\":30"));

        let sql_curve = format!(
            "SELECT AVG(power_kw) FROM root.st01.inv01 WHERE time >= {} AND time <= {} GROUP BY TIME(15m) FILL(LINEAR)",
            base,
            base + 2 * b15 + 10_000
        );
        let (code, body) = send_http(addr, "POST", "/api/v1/query", None, &sql_curve);
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains("\"is_filled\":true"));
        assert!(body.contains("\"avg\":20"));

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m4_server_rbac_acl_enforcement() {
        let dir = std::env::temp_dir().join("rexdb_m4_server_rbac");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());

        auth.create_role("tenant_a").unwrap();
        auth.grant_rule(
            "tenant_a",
            AclRule {
                scope: AclScope::TenantTag {
                    table: "pv_plant".into(),
                    tag_key: "station".into(),
                    tag_val: "st01".into(),
                },
                privilege: Privilege::Write,
            },
        )
        .unwrap();
        auth.grant_rule(
            "tenant_a",
            AclRule {
                scope: AclScope::TenantTag {
                    table: "pv_plant".into(),
                    tag_key: "station".into(),
                    tag_val: "st01".into(),
                },
                privilege: Privilege::Read,
            },
        )
        .unwrap();
        auth.create_user("alice", "passA").unwrap();
        auth.grant_role("alice", "tenant_a").unwrap();

        auth.create_role("superadmin").unwrap();
        auth.grant_rule(
            "superadmin",
            AclRule {
                scope: AclScope::Global,
                privilege: Privilege::Admin,
            },
        )
        .unwrap();
        auth.create_user("root", "rootpass").unwrap();
        auth.grant_role("root", "superadmin").unwrap();

        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                auth_enabled: true,
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        let ts = 1_765_814_405_000i64;
        let line_st01 = format!("pv_plant,station=st01,inv=inv01 power_kw=55.5 {ts}\n");
        let line_st02 = format!("pv_plant,station=st02,inv=inv01 power_kw=66.6 {ts}\n");

        // Unauthenticated -> 401
        let (code, _) = send_http(addr, "POST", "/api/v1/write/ilp", None, &line_st01);
        assert_eq!(code, 401);

        // Tenant A writing to st01 -> 200
        let (code, _) = send_http(
            addr,
            "POST",
            "/api/v1/write/ilp",
            Some(("alice", "passA")),
            &line_st01,
        );
        assert_eq!(code, 200);

        // Tenant A writing to st02 -> 403 Forbidden
        let (code, _) = send_http(
            addr,
            "POST",
            "/api/v1/write/ilp",
            Some(("alice", "passA")),
            &line_st02,
        );
        assert_eq!(code, 403);

        // Tenant A querying st01 -> 200
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/query",
            Some(("alice", "passA")),
            "SELECT LAST(power_kw) FROM tbl::pv_plant/station=st01/inv=inv01",
        );
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains("55.5"));

        // Tenant A calling admin/compact -> 403
        let (code, _) = send_http(
            addr,
            "POST",
            "/api/v1/admin/compact",
            Some(("alice", "passA")),
            "",
        );
        assert_eq!(code, 403);

        // Root calling admin/compact -> 200
        let (code, _) = send_http(
            addr,
            "POST",
            "/api/v1/admin/compact",
            Some(("root", "rootpass")),
            "",
        );
        assert_eq!(code, 200);

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m4_server_concurrent_multiclient_ingestion() {
        let dir = std::env::temp_dir().join("rexdb_m4_server_concurrent");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                auth_enabled: false,
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        let num_clients = 8usize;
        let batches_per_client = 10usize;
        let barrier = Arc::new(Barrier::new(num_clients));
        let base: i64 = 1_765_814_400_000;

        let mut threads = Vec::new();
        for c in 0..num_clients {
            let bar = Arc::clone(&barrier);
            threads.push(thread::spawn(move || {
                for b in 0..batches_per_client {
                    let ts = base + (b as i64) * 5_000;
                    let payload = format!(
                        "root.st01.inv{c:02} power_kw={}.0,total_kwh={}.0 {ts}\n",
                        c + 1,
                        100 + b
                    );
                    bar.wait();
                    let (code, body) = send_http(addr, "POST", "/api/v1/write/ilp", None, &payload);
                    assert_eq!(code, 200, "client {c} batch {b} failed: {body}");
                }
            }));
        }

        for t in threads {
            t.join().unwrap();
        }

        let stats = engine.wal_stats();
        assert_eq!(stats.total_batches, (num_clients * batches_per_client) as u64);
        println!(
            "M4 Server concurrent ILP: {} HTTP batches in {} WAL fsyncs ({:.2}x coalescing)",
            stats.total_batches,
            stats.total_fsyncs,
            stats.total_batches as f64 / stats.total_fsyncs.max(1) as f64
        );
        assert!(stats.total_fsyncs < stats.total_batches);

        for c in 0..num_clients {
            let sql = format!("SELECT LAST(power_kw) FROM root.st01.inv{c:02}");
            let (code, body) = send_http(addr, "POST", "/api/v1/query", None, &sql);
            assert_eq!(code, 200);
            assert!(body.contains(&format!("\"value\":{}", c + 1)));
        }

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_tenant_rate_limiter_deterministic_windows() {
        use crate::server::TenantRateLimiter;
        use std::time::{Duration, Instant};

        let limiter = TenantRateLimiter::with_window(2, Duration::from_secs(1));
        let t0 = Instant::now();

        // Alice consumes 2/2 quota inside the initial 1s window
        assert!(limiter.check_and_record_at("alice", t0));
        assert!(limiter.check_and_record_at("alice", t0 + Duration::from_millis(100)));
        // 3rd request within window is rejected, including right before boundary (999ms)
        assert!(!limiter.check_and_record_at("alice", t0 + Duration::from_millis(200)));
        assert!(!limiter.check_and_record_at("alice", t0 + Duration::from_millis(999)));

        // Bob has an independent quota inside the same window
        assert!(limiter.check_and_record_at("bob", t0 + Duration::from_millis(200)));
        assert!(limiter.check_and_record_at("bob", t0 + Duration::from_millis(300)));
        assert!(!limiter.check_and_record_at("bob", t0 + Duration::from_millis(400)));

        // Once the window elapses (>= 1000ms), Alice's quota resets cleanly
        let t1 = t0 + Duration::from_secs(1);
        assert!(limiter.check_and_record_at("alice", t1));
        assert!(limiter.check_and_record_at("alice", t1 + Duration::from_millis(50)));
        assert!(!limiter.check_and_record_at("alice", t1 + Duration::from_millis(100)));
    }

    #[test]
    fn test_m4_server_tenant_rate_limiting() {
        use std::time::Duration;

        let dir = std::env::temp_dir().join("rexdb_m4_server_ratelimit");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        auth.create_role("rw").unwrap();
        auth.grant_rule(
            "rw",
            AclRule {
                scope: AclScope::Global,
                privilege: Privilege::Write,
            },
        )
        .unwrap();
        auth.create_user("alice", "passA").unwrap();
        auth.grant_role("alice", "rw").unwrap();
        auth.create_user("bob", "passB").unwrap();
        auth.grant_role("bob", "rw").unwrap();

        // Pre-warm PBKDF2-HMAC-SHA256 verification cache so cold auth never skews window timing on slow VMs.
        auth.authenticate("alice", "passA").unwrap();
        auth.authenticate("bob", "passB").unwrap();

        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                auth_enabled: true,
                max_requests_per_sec_per_tenant: Some(2),
                rate_limit_window: Duration::from_secs(10),
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        let ts = 1_765_814_405_000i64;
        let line = format!("root.st01.inv01 power_kw=12.5 {ts}\n");

        // Alice's first 2 requests succeed, 3rd hits 429 Too Many Requests
        assert_eq!(
            send_http(addr, "POST", "/api/v1/write/ilp", Some(("alice", "passA")), &line).0,
            200
        );
        assert_eq!(
            send_http(addr, "POST", "/api/v1/write/ilp", Some(("alice", "passA")), &line).0,
            200
        );
        let (code, body) = send_http(addr, "POST", "/api/v1/write/ilp", Some(("alice", "passA")), &line);
        assert_eq!(code, 429, "body={body}");
        assert!(body.contains("rate limit"));

        // Bob has an independent quota and still succeeds
        assert_eq!(
            send_http(addr, "POST", "/api/v1/write/ilp", Some(("bob", "passB")), &line).0,
            200
        );

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m4_console_toggle_and_observability_apis() {
        let dir = std::env::temp_dir().join("rexdb_m4_console_toggle");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());

        // 1. Default config must have console_enabled == false and return 404 on GET /
        let default_cfg = ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            ..Default::default()
        };
        assert!(!default_cfg.console_enabled);
        let h_off = RexServer::new(Arc::clone(&engine), Arc::clone(&auth), default_cfg)
            .spawn()
            .unwrap();
        let (code, body) = send_http(h_off.addr(), "GET", "/", None, "");
        assert_eq!(code, 404, "default console should be disabled: {body}");
        assert!(body.contains("disabled"));
        h_off.shutdown();

        // 2. Explicitly enabling console serves HTML at GET / and exposes observability APIs
        let h_on = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                console_enabled: true,
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = h_on.addr();

        let (code, html) = send_http(addr, "GET", "/", None, "");
        assert_eq!(code, 200);
        assert!(html.contains("RexDB Console"));

        // Write a point and flush so schema & files APIs return live entries
        let ts = 1_765_814_405_000i64;
        let ilp = format!("root.st01.inv01 power_kw=42.5,total_kwh=100.0 {ts}\n");
        assert_eq!(send_http(addr, "POST", "/api/v1/write/ilp", None, &ilp).0, 200);
        assert_eq!(send_http(addr, "POST", "/api/v1/admin/flush", None, "").0, 200);

        let (code, metrics) = send_http(addr, "GET", "/api/v1/metrics", None, "");
        assert_eq!(code, 200, "metrics={metrics}");
        assert!(metrics.contains("\"write_buffer\""));
        assert!(metrics.contains("\"active_files\":1"));

        let (code, schema) = send_http(addr, "GET", "/api/v1/schema", None, "");
        assert_eq!(code, 200, "schema={schema}");
        assert!(schema.contains("root.st01.inv01"));

        let (code, files) = send_http(addr, "GET", "/api/v1/files", None, "");
        assert_eq!(code, 200, "files={files}");
        assert!(files.contains(".rxf"));

        let (code, verify) = send_http(addr, "POST", "/api/v1/admin/verify", None, "");
        assert_eq!(code, 200, "verify={verify}");
        assert!(verify.contains("\"status\":\"ok\""));
        assert!(verify.contains("\"ok_files\":1"));

        h_on.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m4_observability_apis_auth_enforcement() {
        let dir = std::env::temp_dir().join("rexdb_m4_obs_auth");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());

        // Tenant-scoped reader (alice): should be denied 403 on cluster-wide observability & admin
        auth.create_role("tenant_ro").unwrap();
        auth.grant_rule(
            "tenant_ro",
            AclRule {
                scope: AclScope::PathPrefix("root.st01".into()),
                privilege: Privilege::Read,
            },
        )
        .unwrap();
        auth.create_user("alice", "passA").unwrap();
        auth.grant_role("alice", "tenant_ro").unwrap();

        // Global reader (observer): 200 on metrics/schema/files, 403 on admin/verify & admin/ttl
        auth.create_role("global_ro").unwrap();
        auth.grant_rule(
            "global_ro",
            AclRule {
                scope: AclScope::Global,
                privilege: Privilege::Read,
            },
        )
        .unwrap();
        auth.create_user("observer", "obsPass").unwrap();
        auth.grant_role("observer", "global_ro").unwrap();

        // Superadmin (root): 200 on everything
        auth.create_role("superadmin").unwrap();
        auth.grant_rule(
            "superadmin",
            AclRule {
                scope: AclScope::Global,
                privilege: Privilege::Admin,
            },
        )
        .unwrap();
        auth.create_user("root", "rootPass").unwrap();
        auth.grant_role("root", "superadmin").unwrap();

        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                auth_enabled: true,
                console_enabled: true,
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        for (method, path) in [
            ("GET", "/api/v1/metrics"),
            ("GET", "/api/v1/schema"),
            ("GET", "/api/v1/files"),
            ("POST", "/api/v1/admin/verify"),
            ("POST", "/api/v1/admin/ttl"),
        ] {
            assert_eq!(send_http(addr, method, path, None, "").0, 401, "{path}");
            assert_eq!(
                send_http(addr, method, path, Some(("alice", "passA")), "").0,
                403,
                "tenant reader should be 403 on {path}"
            );
        }

        // Global reader can read observability endpoints, rejected on admin endpoints
        assert_eq!(
            send_http(addr, "GET", "/api/v1/metrics", Some(("observer", "obsPass")), "").0,
            200
        );
        assert_eq!(
            send_http(addr, "GET", "/api/v1/schema", Some(("observer", "obsPass")), "").0,
            200
        );
        assert_eq!(
            send_http(addr, "GET", "/api/v1/files", Some(("observer", "obsPass")), "").0,
            200
        );
        assert_eq!(
            send_http(addr, "POST", "/api/v1/admin/verify", Some(("observer", "obsPass")), "").0,
            403
        );
        assert_eq!(
            send_http(addr, "POST", "/api/v1/admin/ttl", Some(("observer", "obsPass")), "").0,
            403
        );

        // Admin succeeds on admin/verify and admin/ttl
        assert_eq!(
            send_http(addr, "POST", "/api/v1/admin/verify", Some(("root", "rootPass")), "").0,
            200
        );
        assert_eq!(
            send_http(
                addr,
                "POST",
                "/api/v1/admin/ttl",
                Some(("root", "rootPass")),
                "global_ttl_ms=86400000"
            )
            .0,
            200
        );

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m4_background_scheduler_and_admin_ttl_api() {
        let dir = std::env::temp_dir().join("rexdb_m4_bg_sched_ttl");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                compact_interval_secs: Some(1),
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        // Flush 2 separate files in the same partition; background scheduler must compact 2 -> 1
        let base_ts: i64 = 1_765_814_400_000;
        let p1 = format!("root.st01.inv01 power_kw=10.0 {}\n", base_ts + 1_000);
        let p2 = format!("root.st01.inv01 power_kw=20.0 {}\n", base_ts + 6_000);
        assert_eq!(send_http(addr, "POST", "/api/v1/write/ilp", None, &p1).0, 200);
        assert_eq!(send_http(addr, "POST", "/api/v1/admin/flush", None, "").0, 200);
        assert_eq!(send_http(addr, "POST", "/api/v1/write/ilp", None, &p2).0, 200);
        assert_eq!(send_http(addr, "POST", "/api/v1/admin/flush", None, "").0, 200);
        assert_eq!(engine.active_file_count(), 2);

        // Wait up to 3s for background 1s compaction scheduler to merge 2 -> 1
        for _ in 0..30 {
            if engine.active_file_count() == 1 {
                break;
            }
            thread::sleep(std::time::Duration::from_millis(100));
        }
        assert_eq!(engine.active_file_count(), 1);

        // Trigger TTL policy + immediate reclaim via HTTP admin/ttl
        let ttl_body = format!(
            "global_ttl_ms=60000\nreclaim=true\nnow_ms={}",
            base_ts + 3_600_000
        );
        let (code, body) = send_http(addr, "POST", "/api/v1/admin/ttl", None, &ttl_body);
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains("\"files_dropped\":1"), "body={body}");
        assert_eq!(engine.active_file_count(), 0);

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m4_config_file_parser() {
        let raw = r#"
            # Comment line
            data_dir = "/var/lib/rexdb"
            bind = 0.0.0.0:6655
            max_memory_mb = 128
            auth = true
            console = false
            max_rps_per_tenant = 50
            compact_interval_secs = 30
            ttl_reclaim_interval_secs = 300
            global_ttl_ms = 86400000
        "#;
        let cfg = parse_config_str(raw).unwrap();
        assert_eq!(cfg.bind.as_deref(), Some("0.0.0.0:6655"));
        assert_eq!(cfg.max_memory_mb, Some(128));
        assert_eq!(cfg.auth, Some(true));
        assert_eq!(cfg.console, Some(false));
        assert_eq!(cfg.max_rps_per_tenant, Some(50));
        assert_eq!(cfg.compact_interval_secs, Some(30));
        assert_eq!(cfg.ttl_reclaim_interval_secs, Some(300));
        assert_eq!(cfg.global_ttl_ms, Some(86_400_000));
        assert!(parse_config_str("unknown_key = 1").is_err());
    }

    #[test]
    fn test_h10_request_counters_per_route_category() {
        let dir = std::env::temp_dir().join("rexdb_h10_request_counters");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());

        // alice: write-only on root.st01 (so an admin call is a 403 and a
        // read query is a 403, both counted as non-failures).
        auth.create_role("st01_writer").unwrap();
        auth.grant_rule(
            "st01_writer",
            AclRule {
                scope: AclScope::PathPrefix("root.st01".into()),
                privilege: Privilege::Write,
            },
        )
        .unwrap();
        auth.create_user("alice", "passA").unwrap();
        auth.grant_role("alice", "st01_writer").unwrap();
        auth.create_role("superadmin").unwrap();
        auth.grant_rule(
            "superadmin",
            AclRule {
                scope: AclScope::Global,
                privilege: Privilege::Admin,
            },
        )
        .unwrap();
        auth.create_user("root", "rootpass").unwrap();
        auth.grant_role("root", "superadmin").unwrap();

        let handle = RexServer::new(
            engine,
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                auth_enabled: true,
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        let base: i64 = 1_765_814_400_000;

        // write_ilp: 200
        let ilp = format!("root.st01.inv01 power_kw=11.5 {}\n", base + 1_000);
        assert_eq!(
            send_http(addr, "POST", "/api/v1/write/ilp", Some(("alice", "passA")), &ilp).0,
            200
        );

        // query_last: 200
        let (code, _) = send_http(
            addr,
            "POST",
            "/api/v1/query",
            Some(("root", "rootpass")),
            "SELECT LAST(power_kw) FROM root.st01.inv01",
        );
        assert_eq!(code, 200);

        // query_rollup: 200
        let rollup = format!(
            "SELECT AVG(power_kw) FROM root.st01.inv01 WHERE time >= {base} AND time <= {} GROUP BY TIME(15m)",
            base + 3_600_000
        );
        let (code, _) = send_http(addr, "POST", "/api/v1/query", Some(("root", "rootpass")), &rollup);
        assert_eq!(code, 200);

        // query_range (INTEGRAL): 200
        let integral = format!(
            "SELECT INTEGRAL(power_kw) FROM root.st01.inv01 WHERE time >= {base} AND time <= {}",
            base + 3_600_000
        );
        let (code, _) = send_http(addr, "POST", "/api/v1/query", Some(("root", "rootpass")), &integral);
        assert_eq!(code, 200);

        // query_last again, this time a 403 (counts in total, not failed)
        let (code, _) = send_http(
            addr,
            "POST",
            "/api/v1/query",
            Some(("alice", "passA")),
            "SELECT LAST(power_kw) FROM root.st01.inv01",
        );
        assert_eq!(code, 403);

        // admin: 403 for the write-only tenant
        let (code, _) = send_http(addr, "POST", "/api/v1/admin/compact", Some(("alice", "passA")), "");
        assert_eq!(code, 403);

        // admin: 500 (unix only — flush fails after the data dir is removed;
        // on Windows open files block removal so this step is skipped there)
        #[cfg(unix)]
        {
            let data_dir = std::env::temp_dir().join("rexdb_h10_request_counters");
            std::fs::remove_dir_all(&data_dir).unwrap();
            let (code, _) = send_http(addr, "POST", "/api/v1/admin/flush", Some(("root", "rootpass")), "");
            assert_eq!(code, 500, "flush into a removed data dir must fail");
        }

        // other: /health 200
        assert_eq!(send_http(addr, "GET", "/health", None, "").0, 200);

        // metrics snapshot; the metrics request itself is not included
        // because its counter is recorded only after the body was rendered.
        let (code, metrics) = send_http(addr, "GET", "/api/v1/metrics", Some(("root", "rootpass")), "");
        assert_eq!(code, 200);

        // 4xx requests are totals-only; only the 5xx is a failure.
        let (total_obj, failed_obj) = if cfg!(unix) {
            (
                r#""requests_total":{"total":8,"write_ilp":1,"query_last":2,"query_rollup":1,"query_range":1,"query_other":0,"admin":2,"other":1}"#,
                r#""requests_failed_total":{"total":1,"write_ilp":0,"query_last":0,"query_rollup":0,"query_range":0,"query_other":0,"admin":1,"other":0}"#,
            )
        } else {
            (
                r#""requests_total":{"total":7,"write_ilp":1,"query_last":2,"query_rollup":1,"query_range":1,"query_other":0,"admin":1,"other":1}"#,
                r#""requests_failed_total":{"total":0,"write_ilp":0,"query_last":0,"query_rollup":0,"query_range":0,"query_other":0,"admin":0,"other":0}"#,
            )
        };
        assert!(
            metrics.contains(total_obj),
            "requests_total mismatch:\n{metrics}\nexpected to contain:\n{total_obj}"
        );
        assert!(
            metrics.contains(failed_obj),
            "requests_failed_total mismatch:\n{metrics}\nexpected to contain:\n{failed_obj}"
        );

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_h9_metrics_expose_background_compaction_telemetry() {
        let dir = std::env::temp_dir().join("rexdb_h9_compaction_metrics");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                compact_interval_secs: Some(1),
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        // Before the background thread ran, the metrics report "never".
        let (code, metrics) = send_http(addr, "GET", "/api/v1/metrics", None, "");
        assert_eq!(code, 200);
        assert!(metrics.contains(r#""compaction_last_status":"never""#), "metrics={metrics}");
        assert!(metrics.contains(r#""compaction_total":0"#), "metrics={metrics}");

        // Flush two files in the same partition; the 1s background scheduler
        // compacts them into one and the telemetry must reflect the attempt.
        let base_ts: i64 = 1_765_814_400_000;
        let p1 = format!("root.h9.dev power_kw=10.0 {}\n", base_ts + 1_000);
        let p2 = format!("root.h9.dev power_kw=20.0 {}\n", base_ts + 60_000);
        assert_eq!(send_http(addr, "POST", "/api/v1/write/ilp", None, &p1).0, 200);
        assert_eq!(send_http(addr, "POST", "/api/v1/admin/flush", None, "").0, 200);
        assert_eq!(send_http(addr, "POST", "/api/v1/write/ilp", None, &p2).0, 200);
        assert_eq!(send_http(addr, "POST", "/api/v1/admin/flush", None, "").0, 200);
        assert_eq!(engine.active_file_count(), 2);

        for _ in 0..50 {
            if engine.active_file_count() == 1 {
                break;
            }
            thread::sleep(std::time::Duration::from_millis(100));
        }
        assert_eq!(engine.active_file_count(), 1, "background compaction must merge 2 -> 1");

        let (code, metrics) = send_http(addr, "GET", "/api/v1/metrics", None, "");
        assert_eq!(code, 200);
        assert!(metrics.contains(r#""compaction_last_status":"ok""#), "metrics={metrics}");
        assert!(
            metrics.contains(r#""compaction_total":1"#) || metrics.contains(r#""compaction_total":2"#),
            "metrics={metrics}"
        );
        assert!(metrics.contains(r#""compaction_failed_total":0"#), "metrics={metrics}");

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_h7_curve_json_exposes_sum_first_last_and_timestamps() {
        let dir = std::env::temp_dir().join("rexdb_h7_curve_json");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        let base: i64 = 1_765_814_400_000;
        let b15 = 900_000i64;
        // Bucket 0: two points (10, 30) -> sum=40 first=10 last=30.
        // Bucket 1 left empty, then filled via FILL(LINEAR) -> new fields null.
        let ilp = format!(
            "root.h7.dev power_kw=10.0 {}\nroot.h7.dev power_kw=30.0 {}\n",
            base + 5_000,
            base + 2 * b15 + 5_000
        );
        let (code, body) = send_http(addr, "POST", "/api/v1/write/ilp", None, &ilp);
        assert_eq!(code, 200, "body={body}");

        // SUM over the range with linear fill: middle bucket is gap-filled.
        let sql = format!(
            "SELECT SUM(power_kw) FROM root.h7.dev WHERE time >= {} AND time <= {} GROUP BY TIME(15m) FILL(LINEAR)",
            base,
            base + 2 * b15 + 10_000
        );
        let (code, body) = send_http(addr, "POST", "/api/v1/query", None, &sql);
        assert_eq!(code, 200, "body={body}");

        // Real bucket carries the full aggregate set.
        let real_bucket = format!(
            r#"{{"bucket_ts":{},"count":1,"min":10,"max":10,"avg":10,"is_filled":false,"sum":10,"first":10,"last":10,"first_ts":{},"last_ts":{}}}"#,
            base,
            base + 5_000,
            base + 5_000
        );
        assert!(
            body.contains(&real_bucket),
            "real bucket JSON mismatch:\n{body}\nexpected to contain:\n{real_bucket}"
        );

        // Gap-filled buckets have no data points: new fields must be null.
        assert!(body.contains(r#""sum":null,"first":null,"last":null,"first_ts":null,"last_ts":null"#), "body={body}");

        // Existing LAST responses are untouched.
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/query",
            None,
            "SELECT LAST(power_kw) FROM root.h7.dev",
        );
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains(r#"{"type":"last","timestamp":"#), "body={body}");

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_h5_acl_target_not_truncated_at_backtick_whitespace() {
        let dir = std::env::temp_dir().join("rexdb_h5_acl_backtick");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        let dev = "root.plant01.`inv 01`";

        // Seed one point so an authorized query has something to return.
        let base: i64 = 1_765_814_400_000;
        let tpl = engine
            .register_template(
                "plant_tpl",
                vec![ColumnSchema::new(0, "power_kw", DataType::Float64)],
            )
            .unwrap();
        engine.register_device(1, tpl, dev).unwrap();
        engine
            .write_batch(dev, vec![base], vec![(0, ColumnData::Float64(vec![7.5]))])
            .unwrap();

        // Role granted on the *truncated* target must NOT authorize the full path.
        auth.create_role("truncated_reader").unwrap();
        auth.grant_rule(
            "truncated_reader",
            AclRule {
                scope: AclScope::PathPrefix("root.plant01.`inv".into()),
                privilege: Privilege::Read,
            },
        )
        .unwrap();
        auth.create_user("trunc", "truncpass").unwrap();
        auth.grant_role("trunc", "truncated_reader").unwrap();

        // Role granted on the full path (via plant prefix) authorizes it.
        auth.create_role("plant_reader").unwrap();
        auth.grant_rule(
            "plant_reader",
            AclRule {
                scope: AclScope::PathPrefix("root.plant01".into()),
                privilege: Privilege::Read,
            },
        )
        .unwrap();
        auth.create_user("full", "fullpass").unwrap();
        auth.grant_role("full", "plant_reader").unwrap();

        let handle = RexServer::new(
            engine,
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                auth_enabled: true,
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        let sql = format!("SELECT LAST(power_kw) FROM {dev}");

        // The truncated-scope user must get 403, not an accidental 200.
        let (code, body) = send_http(addr, "POST", "/api/v1/query", Some(("trunc", "truncpass")), &sql);
        assert_eq!(code, 403, "truncated-scope user must be denied: body={body}");

        // The user whose rule covers the complete target gets 200 and the data.
        let (code, body) = send_http(addr, "POST", "/api/v1/query", Some(("full", "fullpass")), &sql);
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains("7.5"), "body={body}");

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_h3_admin_ttl_param_validation() {
        let dir = std::env::temp_dir().join("rexdb_h3_ttl_validation");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();
        let ttl = || engine.ttl_policy_snapshot().global_ttl_ms;

        // Empty body and no query params -> 400 missing_ttl_params, nothing applied
        let (code, body) = send_http(addr, "POST", "/api/v1/admin/ttl", None, "");
        assert_eq!(code, 400, "body={body}");
        assert!(body.contains("missing_ttl_params"), "body={body}");
        assert_eq!(ttl(), None);

        // Non-numeric value -> invalid_ttl_param naming the parameter
        let (code, body) = send_http(addr, "POST", "/api/v1/admin/ttl", None, "global_ttl_ms=abc");
        assert_eq!(code, 400, "body={body}");
        assert!(body.contains(r#""error":"invalid_ttl_param""#), "body={body}");
        assert!(body.contains(r#""param":"global_ttl_ms""#), "body={body}");
        assert_eq!(ttl(), None);

        // Negative numeric values are invalid
        let (code, body) = send_http(addr, "POST", "/api/v1/admin/ttl", None, "table_ttl_ms=-5");
        assert_eq!(code, 400, "body={body}");
        assert!(body.contains(r#""param":"table_ttl_ms""#), "body={body}");

        // Partially valid + partially invalid -> rejected as a whole, no partial update
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/admin/ttl",
            None,
            "global_ttl_ms=60000\nreclaim=banana",
        );
        assert_eq!(code, 400, "body={body}");
        assert!(body.contains(r#""param":"reclaim""#), "body={body}");
        assert_eq!(ttl(), None, "rejected request must not change TTL");

        // Query string works on its own
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/admin/ttl?global_ttl_ms=11111",
            None,
            "",
        );
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains(r#""status":"ok""#) && body.contains(r#""updated":true"#));
        assert_eq!(ttl(), Some(11111));

        // Body wins when the same parameter appears in both
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/admin/ttl?global_ttl_ms=99999",
            None,
            "global_ttl_ms=22222",
        );
        assert_eq!(code, 200, "body={body}");
        assert_eq!(ttl(), Some(22222), "body parameter must override query");

        // Legal request keeps the documented response shape
        let (code, body) = send_http(addr, "POST", "/api/v1/admin/ttl", None, "reclaim=false");
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains(r#""status":"ok""#) && body.contains(r#""reclaimed":false"#));

        // 'none' still clears the global TTL (unchanged semantics)
        let (code, _) = send_http(addr, "POST", "/api/v1/admin/ttl", None, "global_ttl_ms=none");
        assert_eq!(code, 200);
        assert_eq!(ttl(), None);

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_write_rules_backtick_sparse_no_zero_pad_type_isolation_and_replace() {
        let dir = std::env::temp_dir().join("rexdb_write_rules_hardening");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        let base_ts: i64 = 1_765_814_400_000;
        let dev = "root.test01.`rt@1`";

        // 1. Backtick path + auto-inference (bare int -> Float64, quoted -> String, 10i -> Int64, true -> Boolean)
        //    + sparse fields (no 0-padding!)
        let batch1 = format!(
            "{dev} power_kw=10,status=\"init\",cnt=1i,online=true {}\n\
             {dev} power_kw=20.5,`temp@1`=36.5 {}\n\
             {dev} `temp@1`=37.0 {}\n",
            base_ts + 1_000,
            base_ts + 2_000,
            base_ts + 3_000
        );
        let (code, body) = send_http(addr, "POST", "/api/v1/write/ilp", None, &batch1);
        assert_eq!(code, 200, "batch1={body}");
        assert!(body.contains("\"written_points\":3"), "batch1={body}");
        assert!(body.contains("\"rejected\":[]"), "batch1={body}");

        // Verify inferred types: never Float32; bare numeric -> Float64, string -> String, explicit Int64/Boolean
        assert_eq!(
            engine.resolve_column_schema(dev, "power_kw").unwrap().data_type,
            rexdb_common::DataType::Float64
        );
        assert_eq!(
            engine.resolve_column_schema(dev, "status").unwrap().data_type,
            rexdb_common::DataType::String
        );
        assert_eq!(
            engine.resolve_column_schema(dev, "cnt").unwrap().data_type,
            rexdb_common::DataType::Int64
        );
        assert_eq!(
            engine.resolve_column_schema(dev, "online").unwrap().data_type,
            rexdb_common::DataType::Boolean
        );
        assert_eq!(
            engine.resolve_column_schema(dev, "`temp@1`").unwrap().data_type,
            rexdb_common::DataType::Float64
        );

        // Flush + second sparse write + flush + compact: verify ZERO 0-padding across MemTable, Flush, and Compaction!
        assert_eq!(send_http(addr, "POST", "/api/v1/admin/flush", None, "").0, 200);

        // 2. Partial-success isolation on type mismatch + invalid unescaped path + dynamic column append
        let batch2 = format!(
            "root.test01.rt@1 power_kw=99.0 {}\n\
             {dev} power_kw=\"wrong_type\",`temp@1`=38.0,note=\"ok\" {}\n\
             {dev} power_kw=30.0,`temp@1`=39.0 {}\n",
            base_ts + 4_000,
            base_ts + 4_000,
            base_ts + 5_000
        );
        let (code, body) = send_http(addr, "POST", "/api/v1/write/ilp", None, &batch2);
        assert_eq!(code, 200, "batch2={body}");
        assert!(body.contains("\"written_points\":2"), "batch2={body}");
        assert!(body.contains("Type mismatch"), "batch2={body}");
        assert!(body.contains("Invalid unescaped identifier"), "batch2={body}");

        assert_eq!(send_http(addr, "POST", "/api/v1/admin/flush", None, "").0, 200);
        assert_eq!(send_http(addr, "POST", "/api/v1/admin/compact", None, "").0, 200);

        // Verify exact timestamps & values with ZERO 0-padding:
        // power_kw should ONLY have ts+1s (10.0), ts+2s (20.5), ts+5s (30.0) — NOT ts+3s or ts+4s!
        let p_id = engine.resolve_column_id(dev, "power_kw").unwrap();
        let (p_ts, p_col) = engine
            .query_range(dev, p_id, base_ts, base_ts + 10_000)
            .unwrap();
        assert_eq!(p_ts, vec![base_ts + 1_000, base_ts + 2_000, base_ts + 5_000]);
        assert_eq!(p_col, rexdb_file::ColumnData::Float64(vec![10.0, 20.5, 30.0]));

        // `temp@1` should ONLY have ts+2s, ts+3s, ts+4s, ts+5s — NOT ts+1s!
        let t_id = engine.resolve_column_id(dev, "`temp@1`").unwrap();
        let (t_ts, t_col) = engine
            .query_range(dev, t_id, base_ts, base_ts + 10_000)
            .unwrap();
        assert_eq!(
            t_ts,
            vec![
                base_ts + 2_000,
                base_ts + 3_000,
                base_ts + 4_000,
                base_ts + 5_000
            ]
        );
        assert_eq!(
            t_col,
            rexdb_file::ColumnData::Float64(vec![36.5, 37.0, 38.0, 39.0])
        );

        // Dynamically appended `note` column should ONLY have ts+4s ("ok")
        let n_id = engine.resolve_column_id(dev, "note").unwrap();
        let (n_ts, n_col) = engine
            .query_range(dev, n_id, base_ts, base_ts + 10_000)
            .unwrap();
        assert_eq!(n_ts, vec![base_ts + 4_000]);
        assert_eq!(n_col, rexdb_file::ColumnData::String(vec!["ok".into()]));

        // 3. Optional replace_type=true: deletes old Float64 values of power_kw, alters type to String, writes new value
        let batch3 = format!("{dev} power_kw=\"replaced_v1\" {}\n", base_ts + 6_000);
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/write/ilp?replace_type=true",
            None,
            &batch3,
        );
        assert_eq!(code, 200, "batch3={body}");
        assert!(body.contains("\"written_points\":1"), "batch3={body}");
        assert!(body.contains("\"rejected\":[]"), "batch3={body}");

        assert_eq!(
            engine.resolve_column_schema(dev, "power_kw").unwrap().data_type,
            rexdb_common::DataType::String
        );
        let (p_ts2, p_col2) = engine
            .query_range(dev, p_id, base_ts, base_ts + 10_000)
            .unwrap();
        assert_eq!(p_ts2, vec![base_ts + 6_000]);
        assert_eq!(
            p_col2,
            rexdb_file::ColumnData::String(vec!["replaced_v1".into()])
        );

        // 4. Canonical TAG sorting in ILP: `b=2,a=1` and `a=1,b=2` map to the same table device
        let tag_batch = format!(
            "pv_tbl,b=2,a=1 val=1.5 {}\n\
             pv_tbl,a=1,b=2 val=2.5 {}\n",
            base_ts + 1_000,
            base_ts + 2_000
        );
        let (code, body) = send_http(addr, "POST", "/api/v1/write/ilp", None, &tag_batch);
        assert_eq!(code, 200, "tag_batch={body}");
        assert!(body.contains("\"written_points\":2"), "tag_batch={body}");
        let tbl_dev = "tbl::pv_tbl/a=1/b=2";
        let v_id = engine.resolve_column_id(tbl_dev, "val").unwrap();
        let (v_ts, v_col) = engine
            .query_range(tbl_dev, v_id, base_ts, base_ts + 10_000)
            .unwrap();
        assert_eq!(v_ts, vec![base_ts + 1_000, base_ts + 2_000]);
        assert_eq!(v_col, rexdb_file::ColumnData::Float64(vec![1.5, 2.5]));

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_f0_1_http_query_io_and_memory_errors_return_5xx_and_count_failures() {
        let dir = std::env::temp_dir().join("rexdb_f0_1_http_5xx_mapping");
        let _ = fs::remove_dir_all(&dir);
        let base: i64 = 1_765_814_400_000;

        // Seed 1 flushed `.rxf` file and close engine so cold caches must open from disk
        let rxf_path = {
            let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
            let tpl = engine
                .register_template(
                    "pv",
                    vec![rexdb_common::ColumnSchema::new(
                        0,
                        "power_kw",
                        rexdb_common::DataType::Float64,
                    )],
                )
                .unwrap();
            engine.register_device(1, tpl, "root.st01.inv01").unwrap();
            engine
                .write_batch(
                    "root.st01.inv01",
                    vec![base + 1_000, base + 2_000],
                    vec![(0, rexdb_file::ColumnData::Float64(vec![10.0, 20.0]))],
                )
                .unwrap();
            engine.flush().unwrap();
            let meta = engine.list_active_files().pop().unwrap();
            dir.join("data").join(&meta.rel_path)
        };

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        // 1. Client schema/syntax errors MUST remain 400 Bad Request (not counted in requests_failed_total)
        let (code, body) = send_http(
            addr,
            "POST",
            "/api/v1/query",
            None,
            "SELECT LAST(no_such_col) FROM root.st01.inv01",
        );
        assert_eq!(code, 400, "body={body}");

        // 2. Externally remove active `.rxf` -> real I/O ENOENT MUST map to 500 Internal Server Error
        fs::remove_file(&rxf_path).unwrap();

        let (code_last, body_last) = send_http(
            addr,
            "POST",
            "/api/v1/query",
            None,
            "SELECT LAST(power_kw) FROM root.st01.inv01",
        );
        assert_eq!(code_last, 500, "expected 500 on I/O ENOENT, body={body_last}");
        assert!(body_last.contains("I/O error"), "body={body_last}");

        let rollup_sql = format!(
            "SELECT AVG(power_kw) FROM root.st01.inv01 WHERE time >= {base} AND time <= {} GROUP BY TIME(15m)",
            base + 3_600_000
        );
        let (code_rollup, body_rollup) = send_http(addr, "POST", "/api/v1/query", None, &rollup_sql);
        assert_eq!(code_rollup, 500, "expected 500 on rollup I/O ENOENT, body={body_rollup}");

        let integral_sql = format!(
            "SELECT INTEGRAL(power_kw) FROM root.st01.inv01 WHERE time >= {base} AND time <= {}",
            base + 3_600_000
        );
        let (code_range, body_range) = send_http(addr, "POST", "/api/v1/query", None, &integral_sql);
        assert_eq!(code_range, 500, "expected 500 on range I/O ENOENT, body={body_range}");

        // 3. Memory circuit breaker (L3 >= 95%) MUST map to 503 Service Unavailable
        let pool = engine.memory_pool();
        let r_wb = pool
            .try_reserve(
                rexdb_common::MemoryPoolKind::WriteBuffer,
                pool.pool_limit_bytes(rexdb_common::MemoryPoolKind::WriteBuffer),
            )
            .unwrap();
        let r_mi = pool
            .try_reserve(
                rexdb_common::MemoryPoolKind::MetaAndIndex,
                pool.pool_limit_bytes(rexdb_common::MemoryPoolKind::MetaAndIndex),
            )
            .unwrap();
        let r_qe = pool
            .try_reserve(
                rexdb_common::MemoryPoolKind::QueryExecution,
                pool.pool_limit_bytes(rexdb_common::MemoryPoolKind::QueryExecution),
            )
            .unwrap();
        let r_cp = pool
            .try_reserve(
                rexdb_common::MemoryPoolKind::Compaction,
                pool.pool_limit_bytes(rexdb_common::MemoryPoolKind::Compaction),
            )
            .unwrap();
        let (code_503, body_503) = send_http(addr, "POST", "/api/v1/query", None, &integral_sql);
        assert_eq!(code_503, 503, "expected 503 under L3 memory pressure, body={body_503}");
        drop((r_wb, r_mi, r_qe, r_cp));

        // 4. Verify H10 metrics recorded all 4 server-side 5xx failures and excluded the 400 client error
        let (m_code, metrics) = send_http(addr, "GET", "/api/v1/metrics", None, "");
        assert_eq!(m_code, 200);
        assert!(
            metrics.contains(r#""requests_failed_total":{"total":4,"write_ilp":0,"query_last":1,"query_rollup":1,"query_range":2,"query_other":0,"admin":0,"other":0}"#),
            "unexpected requests_failed_total in metrics:\n{metrics}"
        );

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_a1_http_last_where_and_custom_time_windows() {
        let dir = std::env::temp_dir().join("rexdb_a1_http_query_semantics");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        let day0: i64 = 1_765_814_400_000;
        let ilp = format!(
            "root.a1.d1 v=10.0 {}\nroot.a1.d1 v=20.0 {}\nroot.a1.d1 v=30.0 {}\nroot.a1.d1 v=40.0 {}\n",
            day0 + 1_000,
            day0 + 5_000,
            day0 + 25_000,
            day0 + 130_000
        );
        assert_eq!(send_http(addr, "POST", "/api/v1/write/ilp", None, &ilp).0, 200);
        assert_eq!(send_http(addr, "POST", "/api/v1/admin/flush", None, "").0, 200);

        // A1.1: LAST with WHERE <=, >=, empty range (null, never 0), and 400 on bad timestamp
        let (c, b) = send_http(
            addr,
            "POST",
            "/api/v1/query",
            None,
            &format!("SELECT LAST(v) FROM root.a1.d1 WHERE time <= {}", day0 + 5_000),
        );
        assert_eq!(c, 200, "body={b}");
        assert!(b.contains(&format!("\"timestamp\":{}", day0 + 5_000)), "body={b}");
        assert!(b.contains("\"value\":20"), "body={b}");

        let (c, b) = send_http(
            addr,
            "POST",
            "/api/v1/query",
            None,
            &format!("SELECT LAST(v) FROM root.a1.d1 WHERE time >= {}", day0 + 999_999),
        );
        assert_eq!(c, 200, "body={b}");
        assert_eq!(b, r#"{"type":"last","timestamp":null,"value":null}"#);

        let (c, _) = send_http(
            addr,
            "POST",
            "/api/v1/query",
            None,
            "SELECT LAST(v) FROM root.a1.d1 WHERE time <= not_a_ts",
        );
        assert_eq!(c, 400);

        // A1.2: Custom window 10s (omits empty bucket at day0 + 10_000) and 2m
        let sql_10s = format!(
            "SELECT AVG(v) FROM root.a1.d1 WHERE time >= {day0} AND time <= {} GROUP BY TIME(10s)",
            day0 + 29_999
        );
        let (c, b) = send_http(addr, "POST", "/api/v1/query", None, &sql_10s);
        assert_eq!(c, 200, "body={b}");
        assert!(b.contains("\"count\":2"), "body={b}");
        assert!(b.contains("\"avg\":15"), "body={b}");
        assert!(!b.contains(&format!("\"bucket_ts\":{}", day0 + 10_000)), "empty bucket must not be emitted: {b}");

        // Invalid custom windows -> 400
        for bad_w in ["0s", "-5m", "10x", "abc"] {
            let sql = format!(
                "SELECT AVG(v) FROM root.a1.d1 WHERE time >= {day0} AND time <= {} GROUP BY TIME({bad_w})",
                day0 + 29_999
            );
            let (c, b) = send_http(addr, "POST", "/api/v1/query", None, &sql);
            assert_eq!(c, 400, "window={bad_w} body={b}");
        }

        // A1.2 QueryExecutionPool protection: pin QueryExecutionPool -> custom window returns 503
        let pool = engine.memory_pool();
        let qe_limit = pool.pool_limit_bytes(rexdb_common::MemoryPoolKind::QueryExecution);
        let _pin = pool
            .try_reserve(rexdb_common::MemoryPoolKind::QueryExecution, qe_limit)
            .unwrap();
        let (c, b) = send_http(addr, "POST", "/api/v1/query", None, &sql_10s);
        assert_eq!(c, 503, "expected 503 when QueryExecutionPool exhausted: body={b}");
        drop(_pin);

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }

    fn send_http_full(
        addr: SocketAddr,
        method: &str,
        path: &str,
        basic_auth: Option<(&str, &str)>,
        body: &str,
    ) -> (u16, String, String) {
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
        let (head, body_out) = resp
            .split_once("\r\n\r\n")
            .map(|(h, b)| (h.to_string(), b.to_string()))
            .unwrap_or_else(|| (resp.clone(), String::new()));
        let status_code = head
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        (status_code, head, body_out)
    }

    /// Strict line-by-line validator for Prometheus text exposition format 0.0.4.
    fn assert_valid_prometheus_exposition(body: &str) {
        assert!(body.ends_with('\n'), "prometheus body must end with newline");
        let mut seen_help = std::collections::HashSet::new();
        let mut seen_type = std::collections::HashSet::new();
        let mut sample_count = 0usize;

        for (idx, line) in body.lines().enumerate() {
            if line.is_empty() {
                continue;
            }
            if let Some(rest) = line.strip_prefix("# HELP ") {
                let mut parts = rest.splitn(2, ' ');
                let name = parts.next().unwrap();
                let desc = parts.next().unwrap_or("");
                assert!(!name.is_empty() && !desc.is_empty(), "bad HELP on line {idx}: {line}");
                seen_help.insert(name.to_string());
            } else if let Some(rest) = line.strip_prefix("# TYPE ") {
                let mut parts = rest.split_whitespace();
                let name = parts.next().unwrap();
                let mtype = parts.next().unwrap_or("");
                assert!(
                    matches!(mtype, "counter" | "gauge" | "histogram" | "summary" | "untyped"),
                    "invalid TYPE '{mtype}' on line {idx}: {line}"
                );
                assert!(parts.next().is_none(), "extra tokens in TYPE on line {idx}: {line}");
                seen_type.insert(name.to_string());
            } else {
                assert!(!line.starts_with('#'), "unexpected comment line {idx}: {line}");
                let (metric_part, val_str) = line
                    .rsplit_once(' ')
                    .unwrap_or_else(|| panic!("missing space separator on line {idx}: {line}"));
                let _val: f64 = val_str
                    .parse()
                    .unwrap_or_else(|_| panic!("non-numeric sample value '{val_str}' on line {idx}: {line}"));
                let metric_name = match metric_part.split_once('{') {
                    Some((name, labels_rest)) => {
                        assert!(labels_rest.ends_with('}'), "unclosed labels on line {idx}: {line}");
                        name
                    }
                    None => metric_part,
                };
                assert!(
                    seen_help.contains(metric_name) && seen_type.contains(metric_name),
                    "metric '{metric_name}' missing # HELP or # TYPE declaration"
                );
                sample_count += 1;
            }
        }
        assert!(sample_count >= 10, "expected >= 10 prometheus samples, got {sample_count}");
    }

    #[test]
    fn test_a2_2_prometheus_metrics_endpoints_and_json_compat() {
        let dir = std::env::temp_dir().join("rexdb_a2_2_prom_metrics");
        let _ = fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        auth.create_role("obs").unwrap();
        auth.grant_rule(
            "obs",
            AclRule {
                scope: AclScope::Global,
                privilege: Privilege::Read,
            },
        )
        .unwrap();
        auth.create_role("tenant_only").unwrap();
        auth.grant_rule(
            "tenant_only",
            AclRule {
                scope: AclScope::PathPrefix("root.t1".into()),
                privilege: Privilege::Read,
            },
        )
        .unwrap();
        auth.create_user("prom", "prom-pass").unwrap();
        auth.grant_role("prom", "obs").unwrap();
        auth.create_user("alice", "alice-pass").unwrap();
        auth.grant_role("alice", "tenant_only").unwrap();

        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                auth_enabled: true,
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = handle.addr();

        // Auth parity: /metrics and /api/v1/metrics?format=prometheus enforce 401/403 identically
        for ep in ["/metrics", "/api/v1/metrics?format=prometheus"] {
            assert_eq!(send_http_full(addr, "GET", ep, None, "").0, 401, "{ep}");
            assert_eq!(
                send_http_full(addr, "GET", ep, Some(("alice", "alice-pass")), "").0,
                403,
                "{ep}"
            );
        }

        // 1. GET /metrics returns standard Prometheus text exposition format + exact Content-Type
        let (code, head, body1) =
            send_http_full(addr, "GET", "/metrics", Some(("prom", "prom-pass")), "");
        assert_eq!(code, 200, "body={body1}");
        assert!(
            head.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"),
            "head={head}"
        );
        assert_valid_prometheus_exposition(&body1);
        for required in [
            r#"rexdb_requests_total{route="write_ilp"}"#,
            r#"rexdb_requests_failed_total{route="admin"}"#,
            "rexdb_active_files 0",
            r#"rexdb_memory_used_bytes{pool="write_buffer"}"#,
            r#"rexdb_memory_used_bytes{pool="meta_index"}"#,
            r#"rexdb_memory_used_bytes{pool="query_exec"}"#,
            r#"rexdb_memory_used_bytes{pool="compaction"}"#,
            "rexdb_memory_watermark_level 0",
            "rexdb_compaction_total 0",
            "rexdb_compaction_failed_total 0",
            "rexdb_compaction_last_duration_ms 0",
        ] {
            assert!(body1.contains(required), "missing '{required}' in:\n{body1}");
        }

        // 2. GET /api/v1/metrics?format=prometheus returns Prometheus text format too
        let (code, head2, body2) = send_http_full(
            addr,
            "GET",
            "/api/v1/metrics?format=prometheus",
            Some(("prom", "prom-pass")),
            "",
        );
        assert_eq!(code, 200);
        assert!(
            head2.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"),
            "head={head2}"
        );
        assert_valid_prometheus_exposition(&body2);

        // 3. GET /api/v1/metrics without params keeps 100% JSON compatibility
        let (code, head_json, body_json) = send_http_full(
            addr,
            "GET",
            "/api/v1/metrics",
            Some(("prom", "prom-pass")),
            "",
        );
        assert_eq!(code, 200);
        assert!(head_json.contains("Content-Type: application/json"), "head={head_json}");
        assert!(body_json.contains(r#""active_files":0"#), "body={body_json}");
        assert!(body_json.contains(r#""requests_total""#), "body={body_json}");

        // 4. Unsupported format -> 400
        let (code_bad, _, _) = send_http_full(
            addr,
            "GET",
            "/api/v1/metrics?format=xml",
            Some(("prom", "prom-pass")),
            "",
        );
        assert_eq!(code_bad, 400);

        handle.shutdown();
        let _ = fs::remove_dir_all(&dir);
    }
}
