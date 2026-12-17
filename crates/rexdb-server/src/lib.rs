pub mod http;
pub mod ilp;
pub mod server;

pub use server::{RexServer, ServerConfig, ServerHandle};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::base64_encode;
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
    fn test_m4_server_tenant_rate_limiting() {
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

        let handle = RexServer::new(
            Arc::clone(&engine),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                auth_enabled: true,
                max_requests_per_sec_per_tenant: Some(2),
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
}
