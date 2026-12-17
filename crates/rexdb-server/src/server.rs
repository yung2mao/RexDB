use std::collections::{BTreeMap, HashMap};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rexdb_common::{ColumnSchema, DataType, Result, RexError};
use rexdb_file::ColumnData;
use rexdb_query::{QueryEngine, QueryResult};
use rexdb_schema::{AuthSession, AuthStore, Privilege};
use rexdb_storage::RexEngine;

use crate::http::{json_escape, read_http_request, write_http_json, HttpRequest};
use crate::ilp::{parse_ilp_batch, IlpLine};

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind_addr: String,
    pub max_connections: usize,
    pub auth_enabled: bool,
    pub io_timeout_ms: u64,
    /// Optional per-tenant (authenticated user or `"anonymous"`) request rate limit per second.
    pub max_requests_per_sec_per_tenant: Option<u32>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:6667".into(),
            max_connections: 128,
            auth_enabled: false,
            io_timeout_ms: 10_000,
            max_requests_per_sec_per_tenant: None,
        }
    }
}

struct TenantRateLimiter {
    limit_per_sec: u32,
    windows: Mutex<HashMap<String, (Instant, u32)>>,
}

impl TenantRateLimiter {
    fn new(limit_per_sec: u32) -> Self {
        Self {
            limit_per_sec,
            windows: Mutex::new(HashMap::new()),
        }
    }

    fn check_and_record(&self, tenant: &str) -> bool {
        let mut map = self.windows.lock().unwrap();
        let now = Instant::now();
        let entry = map.entry(tenant.to_string()).or_insert((now, 0));
        if now.duration_since(entry.0) >= Duration::from_secs(1) {
            entry.0 = now;
            entry.1 = 1;
            true
        } else if entry.1 < self.limit_per_sec {
            entry.1 += 1;
            true
        } else {
            false
        }
    }
}

/// Multi-client concurrent TCP/HTTP server wrapping `RexEngine` + `AuthStore`.
pub struct RexServer {
    engine: Arc<RexEngine>,
    auth: Arc<AuthStore>,
    config: ServerConfig,
}

pub struct ServerHandle {
    addr: SocketAddr,
    running: Arc<AtomicBool>,
    join_handle: Option<JoinHandle<()>>,
}

impl ServerHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn shutdown(mut self) {
        self.running.store(false, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.join_handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        if self.join_handle.is_some() {
            self.running.store(false, Ordering::SeqCst);
            let _ = TcpStream::connect(self.addr);
            if let Some(h) = self.join_handle.take() {
                let _ = h.join();
            }
        }
    }
}

impl RexServer {
    pub fn new(engine: Arc<RexEngine>, auth: Arc<AuthStore>, config: ServerConfig) -> Self {
        Self {
            engine,
            auth,
            config,
        }
    }

    /// Binds the TCP listener and starts the concurrent accept loop in a background thread.
    pub fn spawn(self) -> Result<ServerHandle> {
        let listener = TcpListener::bind(&self.config.bind_addr)?;
        let addr = listener.local_addr()?;
        let running = Arc::new(AtomicBool::new(true));
        let active_conns = Arc::new(AtomicUsize::new(0));
        let rate_limiter = self
            .config
            .max_requests_per_sec_per_tenant
            .map(|limit| Arc::new(TenantRateLimiter::new(limit)));

        let run_flag = Arc::clone(&running);
        let engine = Arc::clone(&self.engine);
        let auth = Arc::clone(&self.auth);
        let cfg = self.config.clone();

        let join_handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if !run_flag.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(mut stream) = incoming else {
                    continue;
                };
                if !run_flag.load(Ordering::SeqCst) {
                    break;
                }

                let cur = active_conns.fetch_add(1, Ordering::AcqRel);
                if cur >= cfg.max_connections {
                    active_conns.fetch_sub(1, Ordering::AcqRel);
                    let _ = write_http_json(
                        &mut stream,
                        503,
                        "Service Unavailable",
                        r#"{"error":"max_connections reached"}"#,
                    );
                    continue;
                }

                let eng = Arc::clone(&engine);
                let auth_ref = Arc::clone(&auth);
                let c = cfg.clone();
                let counter = Arc::clone(&active_conns);
                let limiter = rate_limiter.clone();

                thread::spawn(move || {
                    let timeout = Duration::from_millis(c.io_timeout_ms);
                    let _ = stream.set_read_timeout(Some(timeout));
                    let _ = stream.set_write_timeout(Some(timeout));
                    handle_connection(&mut stream, &eng, &auth_ref, &c, limiter.as_deref());
                    counter.fetch_sub(1, Ordering::AcqRel);
                });
            }
        });

        Ok(ServerHandle {
            addr,
            running,
            join_handle: Some(join_handle),
        })
    }
}

fn handle_connection(
    stream: &mut TcpStream,
    engine: &RexEngine,
    auth: &AuthStore,
    cfg: &ServerConfig,
    rate_limiter: Option<&TenantRateLimiter>,
) {
    let req = match read_http_request(stream) {
        Ok(Some(r)) => r,
        Ok(None) => return,
        Err(e) => {
            let msg = format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string()));
            let _ = write_http_json(stream, 400, "Bad Request", &msg);
            return;
        }
    };

    if req.method == "GET" && req.path == "/health" {
        let body = format!(
            r#"{{"status":"ok","active_files":{},"memory_used_bytes":{},"heap_allocated_bytes":{},"heap_peak_bytes":{},"disk_mode":"{:?}"}}"#,
            engine.active_file_count(),
            engine.memory_pool().total_used_bytes(),
            rexdb_common::global_allocated_bytes(),
            rexdb_common::global_peak_allocated_bytes(),
            engine.disk_mode()
        );
        let _ = write_http_json(stream, 200, "OK", &body);
        return;
    }

    let session_opt: Option<AuthSession> = if cfg.auth_enabled {
        let Some((user, pass)) = req.basic_auth() else {
            let _ = write_http_json(
                stream,
                401,
                "Unauthorized",
                r#"{"error":"Missing Basic Authorization header"}"#,
            );
            return;
        };
        match auth.authenticate(&user, &pass) {
            Ok(s) => Some(s),
            Err(e) => {
                let msg = format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string()));
                let _ = write_http_json(stream, 401, "Unauthorized", &msg);
                return;
            }
        }
    } else {
        None
    };

    if let Some(limiter) = rate_limiter {
        let tenant_key = session_opt
            .as_ref()
            .map(|s| s.username.as_str())
            .unwrap_or("anonymous");
        if !limiter.check_and_record(tenant_key) {
            let _ = write_http_json(
                stream,
                429,
                "Too Many Requests",
                r#"{"error":"Tenant rate limit exceeded"}"#, 
            );
            return;
        }
    }

    let (status, reason, json) = match (req.method.as_str(), req.path.as_str()) {
        ("POST", "/api/v1/write/ilp") => {
            handle_ilp_write(&req, engine, auth, session_opt.as_ref())
        }
        ("POST", "/api/v1/query") => handle_sql_query(&req, engine, auth, session_opt.as_ref()),
        ("POST", "/api/v1/admin/flush") => {
            if let Some(sess) = session_opt.as_ref() {
                if let Err(e) = auth.authorize(sess, Privilege::Admin, "*") {
                    return send_err(stream, 403, "Forbidden", &e.to_string());
                }
            }
            match engine.flush() {
                Ok(n) => (200, "OK", format!(r#"{{"files_written":{n}}}"#)),
                Err(e) => (
                    500,
                    "Internal Server Error",
                    format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
                ),
            }
        }
        ("POST", "/api/v1/admin/compact") => {
            if let Some(sess) = session_opt.as_ref() {
                if let Err(e) = auth.authorize(sess, Privilege::Admin, "*") {
                    return send_err(stream, 403, "Forbidden", &e.to_string());
                }
            }
            match engine.compact() {
                Ok(st) => (
                    200,
                    "OK",
                    format!(
                        r#"{{"inner_compactions":{},"cross_compactions":{},"input_files":{},"output_files":{},"rows_dropped":{},"peak_memory_bytes":{}}}"#,
                        st.inner_compactions,
                        st.cross_compactions,
                        st.input_files,
                        st.output_files,
                        st.rows_dropped,
                        st.peak_memory_bytes
                    ),
                ),
                Err(e) => (
                    500,
                    "Internal Server Error",
                    format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
                ),
            }
        }
        _ => (404, "Not Found", r#"{"error":"Route not found"}"#.to_string()),
    };

    let _ = write_http_json(stream, status, reason, &json);
}

fn send_err(stream: &mut TcpStream, code: u16, reason: &str, msg: &str) {
    let body = format!(r#"{{"error":"{}"}}"#, json_escape(msg));
    let _ = write_http_json(stream, code, reason, &body);
}

fn handle_ilp_write(
    req: &HttpRequest,
    engine: &RexEngine,
    auth: &AuthStore,
    session: Option<&AuthSession>,
) -> (u16, &'static str, String) {
    let lines = match parse_ilp_batch(&req.body) {
        Ok(l) => l,
        Err(e) => {
            return (
                400,
                "Bad Request",
                format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
            )
        }
    };
    if lines.is_empty() {
        return (200, "OK", r#"{"written_points":0}"#.to_string());
    }

    // Group lines by canonical device path
    let mut grouped: BTreeMap<String, Vec<IlpLine>> = BTreeMap::new();
    for line in lines {
        grouped
            .entry(line.canonical_device_path())
            .or_default()
            .push(line);
    }

    let mut total_rows = 0usize;
    for (dev_path, mut dev_lines) in grouped {
        if let Some(sess) = session {
            if let Err(e) = auth.authorize(sess, Privilege::Write, &dev_path) {
                return (
                    403,
                    "Forbidden",
                    format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
                );
            }
        }

        dev_lines.sort_by_key(|l| l.timestamp);
        if let Err(e) = ensure_ilp_device_registered(engine, &dev_path, &dev_lines[0]) {
            return (
                400,
                "Bad Request",
                format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
            );
        }

        let mut field_names: Vec<String> = Vec::new();
        for (fname, _) in &dev_lines[0].fields {
            field_names.push(fname.clone());
        }

        let mut col_ids = Vec::with_capacity(field_names.len());
        for fname in &field_names {
            match engine.resolve_column_id(&dev_path, fname) {
                Ok(cid) => col_ids.push(cid),
                Err(e) => {
                    return (
                        400,
                        "Bad Request",
                        format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
                    )
                }
            }
        }

        let timestamps: Vec<i64> = dev_lines.iter().map(|l| l.timestamp).collect();
        let mut col_vecs: Vec<Vec<f64>> =
            vec![Vec::with_capacity(dev_lines.len()); field_names.len()];
        for l in &dev_lines {
            for (idx, fname) in field_names.iter().enumerate() {
                let val = l
                    .fields
                    .iter()
                    .find(|(k, _)| k == fname)
                    .map(|(_, v)| *v)
                    .unwrap_or(0.0);
                col_vecs[idx].push(val);
            }
        }

        let columns: Vec<(u16, ColumnData)> = col_ids
            .into_iter()
            .zip(col_vecs.into_iter().map(ColumnData::Float64))
            .collect();

        if let Err(e) = engine.write_batch(&dev_path, timestamps, columns) {
            return (
                500,
                "Internal Server Error",
                format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
            );
        }
        total_rows += dev_lines.len();
    }

    (200, "OK", format!(r#"{{"written_points":{total_rows}}}"#))
}

fn ensure_ilp_device_registered(
    engine: &RexEngine,
    dev_path: &str,
    sample: &IlpLine,
) -> Result<()> {
    if engine
        .resolve_column_id(dev_path, &sample.fields[0].0)
        .is_ok()
    {
        return Ok(());
    }

    let field_schemas: Vec<ColumnSchema> = sample
        .fields
        .iter()
        .enumerate()
        .map(|(i, (name, _))| ColumnSchema::new(i as u16, name.clone(), DataType::Float64))
        .collect();

    if sample.tags.is_empty() {
        let tpl_name = format!("ilp_tpl_{dev_path}");
        let tpl_id = engine.register_template(tpl_name, field_schemas)?;
        engine.register_device(1, tpl_id, dev_path)?;
    } else {
        let tag_cols: Vec<String> = sample.tags.iter().map(|(k, _)| k.clone()).collect();
        let _ = engine.register_table(&sample.measurement, tag_cols, field_schemas)?;
        let tag_refs: Vec<(&str, &str)> = sample
            .tags
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        engine.register_table_device(&sample.measurement, &tag_refs)?;
    }
    Ok(())
}

fn handle_sql_query(
    req: &HttpRequest,
    engine: &RexEngine,
    auth: &AuthStore,
    session: Option<&AuthSession>,
) -> (u16, &'static str, String) {
    let sql = req.body.trim();
    if sql.is_empty() {
        return (400, "Bad Request", r#"{"error":"Empty SQL query"}"#.into());
    }

    if let Some(sess) = session {
        let (priv_req, target_dev) = match extract_sql_acl_target(sql) {
            Ok(v) => v,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
                )
            }
        };
        if let Err(e) = auth.authorize(sess, priv_req, &target_dev) {
            return (
                403,
                "Forbidden",
                format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
            );
        }
    }

    let qe = QueryEngine::new(engine);
    match qe.execute_sql(sql) {
        Ok(res) => (200, "OK", query_result_to_json(&res)),
        Err(e) => (
            400,
            "Bad Request",
            format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
        ),
    }
}

fn extract_sql_acl_target(sql: &str) -> Result<(Privilege, String)> {
    let cleaned = sql.trim().trim_end_matches(';').trim();
    let upper = cleaned.to_ascii_uppercase();
    let priv_req = if upper.starts_with("DELETE ") {
        Privilege::Delete
    } else {
        Privilege::Read
    };
    let from_idx = upper
        .find(" FROM ")
        .ok_or_else(|| RexError::InvalidArgument("SQL missing FROM clause".into()))?;
    let after_from = cleaned[from_idx + 6..].trim();
    let target = after_from
        .split_whitespace()
        .next()
        .ok_or_else(|| RexError::InvalidArgument("SQL missing target device".into()))?;
    Ok((priv_req, target.to_string()))
}

fn query_result_to_json(res: &QueryResult) -> String {
    match res {
        QueryResult::Last(Some((ts, val))) => {
            format!(r#"{{"type":"last","timestamp":{ts},"value":{val}}}"#)
        }
        QueryResult::Last(None) => r#"{"type":"last","timestamp":null,"value":null}"#.into(),
        QueryResult::Integral(kwh) => format!(r#"{{"type":"integral","kwh":{kwh}}}"#),
        QueryResult::Deleted => r#"{"type":"deleted"}"#.into(),
        QueryResult::Curve(pts) => {
            let items: Vec<String> = pts
                .iter()
                .map(|p| {
                    format!(
                        r#"{{"bucket_ts":{},"count":{},"min":{},"max":{},"avg":{},"is_filled":{}}}"#,
                        p.bucket_ts, p.count, p.min, p.max, p.avg, p.is_filled
                    )
                })
                .collect();
            format!(r#"{{"type":"curve","points":[{}]}}"#, items.join(","))
        }
        QueryResult::CounterDeltas(pts) => {
            let items: Vec<String> = pts
                .iter()
                .map(|p| {
                    format!(
                        r#"{{"bucket_ts":{},"delta":{},"reset_detected":{}}}"#,
                        p.bucket_ts, p.delta, p.reset_detected
                    )
                })
                .collect();
            format!(
                r#"{{"type":"counter_deltas","points":[{}]}}"#,
                items.join(",")
            )
        }
    }
}
