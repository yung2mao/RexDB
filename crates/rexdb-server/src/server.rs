use std::collections::{BTreeMap, HashMap};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rexdb_common::{ColumnSchema, DataType, MemoryPoolKind, Result, RexError, WatermarkLevel};
use rexdb_file::ColumnData;
use rexdb_query::{QueryEngine, QueryResult};
use rexdb_schema::{AuthSession, AuthStore, Privilege};
use rexdb_storage::{CompactionStats, RexEngine};

use crate::http::{
    json_escape, read_http_request, write_http_html_ka, write_http_json, write_http_json_ka,
    write_http_text_ka, HttpRequest,
};
use crate::ilp::{parse_ilp_batch_lenient, IlpLine, IlpValue};

const CONSOLE_HTML: &str = include_str!("console.html");
const MAX_KEEP_ALIVE_REQUESTS: usize = 1000;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind_addr: String,
    pub max_connections: usize,
    pub auth_enabled: bool,
    pub io_timeout_ms: u64,
    /// Optional per-tenant (authenticated user or `"anonymous"`) request rate limit per window.
    pub max_requests_per_sec_per_tenant: Option<u32>,
    /// Sliding/fixed window duration for per-tenant rate limiting (default: 1 second).
    pub rate_limit_window: Duration,
    /// Enables the built-in zero-dependency Web Console at `GET /` (disabled by default).
    pub console_enabled: bool,
    /// Optional background periodic Compaction interval in seconds (`None` disables).
    pub compact_interval_secs: Option<u64>,
    /// Optional background periodic TTL reclamation interval in seconds (`None` disables).
    pub ttl_reclaim_interval_secs: Option<u64>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:6655".into(),
            max_connections: 128,
            auth_enabled: false,
            io_timeout_ms: 10_000,
            max_requests_per_sec_per_tenant: None,
            rate_limit_window: Duration::from_secs(1),
            console_enabled: false,
            compact_interval_secs: None,
            ttl_reclaim_interval_secs: None,
        }
    }
}

pub(crate) struct TenantRateLimiter {
    limit_per_window: u32,
    window: Duration,
    windows: Mutex<HashMap<String, (Instant, u32)>>,
}

impl TenantRateLimiter {
    pub(crate) fn with_window(limit_per_window: u32, window: Duration) -> Self {
        Self {
            limit_per_window,
            window: window.max(Duration::from_millis(1)),
            windows: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn check_and_record(&self, tenant: &str) -> bool {
        self.check_and_record_at(tenant, Instant::now())
    }

    pub(crate) fn check_and_record_at(&self, tenant: &str, now: Instant) -> bool {
        let mut map = self.windows.lock().unwrap();
        let entry = map.entry(tenant.to_string()).or_insert((now, 0));
        if now.saturating_duration_since(entry.0) >= self.window {
            entry.0 = now;
            entry.1 = 1;
            true
        } else if entry.1 < self.limit_per_window {
            entry.1 += 1;
            true
        } else {
            false
        }
    }
}

/// Background-compaction visibility (H9): attempt counters and the last
/// outcome, written by the maintenance thread and read by the
/// `/api/v1/metrics` renderer. Only compactions run by the background
/// maintenance thread are counted; manual `/api/v1/admin/compact` calls are not.
#[derive(Default)]
pub(crate) struct CompactionTelemetry {
    total: AtomicU64,
    failed_total: AtomicU64,
    last_duration_ms: AtomicU64,
    /// 0 = never ran, 1 = ok, 2 = failed
    last_status: AtomicU8,
    last_error: Mutex<Option<String>>,
}

impl CompactionTelemetry {
    /// Records one background compaction attempt. A failure is logged and
    /// counted but never changes the retry cadence of the maintenance loop.
    pub(crate) fn record(&self, duration: Duration, result: &Result<CompactionStats>) {
        self.total.fetch_add(1, Ordering::Relaxed);
        self.last_duration_ms
            .store(duration.as_millis() as u64, Ordering::Relaxed);
        match result {
            Ok(_) => self.last_status.store(1, Ordering::Relaxed),
            Err(e) => {
                self.failed_total.fetch_add(1, Ordering::Relaxed);
                self.last_status.store(2, Ordering::Relaxed);
                *self.last_error.lock().unwrap() = Some(e.to_string());
            }
        }
    }

    /// Renders the `compaction_*` fields for the metrics JSON object.
    pub(crate) fn metrics_json(&self) -> String {
        let ran = self.last_status.load(Ordering::Relaxed);
        let status = match ran {
            1 => "ok",
            2 => "failed",
            _ => "never",
        };
        let duration = if ran == 0 {
            "null".to_string()
        } else {
            self.last_duration_ms.load(Ordering::Relaxed).to_string()
        };
        let error = match self.last_error.lock().unwrap().as_deref() {
            Some(e) => format!(r#""{}""#, json_escape(e)),
            None => "null".to_string(),
        };
        format!(
            r#""compaction_total":{},"compaction_failed_total":{},"compaction_last_duration_ms":{duration},"compaction_last_status":"{status}","compaction_last_error":{error}"#,
            self.total.load(Ordering::Relaxed),
            self.failed_total.load(Ordering::Relaxed),
        )
    }
}

/// Route categories for the request counters (H10).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestCategory {
    WriteIlp,
    QueryLast,
    QueryRollup,
    QueryRange,
    QueryOther,
    Admin,
    Other,
}

impl RequestCategory {
    const ALL: [RequestCategory; 7] = [
        RequestCategory::WriteIlp,
        RequestCategory::QueryLast,
        RequestCategory::QueryRollup,
        RequestCategory::QueryRange,
        RequestCategory::QueryOther,
        RequestCategory::Admin,
        RequestCategory::Other,
    ];

    fn index(&self) -> usize {
        match self {
            RequestCategory::WriteIlp => 0,
            RequestCategory::QueryLast => 1,
            RequestCategory::QueryRollup => 2,
            RequestCategory::QueryRange => 3,
            RequestCategory::QueryOther => 4,
            RequestCategory::Admin => 5,
            RequestCategory::Other => 6,
        }
    }

    fn name(&self) -> &'static str {
        match self {
            RequestCategory::WriteIlp => "write_ilp",
            RequestCategory::QueryLast => "query_last",
            RequestCategory::QueryRollup => "query_rollup",
            RequestCategory::QueryRange => "query_range",
            RequestCategory::QueryOther => "query_other",
            RequestCategory::Admin => "admin",
            RequestCategory::Other => "other",
        }
    }
}

/// Cumulative per-route request counters (H10). A request is failed when the
/// response status is >= 500 or the peer disconnected before the response was
/// fully written; 4xx (auth failures, rate limiting, bad parameters) count in
/// the totals only, and rejected lines inside an accepted write batch are not
/// request failures. Counters accumulate from process start and are never
/// reset by memory watermarks.
#[derive(Default)]
pub(crate) struct RequestCounters {
    total: [AtomicU64; 7],
    failed: [AtomicU64; 7],
}

impl RequestCounters {
    pub(crate) fn record(&self, category: RequestCategory, failed: bool) {
        let i = category.index();
        self.total[i].fetch_add(1, Ordering::Relaxed);
        if failed {
            self.failed[i].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Renders the `requests_total` / `requests_failed_total` objects.
    pub(crate) fn metrics_json(&self) -> String {
        let render = |counters: &[AtomicU64; 7]| -> (u64, String) {
            let mut sum = 0u64;
            let parts: Vec<String> = RequestCategory::ALL
                .iter()
                .map(|c| {
                    let v = counters[c.index()].load(Ordering::Relaxed);
                    sum += v;
                    format!(r#""{}":{v}"#, c.name())
                })
                .collect();
            (sum, parts.join(","))
        };
        let (total_sum, total_parts) = render(&self.total);
        let (failed_sum, failed_parts) = render(&self.failed);
        format!(
            r#""requests_total":{{"total":{total_sum},{total_parts}}},"requests_failed_total":{{"total":{failed_sum},{failed_parts}}}"#
        )
    }
}

/// Classifies a parsed request for the H10 counters.
fn classify_request(req: &HttpRequest) -> RequestCategory {
    match (req.method.as_str(), req.path.as_str()) {
        ("POST", "/api/v1/write/ilp") => RequestCategory::WriteIlp,
        ("POST", "/api/v1/admin/flush")
        | ("POST", "/api/v1/admin/compact")
        | ("POST", "/api/v1/admin/verify")
        | ("POST", "/api/v1/admin/ttl")
        | ("POST", "/api/v1/admin/backup") => RequestCategory::Admin,
        ("POST", "/api/v1/query") => classify_sql(&req.body),
        _ => RequestCategory::Other,
    }
}

/// Static SQL-shape classification (H10): LAST -> query_last, INTEGRAL and
/// DELETE -> query_range, rollup aggregates and COUNTER_DELTA -> query_rollup,
/// everything else -> query_other.
fn classify_sql(sql: &str) -> RequestCategory {
    let upper = sql.trim().trim_end_matches(';').trim().to_ascii_uppercase();
    if upper.starts_with("SELECT LAST(") {
        RequestCategory::QueryLast
    } else if upper.starts_with("SELECT INTEGRAL(") || upper.starts_with("DELETE FROM") {
        RequestCategory::QueryRange
    } else if [
        "SELECT AVG(",
        "SELECT MAX(",
        "SELECT MIN(",
        "SELECT SUM(",
        "SELECT COUNT(",
        "SELECT COUNTER_DELTA(",
    ]
    .iter()
    .any(|prefix| upper.starts_with(prefix))
    {
        RequestCategory::QueryRollup
    } else {
        RequestCategory::QueryOther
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
    active_conns: Arc<AtomicUsize>,
    join_handle: Option<JoinHandle<()>>,
    maint_handle: Option<JoinHandle<()>>,
    worker_handles: Vec<JoinHandle<()>>,
}

impl ServerHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Number of connections currently accepted but not yet fully serviced.
    pub fn active_connections(&self) -> usize {
        self.active_conns.load(Ordering::SeqCst)
    }

    /// Stops accepting new connections immediately (H1 graceful shutdown step 1):
    /// the listen loop exits and any connection it already accepted is closed.
    /// In-flight requests keep running; call [`Self::shutdown`] afterwards to
    /// join the threads once they have drained.
    pub fn begin_shutdown(&self) {
        self.running.store(false, Ordering::SeqCst);
        // Wake the blocked accept() call so the listener socket is released promptly.
        let _ = TcpStream::connect(self.addr);
    }

    pub fn shutdown(mut self) {
        self.running.store(false, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.join_handle.take() {
            let _ = h.join();
        }
        for w in self.worker_handles.drain(..) {
            let _ = w.join();
        }
        if let Some(m) = self.maint_handle.take() {
            let _ = m.join();
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        if self.join_handle.is_some()
            || self.maint_handle.is_some()
            || !self.worker_handles.is_empty()
        {
            self.running.store(false, Ordering::SeqCst);
            let _ = TcpStream::connect(self.addr);
            if let Some(h) = self.join_handle.take() {
                let _ = h.join();
            }
            for w in self.worker_handles.drain(..) {
                let _ = w.join();
            }
            if let Some(m) = self.maint_handle.take() {
                let _ = m.join();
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

    /// Binds the TCP listener and starts the concurrent accept loop backed by a bounded
    /// fixed-size worker thread pool + HTTP/1.1 Keep-Alive (plus optional background maintenance).
    pub fn spawn(self) -> Result<ServerHandle> {
        let listener = TcpListener::bind(&self.config.bind_addr)?;
        let addr = listener.local_addr()?;
        let running = Arc::new(AtomicBool::new(true));
        let active_conns = Arc::new(AtomicUsize::new(0));
        let handle_conns = Arc::clone(&active_conns);
        let rate_limiter = self
            .config
            .max_requests_per_sec_per_tenant
            .map(|limit| Arc::new(TenantRateLimiter::with_window(limit, self.config.rate_limit_window)));

        let telemetry = Arc::new(CompactionTelemetry::default());
        let counters = Arc::new(RequestCounters::default());

        let maint_handle = spawn_maintenance_thread(
            Arc::clone(&self.engine),
            Arc::clone(&running),
            self.config.compact_interval_secs,
            self.config.ttl_reclaim_interval_secs,
            Arc::clone(&telemetry),
        )?;

        let worker_count = self.config.max_connections.clamp(4, 64);
        let (conn_tx, conn_rx) = mpsc::sync_channel::<TcpStream>(self.config.max_connections.max(16));
        let shared_rx = Arc::new(Mutex::new(conn_rx));

        let mut worker_handles = Vec::with_capacity(worker_count);
        for idx in 0..worker_count {
            let rx = Arc::clone(&shared_rx);
            let eng = Arc::clone(&self.engine);
            let auth_ref = Arc::clone(&self.auth);
            let c = self.config.clone();
            let counter = Arc::clone(&active_conns);
            let limiter = rate_limiter.clone();
            let run_flag = Arc::clone(&running);
            let telemetry = Arc::clone(&telemetry);
            let req_counters = Arc::clone(&counters);

            let h = thread::Builder::new()
                .name(format!("rexdb-http-worker-{idx}"))
                .spawn(move || loop {
                    let stream_opt = {
                        let guard = rx.lock().unwrap();
                        guard.recv().ok()
                    };
                    let Some(mut stream) = stream_opt else {
                        break;
                    };
                    let first_byte_timeout = Duration::from_millis(c.io_timeout_ms.min(2_000));
                    let io_timeout = Duration::from_millis(c.io_timeout_ms);
                    let _ = stream.set_nodelay(true);
                    let _ = stream.set_read_timeout(Some(first_byte_timeout));
                    let _ = stream.set_write_timeout(Some(io_timeout));
                    handle_connection(
                        &mut stream,
                        &eng,
                        &auth_ref,
                        &c,
                        limiter.as_deref(),
                        &run_flag,
                        &telemetry,
                        &req_counters,
                    );
                    counter.fetch_sub(1, Ordering::AcqRel);
                })?;
            worker_handles.push(h);
        }

        let run_flag = Arc::clone(&running);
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

                if let Err(e) = conn_tx.try_send(stream) {
                    active_conns.fetch_sub(1, Ordering::AcqRel);
                    let mut s = match e {
                        mpsc::TrySendError::Full(s) | mpsc::TrySendError::Disconnected(s) => s,
                    };
                    let _ = write_http_json(
                        &mut s,
                        503,
                        "Service Unavailable",
                        r#"{"error":"server busy"}"#,
                    );
                }
            }
            // Dropping `conn_tx` signals all worker threads to exit cleanly
            drop(conn_tx);
        });

        Ok(ServerHandle {
            addr,
            running,
            active_conns: handle_conns,
            join_handle: Some(join_handle),
            maint_handle,
            worker_handles,
        })
    }
}

fn spawn_maintenance_thread(
    engine: Arc<RexEngine>,
    running: Arc<AtomicBool>,
    compact_secs: Option<u64>,
    ttl_secs: Option<u64>,
    telemetry: Arc<CompactionTelemetry>,
) -> Result<Option<JoinHandle<()>>> {
    let comp_dur = compact_secs.filter(|&s| s > 0).map(Duration::from_secs);
    let ttl_dur = ttl_secs.filter(|&s| s > 0).map(Duration::from_secs);
    if comp_dur.is_none() && ttl_dur.is_none() {
        return Ok(None);
    }
    let handle = thread::Builder::new()
        .name("rexdb-compact".into())
        .spawn(move || {
            let mut last_comp = Instant::now();
            let mut last_ttl = Instant::now();
            while running.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(100));
                if !running.load(Ordering::SeqCst) {
                    break;
                }
                if let Some(d) = comp_dur {
                    if last_comp.elapsed() >= d {
                        let started = Instant::now();
                        let res = engine.compact();
                        telemetry.record(started.elapsed(), &res);
                        if let Err(e) = &res {
                            // H9: background compaction failures used to be
                            // silently discarded; log them, keep the cadence.
                            eprintln!("rexdb-server: background compaction failed: {e}");
                        }
                        last_comp = Instant::now();
                    }
                }
                if let Some(d) = ttl_dur {
                    if last_ttl.elapsed() >= d {
                        let now_ms = current_unix_ms();
                        let _ = engine.reclaim_expired(now_ms);
                        last_ttl = Instant::now();
                    }
                }
            }
        })?;
    Ok(Some(handle))
}

fn current_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn handle_connection(
    stream: &mut TcpStream,
    engine: &RexEngine,
    auth: &AuthStore,
    cfg: &ServerConfig,
    rate_limiter: Option<&TenantRateLimiter>,
    running: &AtomicBool,
    telemetry: &CompactionTelemetry,
    counters: &RequestCounters,
) {
    let ka_idle = Duration::from_millis(cfg.io_timeout_ms.min(2_000));
    for req_idx in 0..MAX_KEEP_ALIVE_REQUESTS {
        if !running.load(Ordering::SeqCst) {
            break;
        }
        if req_idx > 0 {
            let _ = stream.set_read_timeout(Some(ka_idle));
        }
        let req = match read_http_request(stream) {
            Ok(Some(r)) => r,
            Ok(None) => break,
            Err(e) => {
                // Idle keep-alive timeout after servicing at least one request: close quietly
                if req_idx > 0 {
                    break;
                }
                let err_str = e.to_string();
                let msg = format!(r#"{{"error":"{}"}}"#, json_escape(&err_str));
                if err_str.contains("HTTP header") && err_str.contains("exceed") {
                    let _ = write_http_json(stream, 431, "Request Header Fields Too Large", &msg);
                } else {
                    let _ = write_http_json(stream, 400, "Bad Request", &msg);
                }
                break;
            }
        };

        let keep_alive = req.wants_keep_alive() && (req_idx + 1 < MAX_KEEP_ALIVE_REQUESTS);
        let write_ok = handle_single_request(
            stream,
            &req,
            engine,
            auth,
            cfg,
            rate_limiter,
            keep_alive,
            telemetry,
            counters,
        );
        if !keep_alive || !write_ok {
            break;
        }
    }
}

fn handle_single_request(
    stream: &mut TcpStream,
    req: &HttpRequest,
    engine: &RexEngine,
    auth: &AuthStore,
    cfg: &ServerConfig,
    rate_limiter: Option<&TenantRateLimiter>,
    keep_alive: bool,
    telemetry: &CompactionTelemetry,
    counters: &RequestCounters,
) -> bool {
    // H10: every parsed request is counted in its route category; failure is
    // recorded per exit below (status >= 500 or response not fully written).
    let category = classify_request(req);
    if req.method == "GET" && matches!(req.path.as_str(), "/" | "/index.html" | "/console") {
        let res = if cfg.console_enabled {
            write_http_html_ka(stream, 200, "OK", CONSOLE_HTML, keep_alive)
        } else {
            write_http_json_ka(
                stream,
                404,
                "Not Found",
                r#"{"error":"Web console is disabled (enable with --console)"}"#,
                keep_alive,
            )
        };
        counters.record(category, res.is_err());
        return res.is_ok();
    }

    if req.method == "GET" && req.path == "/health" {
        let body = format!(
            r#"{{"status":"ok","active_files":{},"memory_used_bytes":{},"heap_allocated_bytes":{},"heap_peak_bytes":{},"disk_mode":"{:?}","console_enabled":{}}}"#,
            engine.active_file_count(),
            engine.memory_pool().total_used_bytes(),
            rexdb_common::global_allocated_bytes(),
            rexdb_common::global_peak_allocated_bytes(),
            engine.disk_mode(),
            cfg.console_enabled
        );
        let ok = write_http_json_ka(stream, 200, "OK", &body, keep_alive).is_ok();
        counters.record(category, !ok);
        return ok;
    }

    let session_opt: Option<AuthSession> = if cfg.auth_enabled {
        let Some((user, pass)) = req.basic_auth() else {
            let ok = write_http_json_ka(
                stream,
                401,
                "Unauthorized",
                r#"{"error":"Missing Basic Authorization header"}"#,
                keep_alive,
            )
            .is_ok();
            counters.record(category, !ok);
            return false;
        };
        match auth.authenticate(&user, &pass) {
            Ok(s) => Some(s),
            Err(e) => {
                let msg = format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string()));
                let ok = write_http_json_ka(stream, 401, "Unauthorized", &msg, keep_alive).is_ok();
                counters.record(category, !ok);
                return false;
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
            let ok = write_http_json_ka(
                stream,
                429,
                "Too Many Requests",
                r#"{"error":"Tenant rate limit exceeded"}"#,
                keep_alive,
            )
            .is_ok();
            counters.record(category, !ok);
            return ok;
        }
    }

    let (status, reason, json) = match (req.method.as_str(), req.path.as_str()) {
        ("POST", "/api/v1/write/ilp") => {
            handle_ilp_write(req, engine, auth, session_opt.as_ref())
        }
        ("POST", "/api/v1/query") => handle_sql_query(req, engine, auth, session_opt.as_ref()),
        ("POST", "/api/v1/admin/flush") => {
            if let Some(sess) = session_opt.as_ref() {
                if let Err(e) = auth.authorize(sess, Privilege::Admin, "*") {
                    let ok = send_err(stream, 403, "Forbidden", &e.to_string(), keep_alive);
                    counters.record(category, !ok);
                    return ok;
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
                    let ok = send_err(stream, 403, "Forbidden", &e.to_string(), keep_alive);
                    counters.record(category, !ok);
                    return ok;
                }
            }
            match engine.compact_full() {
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
        ("GET", "/metrics") => {
            if let Some(sess) = session_opt.as_ref() {
                if let Err(e) = auth.authorize(sess, Privilege::Read, "*") {
                    let ok = send_err(stream, 403, "Forbidden", &e.to_string(), keep_alive);
                    counters.record(category, !ok);
                    return ok;
                }
            }
            let body = build_metrics_prometheus(engine, telemetry, counters);
            let ok = write_http_text_ka(
                stream,
                200,
                "OK",
                PROMETHEUS_CONTENT_TYPE,
                &body,
                keep_alive,
            )
            .is_ok();
            counters.record(category, !ok);
            return ok;
        }
        ("GET", "/api/v1/metrics") => {
            if let Some(sess) = session_opt.as_ref() {
                if let Err(e) = auth.authorize(sess, Privilege::Read, "*") {
                    let ok = send_err(stream, 403, "Forbidden", &e.to_string(), keep_alive);
                    counters.record(category, !ok);
                    return ok;
                }
            }
            match req.query_param("format") {
                None => (200, "OK", build_metrics_json(engine, telemetry, counters)),
                Some(f) if f.eq_ignore_ascii_case("json") => {
                    (200, "OK", build_metrics_json(engine, telemetry, counters))
                }
                Some(f) if f.eq_ignore_ascii_case("prometheus") => {
                    let body = build_metrics_prometheus(engine, telemetry, counters);
                    let ok = write_http_text_ka(
                        stream,
                        200,
                        "OK",
                        PROMETHEUS_CONTENT_TYPE,
                        &body,
                        keep_alive,
                    )
                    .is_ok();
                    counters.record(category, !ok);
                    return ok;
                }
                Some(other) => (
                    400,
                    "Bad Request",
                    format!(
                        r#"{{"error":"Unsupported metrics format '{}' (expected json or prometheus)"}}"#,
                        json_escape(other)
                    ),
                ),
            }
        }
        ("GET", "/api/v1/schema") => {
            if let Some(sess) = session_opt.as_ref() {
                if let Err(e) = auth.authorize(sess, Privilege::Read, "*") {
                    let ok = send_err(stream, 403, "Forbidden", &e.to_string(), keep_alive);
                    counters.record(category, !ok);
                    return ok;
                }
            }
            (200, "OK", build_schema_json(engine))
        }
        ("GET", "/api/v1/files") => {
            if let Some(sess) = session_opt.as_ref() {
                if let Err(e) = auth.authorize(sess, Privilege::Read, "*") {
                    let ok = send_err(stream, 403, "Forbidden", &e.to_string(), keep_alive);
                    counters.record(category, !ok);
                    return ok;
                }
            }
            (200, "OK", build_files_json(engine))
        }
        ("POST", "/api/v1/admin/verify") => {
            if let Some(sess) = session_opt.as_ref() {
                if let Err(e) = auth.authorize(sess, Privilege::Admin, "*") {
                    let ok = send_err(stream, 403, "Forbidden", &e.to_string(), keep_alive);
                    counters.record(category, !ok);
                    return ok;
                }
            }
            match engine.verify_all_files() {
                Ok(rep) => {
                    let bad: Vec<String> = rep
                        .corrupted_files
                        .iter()
                        .map(|(p, e)| {
                            format!(
                                r#"{{"path":"{}","error":"{}"}}"#,
                                json_escape(p),
                                json_escape(e)
                            )
                        })
                        .collect();
                    let status_str = if rep.corrupted_files.is_empty() {
                        "ok"
                    } else {
                        "corrupted"
                    };
                    (
                        200,
                        "OK",
                        format!(
                            r#"{{"status":"{}","total_files":{},"ok_files":{},"corrupted_files":[{}]}}"#,
                            status_str,
                            rep.total_files,
                            rep.ok_files,
                            bad.join(",")
                        ),
                    )
                }
                Err(e) => (
                    500,
                    "Internal Server Error",
                    format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
                ),
            }
        }
        ("POST", "/api/v1/admin/ttl") => {
            if let Some(sess) = session_opt.as_ref() {
                if let Err(e) = auth.authorize(sess, Privilege::Admin, "*") {
                    let ok = send_err(stream, 403, "Forbidden", &e.to_string(), keep_alive);
                    counters.record(category, !ok);
                    return ok;
                }
            }
            handle_admin_ttl(&req.body, &req.query, engine)
        }
        ("POST", "/api/v1/admin/backup") => {
            if let Some(sess) = session_opt.as_ref() {
                if let Err(e) = auth.authorize(sess, Privilege::Admin, "*") {
                    let ok = send_err(stream, 403, "Forbidden", &e.to_string(), keep_alive);
                    counters.record(category, !ok);
                    return ok;
                }
            }
            handle_admin_backup(&req.body, engine, auth)
        }
        _ => (404, "Not Found", r#"{"error":"Route not found"}"#.to_string()),
    };

    let ok = write_http_json_ka(stream, status, reason, &json, keep_alive).is_ok();
    // H10: 5xx is a failed request; a dropped connection counts as failed too.
    counters.record(category, status >= 500 || !ok);
    ok
}

fn handle_admin_backup(
    body: &str,
    engine: &RexEngine,
    auth: &AuthStore,
) -> (u16, &'static str, String) {
    let target_dir = match rexdb_storage::extract_json_string_field(body, "target_dir") {
        Ok(Some(dir)) if !dir.trim().is_empty() => dir,
        Ok(_) => {
            return (
                400,
                "Bad Request",
                r#"{"error":"Missing or empty 'target_dir' in JSON request body"}"#.into(),
            );
        }
        Err(e) => {
            return (
                400,
                "Bad Request",
                format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
            );
        }
    };

    let auth_bytes = match auth.snapshot_wal_bytes() {
        Ok(b) => b,
        Err(e) => {
            return (
                500,
                "Internal Server Error",
                format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
            );
        }
    };

    match engine.hot_backup(std::path::Path::new(&target_dir), Some(&auth_bytes)) {
        Ok(rep) => (
            200,
            "OK",
            format!(
                r#"{{"status":"ok","target_dir":"{}","files_copied":{},"total_bytes":{},"duration_ms":{}}}"#,
                json_escape(&rep.target_dir),
                rep.files_copied,
                rep.total_bytes,
                rep.duration_ms
            ),
        ),
        Err(RexError::InvalidArgument(msg)) if msg.contains("target_dir_not_empty") => (
            409,
            "Conflict",
            format!(r#"{{"error":"{}"}}"#, json_escape(&msg)),
        ),
        Err(e) => {
            let (status, reason) = map_engine_error(&e);
            (
                status,
                reason,
                format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
            )
        }
    }
}

/// Applies TTL policy updates from the admin endpoint (H3).
///
/// Parameters may come from the query string and/or the request body; the body
/// wins per key. The whole batch is validated before anything is applied: any
/// invalid value rejects the entire request with `invalid_ttl_param`, and a
/// request with no recognizable parameter at all is rejected with
/// `missing_ttl_params`. The success response shape is unchanged.
fn handle_admin_ttl(
    body: &str,
    query: &HashMap<String, String>,
    engine: &RexEngine,
) -> (u16, &'static str, String) {
    enum GlobalTtlAction {
        Clear,
        Set(i64),
    }

    // Merge query-string and body parameters; body overrides query per key.
    let mut merged: Vec<(String, String)> = query
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    for token in body.split(|c| c == '\n' || c == '&' || c == ';') {
        let t = token.trim();
        if t.is_empty() {
            continue;
        }
        let Some((k, v)) = t.split_once('=') else {
            return (
                400,
                "Bad Request",
                format!(r#"{{"error":"Invalid TTL parameter '{t}', expected key=value"}}"#),
            );
        };
        let key = k.trim().to_string();
        let val = v.trim().to_string();
        merged.retain(|(ek, _)| *ek != key);
        merged.push((key, val));
    }
    if merged.is_empty() {
        return (400, "Bad Request", r#"{"error":"missing_ttl_params"}"#.into());
    }

    let invalid_param =
        |param: &str| -> (u16, &'static str, String) {
            (
                400,
                "Bad Request",
                format!(r#"{{"error":"invalid_ttl_param","param":"{}"}}"#, json_escape(param)),
            )
        };

    // Validate every parameter before mutating any state (no partial updates).
    let mut global_ttl: Option<GlobalTtlAction> = None;
    let mut table_id: Option<u32> = None;
    let mut table_ttl_ms: Option<i64> = None;
    let mut device_path: Option<String> = None;
    let mut device_ttl_ms: Option<i64> = None;
    let mut reclaim = false;
    let mut now_ms: Option<i64> = None;

    for (key, val) in &merged {
        match key.as_str() {
            "global_ttl_ms" => {
                if val.eq_ignore_ascii_case("none") || val == "0" {
                    global_ttl = Some(GlobalTtlAction::Clear);
                } else {
                    match val.parse::<i64>() {
                        Ok(ms) if ms > 0 => global_ttl = Some(GlobalTtlAction::Set(ms)),
                        _ => return invalid_param(key),
                    }
                }
            }
            "table_id" => match val.parse::<u32>() {
                Ok(id) => table_id = Some(id),
                _ => return invalid_param(key),
            },
            "table_ttl_ms" => match val.parse::<i64>() {
                Ok(ms) if ms >= 0 => table_ttl_ms = Some(ms),
                _ => return invalid_param(key),
            },
            "device" => device_path = Some(val.clone()),
            "device_ttl_ms" => match val.parse::<i64>() {
                Ok(ms) if ms >= 0 => device_ttl_ms = Some(ms),
                _ => return invalid_param(key),
            },
            "reclaim" => {
                reclaim = match val.to_ascii_lowercase().as_str() {
                    "1" | "true" | "yes" => true,
                    "0" | "false" | "no" => false,
                    _ => return invalid_param(key),
                };
            }
            "now_ms" => match val.parse::<i64>() {
                Ok(ms) if ms >= 0 => now_ms = Some(ms),
                _ => return invalid_param(key),
            },
            other => {
                return (
                    400,
                    "Bad Request",
                    format!(r#"{{"error":"Unknown TTL parameter '{}'"}}"#, json_escape(other)),
                )
            }
        }
    }

    let mut updated = false;
    if let Some(action) = global_ttl {
        match action {
            GlobalTtlAction::Clear => engine.set_global_ttl(None),
            GlobalTtlAction::Set(ms) => engine.set_global_ttl(Some(ms)),
        }
        updated = true;
    }
    if let (Some(tid), Some(ttl)) = (table_id, table_ttl_ms) {
        engine.set_table_ttl(tid, ttl);
        updated = true;
    }
    if let (Some(dev), Some(ttl)) = (device_path.as_deref(), device_ttl_ms) {
        if let Err(e) = engine.set_device_ttl(dev, ttl) {
            let (status, reason) = map_engine_error(&e);
            return (
                status,
                reason,
                format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
            );
        }
        updated = true;
    }

    if reclaim {
        let ts = now_ms.unwrap_or_else(current_unix_ms);
        match engine.reclaim_expired(ts) {
            Ok(st) => (
                200,
                "OK",
                format!(
                    r#"{{"status":"ok","updated":{},"reclaimed":true,"files_dropped":{},"files_compacted":{},"rows_purged":{},"watermarks_updated":{}}}"#,
                    updated,
                    st.files_dropped,
                    st.files_compacted,
                    st.rows_purged,
                    st.watermarks_updated
                ),
            ),
            Err(e) => (
                500,
                "Internal Server Error",
                format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
            ),
        }
    } else {
        (
            200,
            "OK",
            format!(r#"{{"status":"ok","updated":{},"reclaimed":false}}"#, updated),
        )
    }
}

const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

fn prom_escape_label_value(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

fn watermark_level_code(level: WatermarkLevel) -> u8 {
    match level {
        WatermarkLevel::Normal => 0,
        WatermarkLevel::Warning75 => 1,
        WatermarkLevel::Throttle90 => 2,
        WatermarkLevel::CircuitBreak95 => 3,
    }
}

/// Renders Prometheus text exposition format (0.0.4) with zero external crates.
fn build_metrics_prometheus(
    engine: &RexEngine,
    telemetry: &CompactionTelemetry,
    counters: &RequestCounters,
) -> String {
    use std::fmt::Write as _;

    let pool = engine.memory_pool();
    let mut out = String::with_capacity(1024);

    out.push_str("# HELP rexdb_requests_total Cumulative HTTP requests handled by route category.\n");
    out.push_str("# TYPE rexdb_requests_total counter\n");
    for cat in RequestCategory::ALL {
        let v = counters.total[cat.index()].load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "rexdb_requests_total{{route=\"{}\"}} {v}",
            prom_escape_label_value(cat.name())
        );
    }

    out.push_str("# HELP rexdb_requests_failed_total Cumulative failed HTTP requests (5xx or write error) by route category.\n");
    out.push_str("# TYPE rexdb_requests_failed_total counter\n");
    for cat in RequestCategory::ALL {
        let v = counters.failed[cat.index()].load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "rexdb_requests_failed_total{{route=\"{}\"}} {v}",
            prom_escape_label_value(cat.name())
        );
    }

    out.push_str("# HELP rexdb_active_files Number of active .rxf data files in the current storage version.\n");
    out.push_str("# TYPE rexdb_active_files gauge\n");
    let _ = writeln!(out, "rexdb_active_files {}", engine.active_file_count());

    out.push_str("# HELP rexdb_memory_used_bytes Current memory bytes reserved per internal memory pool.\n");
    out.push_str("# TYPE rexdb_memory_used_bytes gauge\n");
    for (label, kind) in [
        ("write_buffer", MemoryPoolKind::WriteBuffer),
        ("meta_index", MemoryPoolKind::MetaAndIndex),
        ("query_exec", MemoryPoolKind::QueryExecution),
        ("compaction", MemoryPoolKind::Compaction),
    ] {
        let _ = writeln!(
            out,
            "rexdb_memory_used_bytes{{pool=\"{}\"}} {}",
            prom_escape_label_value(label),
            pool.pool_used_bytes(kind)
        );
    }

    out.push_str("# HELP rexdb_memory_watermark_level Current memory watermark level (0=Normal, 1=Warning75, 2=Throttle90, 3=CircuitBreak95).\n");
    out.push_str("# TYPE rexdb_memory_watermark_level gauge\n");
    let _ = writeln!(
        out,
        "rexdb_memory_watermark_level {}",
        watermark_level_code(pool.watermark_level())
    );

    out.push_str("# HELP rexdb_compaction_total Total background compaction runs attempted.\n");
    out.push_str("# TYPE rexdb_compaction_total counter\n");
    let _ = writeln!(
        out,
        "rexdb_compaction_total {}",
        telemetry.total.load(Ordering::Relaxed)
    );

    out.push_str("# HELP rexdb_compaction_failed_total Total background compaction runs that failed.\n");
    out.push_str("# TYPE rexdb_compaction_failed_total counter\n");
    let _ = writeln!(
        out,
        "rexdb_compaction_failed_total {}",
        telemetry.failed_total.load(Ordering::Relaxed)
    );

    out.push_str("# HELP rexdb_compaction_last_duration_ms Duration of the most recent background compaction run in milliseconds.\n");
    out.push_str("# TYPE rexdb_compaction_last_duration_ms gauge\n");
    let _ = writeln!(
        out,
        "rexdb_compaction_last_duration_ms {}",
        telemetry.last_duration_ms.load(Ordering::Relaxed)
    );

    out
}

fn build_metrics_json(
    engine: &RexEngine,
    telemetry: &CompactionTelemetry,
    counters: &RequestCounters,
) -> String {
    let pool = engine.memory_pool();
    let wal = engine.wal_stats();
    let (templates, tables, devices) = engine.schema_snapshot();
    let disk_info = engine.disk_space_info();
    let (avail_str, total_str) = match disk_info {
        Some(d) => (d.available_bytes.to_string(), d.total_bytes.to_string()),
        None => ("null".to_string(), "null".to_string()),
    };
    format!(
        r#"{{"max_memory_bytes":{},"total_used_bytes":{},"effective_used_bytes":{},"watermark_level":"{:?}","global_allocator_active":{},"heap_allocated_bytes":{},"heap_peak_bytes":{},"pools":{{"write_buffer":{{"used":{},"limit":{}}},"meta_index":{{"used":{},"limit":{}}},"query_exec":{{"used":{},"limit":{}}},"compaction":{{"used":{},"limit":{}}}}},"wal":{{"total_batches":{},"total_fsyncs":{},"sync_mode":"{:?}"}},"disk":{{"mode":"{:?}","available_bytes":{},"total_bytes":{}}},"active_files":{},"device_count":{},"table_count":{},"template_count":{},{},{}"}}"#,
        pool.max_memory_bytes(),
        pool.total_used_bytes(),
        pool.effective_used_bytes(),
        pool.watermark_level(),
        rexdb_common::global_allocator_active(),
        rexdb_common::global_allocated_bytes(),
        rexdb_common::global_peak_allocated_bytes(),
        pool.pool_used_bytes(MemoryPoolKind::WriteBuffer),
        pool.pool_limit_bytes(MemoryPoolKind::WriteBuffer),
        pool.pool_used_bytes(MemoryPoolKind::MetaAndIndex),
        pool.pool_limit_bytes(MemoryPoolKind::MetaAndIndex),
        pool.pool_used_bytes(MemoryPoolKind::QueryExecution),
        pool.pool_limit_bytes(MemoryPoolKind::QueryExecution),
        pool.pool_used_bytes(MemoryPoolKind::Compaction),
        pool.pool_limit_bytes(MemoryPoolKind::Compaction),
        wal.total_batches,
        wal.total_fsyncs,
        engine.wal_sync_mode(),
        engine.disk_mode(),
        avail_str,
        total_str,
        engine.active_file_count(),
        devices.len(),
        tables.len(),
        templates.len(),
        telemetry.metrics_json(),
        counters.metrics_json()
    )
}

fn build_schema_json(engine: &RexEngine) -> String {
    let (templates, tables, devices) = engine.schema_snapshot();
    let tpls_json: Vec<String> = templates
        .iter()
        .map(|t| {
            let cols: Vec<String> = t
                .columns
                .iter()
                .map(|c| {
                    format!(
                        r#"{{"id":{},"name":"{}","data_type":"{:?}"}}"#,
                        c.id,
                        json_escape(&c.name),
                        c.data_type
                    )
                })
                .collect();
            format!(
                r#"{{"id":{},"name":"{}","columns":[{}]}}"#,
                t.id,
                json_escape(&t.name),
                cols.join(",")
            )
        })
        .collect();
    let tbls_json: Vec<String> = tables
        .iter()
        .map(|t| {
            let tags: Vec<String> = t
                .tag_columns
                .iter()
                .map(|s| format!("\"{}\"", json_escape(s)))
                .collect();
            format!(
                r#"{{"table_id":{},"name":"{}","template_id":{},"tag_columns":[{}]}}"#,
                t.table_id,
                json_escape(&t.name),
                t.template_id,
                tags.join(",")
            )
        })
        .collect();
    let devs_json: Vec<String> = devices
        .iter()
        .map(|d| {
            format!(
                r#"{{"device_id":{},"table_id":{},"template_id":{},"path":"{}"}}"#,
                d.device_id,
                d.table_id,
                d.template_id,
                json_escape(&d.path)
            )
        })
        .collect();
    format!(
        r#"{{"templates":[{}],"tables":[{}],"devices":[{}]}}"#,
        tpls_json.join(","),
        tbls_json.join(","),
        devs_json.join(",")
    )
}

fn build_files_json(engine: &RexEngine) -> String {
    let files = engine.list_active_files();
    let items: Vec<String> = files
        .iter()
        .map(|f| {
            format!(
                r#"{{"file_id":{},"partition_id":{},"is_seq":{},"min_time":{},"max_time":{},"file_size":{},"rel_path":"{}"}}"#,
                f.file_id,
                f.partition_id,
                f.is_seq,
                f.min_time,
                f.max_time,
                f.file_size,
                json_escape(&f.rel_path)
            )
        })
        .collect();
    format!(r#"{{"files":[{}]}}"#, items.join(","))
}

fn send_err(
    stream: &mut TcpStream,
    code: u16,
    reason: &str,
    msg: &str,
    keep_alive: bool,
) -> bool {
    let body = format!(r#"{{"error":"{}"}}"#, json_escape(msg));
    write_http_json_ka(stream, code, reason, &body, keep_alive).is_ok()
}

/// Maps storage/query `RexError` variants to semantically accurate HTTP status codes:
/// - Client/input/schema errors (`InvalidArgument`, `SchemaMismatch`) -> `400 Bad Request`
/// - Backpressure / memory circuit breaker (`MemoryLimitExceeded`) -> `503 Service Unavailable`
/// - Internal storage/I/O/corruption errors (`Io`, `ChecksumMismatch`, `InvalidFormat`,
///   `Encoding`, `Decoding`) -> `500 Internal Server Error`
fn map_engine_error(err: &RexError) -> (u16, &'static str) {
    match err {
        RexError::InvalidArgument(_) | RexError::SchemaMismatch(_) => (400, "Bad Request"),
        RexError::MemoryLimitExceeded { .. } => (503, "Service Unavailable"),
        RexError::Io(_)
        | RexError::InvalidFormat(_)
        | RexError::ChecksumMismatch { .. }
        | RexError::Encoding(_)
        | RexError::Decoding(_) => (500, "Internal Server Error"),
    }
}

fn record_server_error(slot: &mut Option<(u16, &'static str)>, err: &RexError) {
    let mapped = map_engine_error(err);
    if mapped.0 >= 500 {
        // Prefer 500 Internal Server Error over 503 Service Unavailable if both happen.
        match slot {
            Some((500, _)) => {}
            _ => *slot = Some(mapped),
        }
    }
}

struct RejectedItem {
    line: usize,
    device: String,
    field: Option<String>,
    error: String,
}

impl RejectedItem {
    fn to_json(&self) -> String {
        match &self.field {
            Some(f) => format!(
                r#"{{"line":{},"device":"{}","field":"{}","error":"{}"}}"#,
                self.line,
                json_escape(&self.device),
                json_escape(f),
                json_escape(&self.error)
            ),
            None => format!(
                r#"{{"line":{},"device":"{}","error":"{}"}}"#,
                self.line,
                json_escape(&self.device),
                json_escape(&self.error)
            ),
        }
    }
}

fn handle_ilp_write(
    req: &HttpRequest,
    engine: &RexEngine,
    auth: &AuthStore,
    session: Option<&AuthSession>,
) -> (u16, &'static str, String) {
    let replace_type = req.query_bool("replace_type");
    let (lines, parse_errors) = parse_ilp_batch_lenient(&req.body);

    let mut rejected: Vec<RejectedItem> = parse_errors
        .into_iter()
        .map(|(line, error)| RejectedItem {
            line,
            device: String::new(),
            field: None,
            error,
        })
        .collect();

    if lines.is_empty() && rejected.is_empty() {
        return (200, "OK", r#"{"written_points":0,"rejected":[]}"#.to_string());
    }

    // Group valid parsed lines by canonical device path
    let mut grouped: BTreeMap<String, Vec<IlpLine>> = BTreeMap::new();
    for line in lines {
        grouped
            .entry(line.canonical_device_path())
            .or_default()
            .push(line);
    }

    let mut total_rows = 0usize;
    let mut server_err: Option<(u16, &'static str)> = None;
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

        // Preserve input order on identical timestamps while sorting chronologically
        dev_lines.sort_by_key(|l| l.timestamp);

        if !engine.device_exists(&dev_path) {
            if let Err(e) = register_ilp_device_from_batch(engine, &dev_path, &dev_lines) {
                record_server_error(&mut server_err, &e);
                for l in &dev_lines {
                    rejected.push(RejectedItem {
                        line: l.line_no,
                        device: dev_path.clone(),
                        field: None,
                        error: e.to_string(),
                    });
                }
                continue;
            }
        }

        // Per-column exact (timestamps, values) accumulation: ZERO 0-padding for missing fields!
        // Maps col_id -> (DataType, Vec<Timestamp>, ColumnData)
        let mut col_buffers: BTreeMap<u16, (DataType, Vec<i64>, ColumnData)> = BTreeMap::new();
        let mut accepted_line_count = 0usize;

        for line in &dev_lines {
            let mut line_had_accepted_field = false;
            for (fname, val) in &line.fields {
                let incoming_dt = val.data_type();
                let schema_res = match engine.resolve_column_schema(&dev_path, fname) {
                    Ok(cs) => Ok(cs),
                    Err(_) => {
                        // Dynamically append newly seen column to device template
                        match engine.add_columns(&dev_path, &[(fname.clone(), incoming_dt)]) {
                            Ok(_) => engine.resolve_column_schema(&dev_path, fname),
                            Err(e) => Err(e),
                        }
                    }
                };

                let col_schema = match schema_res {
                    Ok(cs) => cs,
                    Err(e) => {
                        record_server_error(&mut server_err, &e);
                        rejected.push(RejectedItem {
                            line: line.line_no,
                            device: dev_path.clone(),
                            field: Some(fname.clone()),
                            error: e.to_string(),
                        });
                        continue;
                    }
                };

                let effective_schema = if col_schema.data_type != incoming_dt {
                    if replace_type {
                        match engine.replace_column_type(&dev_path, fname, incoming_dt) {
                            Ok(updated) => {
                                // Drop any earlier points buffered in this same HTTP batch under the old type
                                col_buffers.remove(&updated.id);
                                updated
                            }
                            Err(e) => {
                                record_server_error(&mut server_err, &e);
                                rejected.push(RejectedItem {
                                    line: line.line_no,
                                    device: dev_path.clone(),
                                    field: Some(fname.clone()),
                                    error: e.to_string(),
                                });
                                continue;
                            }
                        }
                    } else {
                        rejected.push(RejectedItem {
                            line: line.line_no,
                            device: dev_path.clone(),
                            field: Some(fname.clone()),
                            error: format!(
                                "Type mismatch for column '{}': expected {:?}, got {:?}",
                                fname, col_schema.data_type, incoming_dt
                            ),
                        });
                        continue;
                    }
                } else {
                    col_schema
                };

                let entry = col_buffers.entry(effective_schema.id).or_insert_with(|| {
                    (
                        effective_schema.data_type,
                        Vec::new(),
                        ColumnData::empty_of(effective_schema.data_type),
                    )
                });
                entry.1.push(line.timestamp);
                push_ilp_value(&mut entry.2, val);
                line_had_accepted_field = true;
            }
            if line_had_accepted_field {
                accepted_line_count += 1;
            }
        }

        if col_buffers.is_empty() {
            continue;
        }

        // Group columns sharing identical timestamp vectors into one write_batch (dense fast-path),
        // keeping sparse columns separate so missing values are NEVER padded with 0.
        let mut batch_groups: Vec<(Vec<i64>, Vec<(u16, ColumnData)>)> = Vec::new();
        for (col_id, (_, ts_vec, col_data)) in col_buffers {
            if let Some(g) = batch_groups.iter_mut().find(|(gts, _)| *gts == ts_vec) {
                g.1.push((col_id, col_data));
            } else {
                batch_groups.push((ts_vec, vec![(col_id, col_data)]));
            }
        }

        let mut dev_write_ok = true;
        for (ts_vec, cols) in batch_groups {
            if let Err(e) = engine.write_batch(&dev_path, ts_vec, cols) {
                dev_write_ok = false;
                record_server_error(&mut server_err, &e);
                rejected.push(RejectedItem {
                    line: dev_lines[0].line_no,
                    device: dev_path.clone(),
                    field: None,
                    error: e.to_string(),
                });
            }
        }
        if dev_write_ok {
            total_rows += accepted_line_count;
        }
    }

    let rejected_json: Vec<String> = rejected.iter().map(|r| r.to_json()).collect();
    if total_rows == 0 && !rejected.is_empty() {
        let first_err = json_escape(&rejected[0].error);
        let (status, reason) = server_err.unwrap_or((400, "Bad Request"));
        (
            status,
            reason,
            format!(
                r#"{{"written_points":0,"rejected":[{}],"error":"{}"}}"#,
                rejected_json.join(","),
                first_err
            ),
        )
    } else {
        (
            200,
            "OK",
            format!(
                r#"{{"written_points":{},"rejected":[{}]}}"#,
                total_rows,
                rejected_json.join(",")
            ),
        )
    }
}

fn push_ilp_value(dst: &mut ColumnData, val: &IlpValue) {
    match (dst, val) {
        (ColumnData::Float64(v), IlpValue::Float64(x)) => v.push(*x),
        (ColumnData::Int64(v), IlpValue::Int64(x)) => v.push(*x),
        (ColumnData::Bool(v), IlpValue::Boolean(x)) => v.push(*x),
        (ColumnData::String(v), IlpValue::String(s)) => v.push(s.clone()),
        _ => {}
    }
}

fn register_ilp_device_from_batch(
    engine: &RexEngine,
    dev_path: &str,
    dev_lines: &[IlpLine],
) -> Result<()> {
    // Infer initial schema from first appearance of each field across the batch
    // (Float64 / String by default, or explicit Int64 / Boolean; never Float32).
    let mut seen: Vec<(String, DataType)> = Vec::new();
    for line in dev_lines {
        for (fname, val) in &line.fields {
            if !seen.iter().any(|(n, _)| n == fname) {
                seen.push((fname.clone(), val.data_type()));
            }
        }
    }
    let field_schemas: Vec<ColumnSchema> = seen
        .into_iter()
        .enumerate()
        .map(|(i, (name, dt))| ColumnSchema::new(i as u16, name, dt))
        .collect();

    let sample = &dev_lines[0];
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
        Err(e) => {
            let (status, reason) = map_engine_error(&e);
            (
                status,
                reason,
                format!(r#"{{"error":"{}"}}"#, json_escape(&e.to_string())),
            )
        }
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
    let after_from = cleaned[from_idx + 6..].trim_start();
    let target = scan_sql_target(after_from)
        .ok_or_else(|| RexError::InvalidArgument("SQL missing target device".into()))?;
    // If the query uses table-model syntax `FROM <table> WHERE <tag>='val' ...`, resolve
    // the ACL target to `tbl::<table>/<tag>=<val>...` so both Table and TenantTag ACLs match.
    if !target.starts_with("tbl::") && !target.contains('.') && !target.contains('`') {
        let rest = &after_from[target.len()..];
        let rest_upper = rest.to_ascii_uppercase();
        if let Some(where_idx) = rest_upper.find(" WHERE ") {
            let where_body = &rest[where_idx + 7..];
            let where_upper = where_body.to_ascii_uppercase();
            let pred_slice = match where_upper.find(" GROUP BY ") {
                Some(gb) => &where_body[..gb],
                None => where_body,
            };
            let tags = extract_where_tag_pairs(pred_slice);
            if !tags.is_empty() {
                let mut resolved = format!("tbl::{target}");
                for (k, v) in tags {
                    resolved.push('/');
                    resolved.push_str(&k);
                    resolved.push('=');
                    resolved.push_str(&v);
                }
                return Ok((priv_req, resolved));
            }
        }
    }
    Ok((priv_req, target.to_string()))
}

fn extract_where_tag_pairs(where_clause: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for raw in where_clause.split(|c| c == '\n') {
        let mut start = 0usize;
        let bytes = raw.as_bytes();
        let mut i = 0usize;
        let mut quote: Option<u8> = None;
        let mut segments = Vec::new();
        while i < bytes.len() {
            let b = bytes[i];
            if let Some(q) = quote {
                if b == q {
                    quote = None;
                }
                i += 1;
                continue;
            }
            if b == b'\'' || b == b'"' {
                quote = Some(b);
                i += 1;
                continue;
            }
            if b.is_ascii_whitespace() {
                let ws_start = i;
                while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                if i + 3 <= bytes.len()
                    && bytes[i..i + 3].eq_ignore_ascii_case(b"AND")
                    && (i + 3 == bytes.len() || bytes[i + 3].is_ascii_whitespace())
                {
                    segments.push(&raw[start..ws_start]);
                    i += 3;
                    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    start = i;
                    continue;
                }
                continue;
            }
            i += 1;
        }
        segments.push(&raw[start..]);
        for seg in segments {
            let p = seg.trim();
            if p.len() >= 4 && p.as_bytes()[..4].eq_ignore_ascii_case(b"TIME") {
                continue;
            }
            if let Some((k, v)) = p.split_once('=') {
                let key = k.trim();
                let val = v.trim();
                if !key.is_empty()
                    && !key.bytes().any(|b| b.is_ascii_whitespace())
                    && val.len() >= 3
                    && ((val.starts_with('\'') && val.ends_with('\''))
                        || (val.starts_with('"') && val.ends_with('"')))
                {
                    out.push((key.to_string(), val[1..val.len() - 1].to_string()));
                }
            }
        }
    }
    out
}

/// Lexes the device path that follows FROM (H5): whitespace inside backtick
/// quoted segments belongs to the path, so `` root.plant01.`inv 01` `` is
/// extracted whole instead of being truncated at the first space. Scanning
/// stops at the first whitespace outside backticks. An unterminated backtick
/// takes the entire remainder as the target — the authorization decision can
/// then only deny (or match a genuinely broader rule), never allow by
/// truncation.
fn scan_sql_target(s: &str) -> Option<&str> {
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let mut end = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'`' => match s[i + 1..].find('`') {
                Some(off) => {
                    i += 1 + off + 1;
                    end = i;
                }
                None => return Some(s),
            },
            c if c.is_ascii_whitespace() => break,
            _ => {
                i += 1;
                end = i;
            }
        }
    }
    if end == 0 {
        None
    } else {
        Some(&s[..end])
    }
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
                    // H7: sum/first/last/first_ts/last_ts mirror the
                    // rexdb-query values; buckets without data points
                    // (gap-filled) report them as null.
                    let (sum, first, last, first_ts, last_ts) = if p.count == 0 {
                        (
                            "null".to_string(),
                            "null".to_string(),
                            "null".to_string(),
                            "null".to_string(),
                            "null".to_string(),
                        )
                    } else {
                        (
                            p.sum.to_string(),
                            p.first.to_string(),
                            p.last.to_string(),
                            p.first_ts.to_string(),
                            p.last_ts.to_string(),
                        )
                    };
                    format!(
                        r#"{{"bucket_ts":{},"count":{},"min":{},"max":{},"avg":{},"is_filled":{},"sum":{sum},"first":{first},"last":{last},"first_ts":{first_ts},"last_ts":{last_ts}}}"#,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_h5_sql_acl_target_backtick_paths() {
        // Backtick segment with a space must be extracted whole.
        let (priv_req, target) =
            extract_sql_acl_target("SELECT LAST(power_kw) FROM root.plant01.`inv 01`").unwrap();
        assert!(matches!(priv_req, Privilege::Read));
        assert_eq!(target, "root.plant01.`inv 01`");

        // With a trailing WHERE clause
        let (_, target) = extract_sql_acl_target(
            "SELECT LAST(power_kw) FROM root.plant01.`inv 01` WHERE time >= 100 AND time <= 200",
        )
        .unwrap();
        assert_eq!(target, "root.plant01.`inv 01`");

        // Multiple backtick segments and mixed unquoted segments
        let (_, target) =
            extract_sql_acl_target("SELECT AVG(x) FROM root.`plant 01`.inv02 WHERE time >= 1")
                .unwrap();
        assert_eq!(target, "root.`plant 01`.inv02");

        // DELETE targets use the Delete privilege
        let (priv_req, target) =
            extract_sql_acl_target("DELETE FROM root.plant01.`inv 01` WHERE time >= 1 AND time <= 2")
                .unwrap();
        assert!(matches!(priv_req, Privilege::Delete));
        assert_eq!(target, "root.plant01.`inv 01`");

        // Plain unquoted paths behave exactly as before
        let (_, target) = extract_sql_acl_target("SELECT LAST(x) FROM root.a.b").unwrap();
        assert_eq!(target, "root.a.b");

        // Unterminated backtick: the whole remainder becomes the target
        // (authorization can then only deny, never allow via truncation).
        let (_, target) =
            extract_sql_acl_target("SELECT LAST(x) FROM root.plant01.`inv 01 WHERE time >= 1")
                .unwrap();
        assert_eq!(target, "root.plant01.`inv 01 WHERE time >= 1");

        // Missing target after FROM is an error
        assert!(extract_sql_acl_target("SELECT LAST(x) FROM   ").is_err());
        assert!(extract_sql_acl_target("SELECT LAST(x)").is_err());
    }

    #[test]
    fn test_h9_compaction_telemetry_counts_and_reports_failures() {
        let tele = CompactionTelemetry::default();

        // Before any attempt: never ran, no duration, no error.
        let json = tele.metrics_json();
        assert!(json.contains(r#""compaction_total":0"#), "json={json}");
        assert!(json.contains(r#""compaction_failed_total":0"#), "json={json}");
        assert!(json.contains(r#""compaction_last_duration_ms":null"#), "json={json}");
        assert!(json.contains(r#""compaction_last_status":"never""#), "json={json}");
        assert!(json.contains(r#""compaction_last_error":null"#), "json={json}");

        // A failed attempt is counted, keeps the error text and marks the status.
        tele.record(
            Duration::from_millis(12),
            &Err(RexError::InvalidArgument("compaction boom".into())),
        );
        let json = tele.metrics_json();
        assert!(json.contains(r#""compaction_total":1"#), "json={json}");
        assert!(json.contains(r#""compaction_failed_total":1"#), "json={json}");
        assert!(json.contains(r#""compaction_last_status":"failed""#), "json={json}");
        assert!(json.contains(r#""compaction_last_error":"Invalid argument: compaction boom""#), "json={json}");
        assert!(!json.contains(r#""compaction_last_duration_ms":null"#), "json={json}");

        // A subsequent success updates the last status but keeps the failure count.
        tele.record(Duration::from_millis(3), &Ok(CompactionStats::default()));
        let json = tele.metrics_json();
        assert!(json.contains(r#""compaction_total":2"#), "json={json}");
        assert!(json.contains(r#""compaction_failed_total":1"#), "json={json}");
        assert!(json.contains(r#""compaction_last_status":"ok""#), "json={json}");
        assert!(json.contains(r#""compaction_last_error":"Invalid argument: compaction boom""#), "json={json}");
    }

    #[test]
    fn test_h10_request_classification_and_counters() {
        // SQL-shape classification
        let cat = |sql: &str| classify_sql(sql);
        assert_eq!(cat("SELECT LAST(x) FROM root.a"), RequestCategory::QueryLast);
        assert_eq!(cat(" select last(x) from root.a "), RequestCategory::QueryLast);
        assert_eq!(
            cat("SELECT SUM(x) FROM root.a WHERE time >= 1 AND time <= 2 GROUP BY TIME(15m)"),
            RequestCategory::QueryRollup
        );
        assert_eq!(cat("SELECT COUNTER_DELTA(x) FROM root.a WHERE time >= 1 AND time <= 2 GROUP BY TIME(15m)"), RequestCategory::QueryRollup);
        assert_eq!(cat("SELECT INTEGRAL(x) FROM root.a WHERE time >= 1 AND time <= 2"), RequestCategory::QueryRange);
        assert_eq!(cat("DELETE FROM root.a WHERE time >= 1 AND time <= 2;"), RequestCategory::QueryRange);
        assert_eq!(cat("SELECT LAST(x)"), RequestCategory::QueryLast);
        assert_eq!(cat("SELECT FOO(x) FROM root.a"), RequestCategory::QueryOther);
        assert_eq!(cat(""), RequestCategory::QueryOther);
        assert_eq!(
            classify_request(&HttpRequest {
                method: "POST".into(),
                path: "/api/v1/write/ilp".into(),
                query: HashMap::new(),
                headers: HashMap::new(),
                body: String::new(),
            }),
            RequestCategory::WriteIlp
        );
        assert_eq!(
            classify_request(&HttpRequest {
                method: "POST".into(),
                path: "/api/v1/admin/compact".into(),
                query: HashMap::new(),
                headers: HashMap::new(),
                body: String::new(),
            }),
            RequestCategory::Admin
        );
        assert_eq!(
            classify_request(&HttpRequest {
                method: "GET".into(),
                path: "/health".into(),
                query: HashMap::new(),
                headers: HashMap::new(),
                body: String::new(),
            }),
            RequestCategory::Other
        );

        // Counter accumulation and JSON shape
        let counters = RequestCounters::default();
        counters.record(RequestCategory::WriteIlp, false);
        counters.record(RequestCategory::WriteIlp, true);
        counters.record(RequestCategory::Admin, true);
        counters.record(RequestCategory::Admin, false);
        counters.record(RequestCategory::Other, false);
        let json = counters.metrics_json();
        assert_eq!(
            json,
            r#""requests_total":{"total":5,"write_ilp":2,"query_last":0,"query_rollup":0,"query_range":0,"query_other":0,"admin":2,"other":1},"requests_failed_total":{"total":2,"write_ilp":1,"query_last":0,"query_rollup":0,"query_range":0,"query_other":0,"admin":1,"other":0}"#,
            "json={json}"
        );
    }

    #[test]
    fn test_f0_1_map_engine_error_http_status_codes() {
        assert_eq!(
            map_engine_error(&RexError::InvalidArgument("bad syntax".into())),
            (400, "Bad Request")
        );
        assert_eq!(
            map_engine_error(&RexError::SchemaMismatch("missing col".into())),
            (400, "Bad Request")
        );
        assert_eq!(
            map_engine_error(&RexError::MemoryLimitExceeded {
                pool: "QueryExecution".into(),
                requested: 100,
                available: 0,
            }),
            (503, "Service Unavailable")
        );
        assert_eq!(
            map_engine_error(&RexError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "missing rxf"
            ))),
            (500, "Internal Server Error")
        );
        assert_eq!(
            map_engine_error(&RexError::ChecksumMismatch {
                expected: 1,
                actual: 2,
            }),
            (500, "Internal Server Error")
        );
        assert_eq!(
            map_engine_error(&RexError::InvalidFormat("bad footer".into())),
            (500, "Internal Server Error")
        );
        assert_eq!(
            map_engine_error(&RexError::Encoding("enc".into())),
            (500, "Internal Server Error")
        );
        assert_eq!(
            map_engine_error(&RexError::Decoding("dec".into())),
            (500, "Internal Server Error")
        );
    }

    #[test]
    fn test_f6_maintenance_thread_name_and_admin_full_compact() {
        use std::io::{Read, Write};

        let dir = std::env::temp_dir().join("rexdb_f6_server_thread_and_admin_compact");
        let _ = std::fs::remove_dir_all(&dir);

        let engine = Arc::new(RexEngine::open(&dir, rexdb_storage::EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());

        // 1. Spawn server with maintenance thread enabled and verify its explicit thread name
        //    is "rexdb-compact" (<= 15 bytes for Linux prctl PR_SET_NAME / /proc/<pid>/task/*/comm).
        let cfg = ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            compact_interval_secs: Some(3600),
            ..Default::default()
        };
        let handle = RexServer::new(Arc::clone(&engine), auth, cfg)
            .spawn()
            .unwrap();
        let maint_name = handle
            .maint_handle
            .as_ref()
            .expect("maintenance thread should be spawned")
            .thread()
            .name()
            .expect("maintenance thread must have an explicit name");
        assert_eq!(maint_name, "rexdb-compact");
        assert!(maint_name.len() <= 15);

        // 2. Create 1 large file + 1 small file where tiered compact() is a no-op,
        //    then verify POST /api/v1/admin/compact triggers full compaction (2 -> 1 file).
        let tpl = engine
            .register_template("pv", vec![ColumnSchema::new(0, "p", DataType::Float64)])
            .unwrap();
        engine.register_device(1, tpl, "root.srv.inv01").unwrap();
        let base_ts: i64 = 1_765_843_200_000;

        let ts_big: Vec<i64> = (0..4000i64).map(|i| base_ts + i * 1_000).collect();
        let v_big: Vec<f64> = (0..4000i64)
            .map(|i| ((i * 29) % 777) as f64 + 0.125)
            .collect();
        engine
            .write_batch("root.srv.inv01", ts_big, vec![(0, ColumnData::Float64(v_big))])
            .unwrap();
        engine.flush().unwrap();

        engine
            .write_batch(
                "root.srv.inv01",
                vec![base_ts + 5_000_000, base_ts + 5_001_000],
                vec![(0, ColumnData::Float64(vec![1.0, 2.0]))],
            )
            .unwrap();
        engine.flush().unwrap();
        assert_eq!(engine.active_file_count(), 2);

        // Background tiered compact() skips rewriting the large file for 1 tiny file.
        let tiered = engine.compact().unwrap();
        assert_eq!(tiered.input_files, 0);
        assert_eq!(engine.active_file_count(), 2);

        // Manual POST /api/v1/admin/compact runs full compaction and collapses 2 -> 1 file.
        let mut stream = TcpStream::connect(handle.addr()).unwrap();
        let req = "POST /api/v1/admin/compact HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        stream.write_all(req.as_bytes()).unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "resp={resp}");
        assert!(resp.contains(r#""input_files":2"#), "resp={resp}");
        assert!(resp.contains(r#""output_files":1"#), "resp={resp}");
        assert_eq!(engine.active_file_count(), 1);

        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_a2_2_prometheus_label_escaping() {
        assert_eq!(prom_escape_label_value("simple_route"), "simple_route");
        assert_eq!(
            prom_escape_label_value("a\\b\"c\nd"),
            "a\\\\b\\\"c\\nd"
        );
    }
}
