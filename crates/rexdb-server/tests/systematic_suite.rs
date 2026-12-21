use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rexdb_common::{ColumnSchema, DataType};
use rexdb_file::{ColumnData, RollupGranularity};
use rexdb_query::{FillPolicy, QueryEngine, QueryResult};
use rexdb_schema::{
    validate_device_path, validate_segment, AclRule, AclScope, AuthStore, Privilege, SchemaConfig,
};
use rexdb_server::http::base64_encode;
use rexdb_server::{parse_config_str, RexServer, ServerConfig};
use rexdb_storage::{ClockSkewConfig, DiskMode, EngineConfig, RexEngine};

fn fresh_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rexdb_sys_{tag}"));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn send_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    basic_auth: Option<(&str, &str)>,
    body: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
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
    let _ = stream.read_to_string(&mut resp);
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

fn send_raw_http(addr: SocketAddr, raw: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.write_all(raw.as_bytes());
    let _ = stream.flush();
    let mut resp = String::new();
    let _ = stream.read_to_string(&mut resp);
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

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn find_first_file_with_ext(dir: &Path, ext: &str) -> Option<PathBuf> {
    let entries = fs::read_dir(dir).ok()?;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if let Some(found) = find_first_file_with_ext(&path, ext) {
                return Some(found);
            }
        } else if path.extension().and_then(|s| s.to_str()) == Some(ext) {
            return Some(path);
        }
    }
    None
}

/// Module 1: Path & identifier backtick escaping, 65,535 column ceiling, dynamic column append,
/// persistence across restart, and Table-model tag-order invariance.
#[test]
fn sys_01_path_escaping_and_schema_boundaries() {
    // 1.1 Valid bare & backtick-escaped segments and device paths
    assert!(validate_segment("test01").is_ok());
    assert!(validate_segment("Dev_A1").is_ok());
    assert!(validate_segment("`rt@1`").is_ok());
    assert!(validate_segment("`a.b/c#1`").is_ok());
    assert!(validate_segment("`中文测点@1`").is_ok());

    assert!(validate_device_path("root.test01.dev_01").is_ok());
    assert!(validate_device_path("root.test01.`rt@1`").is_ok());
    assert!(validate_device_path("root.`site.01`.`inv#A/1`").is_ok());
    assert!(validate_device_path("tbl::pv_plant/station=st01/inv=inv01").is_ok());

    // 1.2 Illegal segments and device paths
    assert!(validate_segment("").is_err());
    assert!(validate_segment("rt@1").is_err());
    assert!(validate_segment("dev-01").is_err());
    assert!(validate_segment("`unclosed").is_err());
    assert!(validate_segment("``").is_err());
    assert!(validate_segment("a`b`").is_err());

    assert!(validate_device_path("").is_err());
    assert!(validate_device_path("root..a").is_err());
    assert!(validate_device_path(".root.a").is_err());
    assert!(validate_device_path("root.a.").is_err());
    assert!(validate_device_path("root.test01.rt@1").is_err());
    assert!(validate_device_path("root.`unclosed.a").is_err());

    // 1.3 Default column limit is 65,535 (> old 2048 ceiling)
    assert_eq!(SchemaConfig::default().max_columns_per_template, 65_535);

    // 1.4 Verify >2048 columns (e.g. 3000) work cleanly
    let dir_big = fresh_dir("01_big_tpl");
    {
        let eng = RexEngine::open(&dir_big, EngineConfig::default()).unwrap();
        let cols: Vec<ColumnSchema> = (0..3000u16)
            .map(|i| ColumnSchema::new(i, format!("m_{i}"), DataType::Float64))
            .collect();
        let tpl_id = eng.register_template("big_3000", cols).unwrap();
        let dev = eng
            .register_device(1, tpl_id, "root.plant1.`big@dev`")
            .unwrap();
        assert_eq!(dev.path, "root.plant1.`big@dev`");
    }
    let _ = fs::remove_dir_all(&dir_big);

    // 1.5 Dynamic add_columns + max_columns_per_template boundary + duplicate rejection + restart persistence
    let dir_cap = fresh_dir("01_cap_append");
    let cfg = EngineConfig {
        schema_config: SchemaConfig {
            max_columns_per_template: 4,
            ..Default::default()
        },
        ..Default::default()
    };
    {
        let eng = RexEngine::open(&dir_cap, cfg.clone()).unwrap();
        let tpl_id = eng
            .register_template(
                "small_tpl",
                vec![
                    ColumnSchema::new(0, "c0", DataType::Float64),
                    ColumnSchema::new(1, "c1", DataType::String),
                ],
            )
            .unwrap();
        eng.register_device(1, tpl_id, "root.test01.`rt@1`")
            .unwrap();

        // Append 2 more -> reaches ceiling 4
        let added = eng
            .add_columns(
                "root.test01.`rt@1`",
                &[
                    ("c2".to_string(), DataType::Float64),
                    ("`c@3`".to_string(), DataType::Int64),
                ],
            )
            .unwrap();
        assert_eq!(added.len(), 2);
        assert_eq!(added[0].id, 2);
        assert_eq!(added[1].id, 3);

        // Exceeding 4 -> must fail
        assert!(eng
            .add_columns("root.test01.`rt@1`", &[("c4".to_string(), DataType::Float64)])
            .is_err());

        // Duplicate column with same type is idempotent (0 newly added); conflicting type must fail
        let idem = eng
            .add_columns("root.test01.`rt@1`", &[("c0".to_string(), DataType::Float64)])
            .unwrap();
        assert!(idem.is_empty());
        assert!(eng
            .add_columns("root.test01.`rt@1`", &[("c0".to_string(), DataType::Int64)])
            .is_err());

        // Illegal unescaped column name -> must fail
        assert!(eng
            .add_columns(
                "root.test01.`rt@1`",
                &[("bad@col".to_string(), DataType::Float64)]
            )
            .is_err());
    }
    // Reopen and verify appended columns persisted in schema.wal
    {
        let eng = RexEngine::open(&dir_cap, cfg).unwrap();
        assert_eq!(
            eng.resolve_column_schema("root.test01.`rt@1`", "c2")
                .unwrap()
                .data_type,
            DataType::Float64
        );
        assert_eq!(
            eng.resolve_column_schema("root.test01.`rt@1`", "`c@3`")
                .unwrap()
                .data_type,
            DataType::Int64
        );
    }
    let _ = fs::remove_dir_all(&dir_cap);

    // 1.6 Table-model tag-order invariance via HTTP ILP
    let dir_tbl = fresh_dir("01_tag_order");
    let eng = Arc::new(RexEngine::open(&dir_tbl, EngineConfig::default()).unwrap());
    eng.register_table(
        "pv_plant",
        vec!["station".into(), "inv".into()],
        vec![ColumnSchema::new(0, "power_kw", DataType::Float64)],
    )
    .unwrap();
    let auth = Arc::new(AuthStore::open(&dir_tbl).unwrap());
    let handle = RexServer::new(
        Arc::clone(&eng),
        auth,
        ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            ..Default::default()
        },
    )
    .spawn()
    .unwrap();

    // Write with reversed tag order (inv before station) and canonical order (station before inv)
    let ilp = "pv_plant,inv=inv01,station=st01 power_kw=10.5 1700000001000\n\
               pv_plant,station=st01,inv=inv01 power_kw=20.5 1700000002000\n";
    let (code, body) = send_http(handle.addr(), "POST", "/api/v1/write/ilp", None, ilp);
    assert_eq!(code, 200, "body={body}");
    assert!(body.contains(r#""written_points":2"#), "body={body}");

    // Query with either tag order must resolve to the same canonical device & both points
    let col_id = eng
        .resolve_column_id("tbl::pv_plant/station=st01/inv=inv01", "power_kw")
        .unwrap();
    let (ts, data) = eng
        .query_range(
            "tbl::pv_plant/inv=inv01/station=st01",
            col_id,
            1_700_000_000_000,
            1_700_000_010_000,
        )
        .unwrap();
    assert_eq!(ts, vec![1_700_000_001_000, 1_700_000_002_000]);
    assert_eq!(data, ColumnData::Float64(vec![10.5, 20.5]));

    handle.shutdown();
    let _ = fs::remove_dir_all(&dir_tbl);
}

/// Module 2: Type auto-inference (Float64/String only, never Float32), explicit Int64/Bool,
/// strict zero-padding prohibition across MemTable/Flush/Compaction, and explicit 0.0 preservation.
#[test]
fn sys_02_type_inference_no_zero_padding_and_explicit_zero() {
    let dir = fresh_dir("02_type_no_zero");
    let eng = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
    let auth = Arc::new(AuthStore::open(&dir).unwrap());
    let handle = RexServer::new(
        Arc::clone(&eng),
        auth,
        ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            ..Default::default()
        },
    )
    .spawn()
    .unwrap();

    // Auto-inference & sparse column writes with explicit 0.0
    let batch1 = "\
        root.sys02.`dev@1` power=12.5,count=100,status=\"OK\",seq=42i,online=true 1700000001000\n\
        root.sys02.`dev@1` voltage=220.0 1700000002000\n\
        root.sys02.`dev@1` power=0.0 1700000003000\n";
    let (code, body) = send_http(handle.addr(), "POST", "/api/v1/write/ilp", None, batch1);
    assert_eq!(code, 200, "body={body}");
    assert!(body.contains(r#""written_points":3"#), "body={body}");

    // Verify inferred & explicit types (never Float32)
    let dev = "root.sys02.`dev@1`";
    assert_eq!(
        eng.resolve_column_schema(dev, "power").unwrap().data_type,
        DataType::Float64
    );
    assert_eq!(
        eng.resolve_column_schema(dev, "count").unwrap().data_type,
        DataType::Float64
    );
    assert_eq!(
        eng.resolve_column_schema(dev, "status").unwrap().data_type,
        DataType::String
    );
    assert_eq!(
        eng.resolve_column_schema(dev, "seq").unwrap().data_type,
        DataType::Int64
    );
    assert_eq!(
        eng.resolve_column_schema(dev, "online").unwrap().data_type,
        DataType::Boolean
    );
    assert_eq!(
        eng.resolve_column_schema(dev, "voltage").unwrap().data_type,
        DataType::Float64
    );

    let power_id = eng.resolve_column_id(dev, "power").unwrap();
    let voltage_id = eng.resolve_column_id(dev, "voltage").unwrap();
    let count_id = eng.resolve_column_id(dev, "count").unwrap();

    // Check BEFORE flush (MemTable): strictly no 0-padding at missing timestamps, explicit 0.0 kept
    let (p_ts, p_val) = eng
        .query_range(dev, power_id, 1_700_000_000_000, 1_700_000_010_000)
        .unwrap();
    assert_eq!(p_ts, vec![1_700_000_001_000, 1_700_000_003_000]);
    assert_eq!(p_val, ColumnData::Float64(vec![12.5, 0.0]));

    let (v_ts, v_val) = eng
        .query_range(dev, voltage_id, 1_700_000_000_000, 1_700_000_010_000)
        .unwrap();
    assert_eq!(v_ts, vec![1_700_000_002_000]);
    assert_eq!(v_val, ColumnData::Float64(vec![220.0]));

    let (c_ts, c_val) = eng
        .query_range(dev, count_id, 1_700_000_000_000, 1_700_000_010_000)
        .unwrap();
    assert_eq!(c_ts, vec![1_700_000_001_000]);
    assert_eq!(c_val, ColumnData::Float64(vec![100.0]));

    // Flush batch1, write a second sparse batch, flush again, and compact
    eng.flush().unwrap();
    let batch2 = "root.sys02.`dev@1` voltage=221.5 1700000004000\n";
    let (code, body) = send_http(handle.addr(), "POST", "/api/v1/write/ilp", None, batch2);
    assert_eq!(code, 200, "body={body}");
    eng.flush().unwrap();
    eng.compact().unwrap();

    // Check AFTER flush + compaction: still zero 0-padding and explicit 0.0 preserved
    let (p_ts2, p_val2) = eng
        .query_range(dev, power_id, 1_700_000_000_000, 1_700_000_010_000)
        .unwrap();
    assert_eq!(p_ts2, vec![1_700_000_001_000, 1_700_000_003_000]);
    assert_eq!(p_val2, ColumnData::Float64(vec![12.5, 0.0]));

    let (v_ts2, v_val2) = eng
        .query_range(dev, voltage_id, 1_700_000_000_000, 1_700_000_010_000)
        .unwrap();
    assert_eq!(v_ts2, vec![1_700_000_002_000, 1_700_000_004_000]);
    assert_eq!(v_val2, ColumnData::Float64(vec![220.0, 221.5]));

    handle.shutdown();
    let _ = fs::remove_dir_all(&dir);
}

/// Module 2 (continued): Type-conflict rejection with partial-success batch isolation,
/// all-invalid 400 response, `?replace_type=true` purge-and-rewrite, and restart persistence.
#[test]
fn sys_03_type_conflict_partial_isolation_and_replace_roundtrip() {
    let dir = fresh_dir("03_conflict_replace");
    {
        let eng = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir).unwrap());
        let handle = RexServer::new(
            Arc::clone(&eng),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();

        // Seed dev1.temp as Float64 and flush to .rxf so old-type data exists on disk
        let (code, body) = send_http(
            handle.addr(),
            "POST",
            "/api/v1/write/ilp",
            None,
            "root.sys03.dev1 temp=25.5,note=\"seed\" 1700000001000\n",
        );
        assert_eq!(code, 200, "body={body}");
        eng.flush().unwrap();

        // Mixed batch: 2 valid lines + 1 type-conflict line + 1 malformed syntax line
        let mixed = "\
            root.sys03.dev1 temp=26.5 1700000002000\n\
            root.sys03.dev1 temp=\"wrong_string\" 1700000003000\n\
            not_a_valid_ilp_line_missing_fields\n\
            root.sys03.dev2 temp=30.0 1700000002000\n";
        let (code, body) = send_http(handle.addr(), "POST", "/api/v1/write/ilp", None, mixed);
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains(r#""written_points":2"#), "body={body}");
        assert!(body.contains(r#""line":2"#), "body={body}");
        assert!(body.contains(r#""line":3"#), "body={body}");

        // Verify valid lines were written and conflicting line was rejected
        let temp_id = eng.resolve_column_id("root.sys03.dev1", "temp").unwrap();
        let (ts, vals) = eng
            .query_range("root.sys03.dev1", temp_id, 1_700_000_000_000, 1_700_000_010_000)
            .unwrap();
        assert_eq!(ts, vec![1_700_000_001_000, 1_700_000_002_000]);
        assert_eq!(vals, ColumnData::Float64(vec![25.5, 26.5]));

        let d2_id = eng.resolve_column_id("root.sys03.dev2", "temp").unwrap();
        let (ts2, vals2) = eng
            .query_range("root.sys03.dev2", d2_id, 1_700_000_000_000, 1_700_000_010_000)
            .unwrap();
        assert_eq!(ts2, vec![1_700_000_002_000]);
        assert_eq!(vals2, ColumnData::Float64(vec![30.0]));

        // All-invalid batch -> HTTP 400 with written_points = 0
        let all_bad = "root.sys03.dev1 temp=\"still_wrong\" 1700000003500\n";
        let (code, body) = send_http(handle.addr(), "POST", "/api/v1/write/ilp", None, all_bad);
        assert_eq!(code, 400, "body={body}");
        assert!(body.contains(r#""written_points":0"#), "body={body}");

        // Now write with ?replace_type=true: must purge old Float64 values (MemTable + .rxf) and switch to String
        let replace_line = "root.sys03.dev1 temp=\"recovered_mode\" 1700000004000\n";
        let (code, body) = send_http(
            handle.addr(),
            "POST",
            "/api/v1/write/ilp?replace_type=true",
            None,
            replace_line,
        );
        assert_eq!(code, 200, "body={body}");
        assert!(body.contains(r#""written_points":1"#), "body={body}");

        assert_eq!(
            eng.resolve_column_schema("root.sys03.dev1", "temp")
                .unwrap()
                .data_type,
            DataType::String
        );
        let (ts_after, vals_after) = eng
            .query_range("root.sys03.dev1", temp_id, 1_700_000_000_000, 1_700_000_010_000)
            .unwrap();
        assert_eq!(ts_after, vec![1_700_000_004_000]);
        assert_eq!(vals_after, ColumnData::String(vec!["recovered_mode".into()]));

        // Unrelated column `note` on dev1 must remain intact
        let note_id = eng.resolve_column_id("root.sys03.dev1", "note").unwrap();
        let (n_ts, n_vals) = eng
            .query_range("root.sys03.dev1", note_id, 1_700_000_000_000, 1_700_000_010_000)
            .unwrap();
        assert_eq!(n_ts, vec![1_700_000_001_000]);
        assert_eq!(n_vals, ColumnData::String(vec!["seed".into()]));

        handle.shutdown();
    }

    // Reopen engine from disk and verify no old-type resurrection after WAL/schema replay
    {
        let eng = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let schema = eng.resolve_column_schema("root.sys03.dev1", "temp").unwrap();
        assert_eq!(schema.data_type, DataType::String);
        let (ts, vals) = eng
            .query_range(
                "root.sys03.dev1",
                schema.id,
                1_700_000_000_000,
                1_700_000_010_000,
            )
            .unwrap();
        assert_eq!(ts, vec![1_700_000_004_000]);
        assert_eq!(vals, ColumnData::String(vec!["recovered_mode".into()]));
    }
    let _ = fs::remove_dir_all(&dir);
}

/// Module 3: Out-of-order writes, same-timestamp overwrite, multi-day partition splitting,
/// and ClockSkewGuard rejection of 1970/far-future timestamps.
#[test]
fn sys_04_time_semantics_ooo_overwrite_clock_skew_and_partitions() {
    // 4.1 OOO + same-ts overwrite + multi-day partitions
    let dir = fresh_dir("04_time_ooo");
    let eng = RexEngine::open(&dir, EngineConfig::default()).unwrap();
    let tpl_id = eng
        .register_template("t", vec![ColumnSchema::new(0, "v", DataType::Float64)])
        .unwrap();
    eng.register_device(1, tpl_id, "root.sys04.d1").unwrap();

    let day0 = 1_700_000_000_000i64;
    let day1 = day0 + 86_400_000;
    let day2 = day0 + 2 * 86_400_000;

    // In-order write across day0 & day1
    eng.write_batch(
        "root.sys04.d1",
        vec![day0 + 1000, day0 + 3000, day1 + 1000],
        vec![(0, ColumnData::Float64(vec![1.0, 3.0, 10.0]))],
    )
    .unwrap();
    eng.flush().unwrap();

    // Out-of-order write + overwrite day0+3000 (3.0 -> 33.0) + new partition day2
    eng.write_batch(
        "root.sys04.d1",
        vec![day0 + 2000, day0 + 3000, day2 + 500],
        vec![(0, ColumnData::Float64(vec![2.0, 33.0, 20.0]))],
    )
    .unwrap();

    let (ts_pre, val_pre) = eng.query_range("root.sys04.d1", 0, day0, day2 + 1000).unwrap();
    assert_eq!(
        ts_pre,
        vec![day0 + 1000, day0 + 2000, day0 + 3000, day1 + 1000, day2 + 500]
    );
    assert_eq!(val_pre, ColumnData::Float64(vec![1.0, 2.0, 33.0, 10.0, 20.0]));

    eng.flush().unwrap();
    eng.compact().unwrap();

    let (ts_post, val_post) = eng
        .query_range("root.sys04.d1", 0, day0, day2 + 1000)
        .unwrap();
    assert_eq!(ts_post, ts_pre);
    assert_eq!(val_post, val_pre);
    let _ = fs::remove_dir_all(&dir);

    // 4.2 ClockSkewGuard enabled
    let dir_skew = fresh_dir("04_clock_skew");
    let cfg = EngineConfig {
        clock_skew: ClockSkewConfig {
            enabled: true,
            max_past_ms: 86_400_000, // 1 day past
            max_future_ms: 60_000,   // 1 min future
        },
        ..Default::default()
    };
    let eng_skew = RexEngine::open(&dir_skew, cfg).unwrap();
    let tpl_id = eng_skew
        .register_template("t", vec![ColumnSchema::new(0, "v", DataType::Float64)])
        .unwrap();
    eng_skew
        .register_device(1, tpl_id, "root.sys04.skew")
        .unwrap();

    let now = now_unix_ms();
    // Valid current timestamp -> Ok
    assert!(eng_skew
        .write_batch(
            "root.sys04.skew",
            vec![now],
            vec![(0, ColumnData::Float64(vec![1.0]))],
        )
        .is_ok());

    // 1970 RTC battery loss -> Err
    assert!(eng_skew
        .write_batch(
            "root.sys04.skew",
            vec![1_000],
            vec![(0, ColumnData::Float64(vec![2.0]))],
        )
        .is_err());

    // Far future (+1 hour) -> Err
    assert!(eng_skew
        .write_batch(
            "root.sys04.skew",
            vec![now + 3_600_000],
            vec![(0, ColumnData::Float64(vec![3.0]))],
        )
        .is_err());

    let _ = fs::remove_dir_all(&dir_skew);
}

/// Module 4: Energy query semantics (LAST, 15m AVG + FILL policies, COUNTER_DELTA with meter
/// rollover, INTEGRAL trapezoidal check) and illegal SQL rejection via HTTP `/api/v1/query`.
#[test]
fn sys_05_query_engine_energy_semantics_and_illegal_sql() {
    let dir = fresh_dir("05_query_energy");
    let eng = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
    let tpl_id = eng
        .register_template(
            "meter_tpl",
            vec![
                ColumnSchema::new(0, "power", DataType::Float64),
                ColumnSchema::new(1, "energy", DataType::Float64),
            ],
        )
        .unwrap();
    eng.register_device(1, tpl_id, "root.sys05.inv1").unwrap();

    // Base aligned to UTC+8 00:00:00 (15m = 900_000 ms)
    let base = 1_765_814_400_000i64;
    let m15 = 900_000i64;

    // Write bucket 0 (100.0) and bucket 2 (200.0), intentionally leaving bucket 1 empty to test FILL
    eng.write_batch(
        "root.sys05.inv1",
        vec![base + 1_000, base + 2 * m15 + 1_000],
        vec![(0, ColumnData::Float64(vec![100.0, 200.0]))],
    )
    .unwrap();

    // Write cumulative energy meter with rollover at 10,000:
    // bucket 0: 9900 -> 9980 (delta 80), bucket 1: 50 (rollover from 9980 across 10000 -> delta 70)
    eng.write_batch(
        "root.sys05.inv1",
        vec![base + 1_000, base + 60_000, base + m15 + 1_000],
        vec![(1, ColumnData::Float64(vec![9900.0, 9980.0, 50.0]))],
    )
    .unwrap();
    eng.flush().unwrap();

    let qe = QueryEngine::new(&eng);

    // 5.1 FILL policies on 3 buckets [base, base + 2*m15 + 1000]
    let c_none = qe
        .query_energy_curve(
            "root.sys05.inv1",
            0,
            RollupGranularity::FifteenMin,
            base,
            base + 2 * m15 + 1_000,
            FillPolicy::None,
        )
        .unwrap();
    assert_eq!(c_none.len(), 2);

    let c_prev = qe
        .query_energy_curve(
            "root.sys05.inv1",
            0,
            RollupGranularity::FifteenMin,
            base,
            base + 2 * m15 + 1_000,
            FillPolicy::Previous,
        )
        .unwrap();
    assert_eq!(c_prev.len(), 3);
    assert!((c_prev[1].avg - 100.0).abs() < 1e-6);
    assert!(c_prev[1].is_filled);

    let c_lin = qe
        .query_energy_curve(
            "root.sys05.inv1",
            0,
            RollupGranularity::FifteenMin,
            base,
            base + 2 * m15 + 1_000,
            FillPolicy::Linear,
        )
        .unwrap();
    assert_eq!(c_lin.len(), 3);
    assert!((c_lin[1].avg - 150.0).abs() < 1e-6);
    assert!(c_lin[1].is_filled);

    let c_zero = qe
        .query_energy_curve(
            "root.sys05.inv1",
            0,
            RollupGranularity::FifteenMin,
            base,
            base + 2 * m15 + 1_000,
            FillPolicy::Zero,
        )
        .unwrap();
    assert_eq!(c_zero.len(), 3);
    assert!((c_zero[1].avg - 0.0).abs() < 1e-6);
    assert!(c_zero[1].is_filled);

    // 5.2 COUNTER_DELTA with meter rollover modulus = 10000.0
    let deltas = qe
        .query_counter_delta(
            "root.sys05.inv1",
            1,
            RollupGranularity::FifteenMin,
            base,
            base + 2 * m15,
            Some(10_000.0),
        )
        .unwrap();
    assert_eq!(deltas.len(), 2);
    assert!((deltas[0].delta - 80.0).abs() < 1e-6);
    assert!(!deltas[0].reset_detected);
    assert!((deltas[1].delta - 70.0).abs() < 1e-6);
    assert!(deltas[1].reset_detected);

    // 5.3 INTEGRAL trapezoidal check: linear power from 100.0 to 200.0 over 30m (0.5h) => avg 150.0 * 0.5h = 75.0
    let integral_val = qe
        .query_integral("root.sys05.inv1", 0, base, base + 2 * m15 + 1_000)
        .unwrap();
    assert!((integral_val - 75.0).abs() < 1e-3, "integral={integral_val}");

    // SQL parity check
    match qe
        .execute_sql(&format!(
            "SELECT INTEGRAL(power) FROM root.sys05.inv1 WHERE time >= {base} AND time <= {}",
            base + 2 * m15 + 1_000
        ))
        .unwrap()
    {
        QueryResult::Integral(v) => assert!((v - integral_val).abs() < 1e-9),
        other => panic!("Expected QueryResult::Integral, got {other:?}"),
    }

    // 5.4 HTTP SQL illegal queries must return 400 cleanly (never 500 or panic)
    let auth = Arc::new(AuthStore::open(&dir).unwrap());
    let handle = RexServer::new(
        Arc::clone(&eng),
        auth,
        ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            ..Default::default()
        },
    )
    .spawn()
    .unwrap();

    for bad_sql in [
        "",
        "DROP TABLE root.sys05.inv1",
        "SELECT * FROM",
        "SELECT LAST(no_such_col) FROM root.sys05.inv1",
        "SELECT LAST(power) FROM root.sys05.nonexistent",
        "SELECT AVG(power) FROM root.sys05.inv1 WHERE time >= 0 AND time <= 100 GROUP BY TIME(0m)",
        "SELECT AVG(power) FROM root.sys05.inv1 WHERE time >= 0 AND time <= 100 GROUP BY TIME(-5m)",
        "SELECT AVG(power) FROM root.sys05.inv1 WHERE time >= 0 AND time <= 100 GROUP BY TIME(7x)",
    ] {
        let (code, body) = send_http(handle.addr(), "POST", "/api/v1/query", None, bad_sql);
        assert_eq!(code, 400, "sql='{bad_sql}' got {code} body={body}");
    }
    // v0.2.0 A1.2: custom window 7m is now valid
    let (code, body) = send_http(
        handle.addr(),
        "POST",
        "/api/v1/query",
        None,
        "SELECT AVG(power) FROM root.sys05.inv1 WHERE time >= 0 AND time <= 100 GROUP BY TIME(7m)",
    );
    assert_eq!(code, 200, "7m custom window should succeed: body={body}");

    handle.shutdown();
    let _ = fs::remove_dir_all(&dir);
}

/// Module 5: Logical deletion tombstones + compaction purge, and 3-tier TTL reclamation
/// with monotonic `expired_watermark` anti-resurrection persisted across restarts.
#[test]
fn sys_06_delete_tombstones_and_ttl_anti_resurrection() {
    let dir = fresh_dir("06_delete_ttl");
    let t_old = 1_700_000_000_000i64;
    let t_new = t_old + 200_000_000; // > 2 days later (separate partition)

    {
        let eng = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl_id = eng
            .register_template("t", vec![ColumnSchema::new(0, "v", DataType::Float64)])
            .unwrap();
        eng.register_device(1, tpl_id, "root.sys06.d1").unwrap();

        eng.write_batch(
            "root.sys06.d1",
            vec![
                t_old + 1000,
                t_old + 2000,
                t_old + 3000,
                t_new + 1000,
                t_new + 2000,
                t_new + 3000,
                t_new + 4000,
            ],
            vec![(
                0,
                ColumnData::Float64(vec![1.0, 2.0, 3.0, 10.0, 20.0, 30.0, 40.0]),
            )],
        )
        .unwrap();
        eng.flush().unwrap();

        // Logical delete [t_new+2000, t_new+3000]
        eng.delete_range("root.sys06.d1", None, t_new + 2000, t_new + 3000)
            .unwrap();

        let (ts, vals) = eng
            .query_range("root.sys06.d1", 0, t_new, t_new + 5000)
            .unwrap();
        assert_eq!(ts, vec![t_new + 1000, t_new + 4000]);
        assert_eq!(vals, ColumnData::Float64(vec![10.0, 40.0]));

        // TTL reclamation: global TTL = 100_000_000 ms, now = t_new + 50_000_000 -> cutoff = t_new - 50_000_000
        // t_old partition is completely older than cutoff -> Tier 1 whole-file drop + Tier 3 watermark
        eng.set_global_ttl(Some(100_000_000));
        let reclaim = eng.reclaim_expired(t_new + 50_000_000).unwrap();
        assert!(
            reclaim.files_dropped >= 1 || reclaim.rows_purged >= 1,
            "reclaim={reclaim:?}"
        );
        assert!(reclaim.watermarks_updated >= 1);

        // Old partition data must be gone
        let (old_ts, _) = eng
            .query_range("root.sys06.d1", 0, t_old, t_old + 10_000)
            .unwrap();
        assert!(old_ts.is_empty());

        // Anti-resurrection: writing backdated data <= expired_watermark must fail
        assert!(eng
            .write_batch(
                "root.sys06.d1",
                vec![t_old + 5000],
                vec![(0, ColumnData::Float64(vec![99.0]))],
            )
            .is_err());

        // New partition non-deleted data remains intact
        let (new_ts, new_vals) = eng
            .query_range("root.sys06.d1", 0, t_new, t_new + 5000)
            .unwrap();
        assert_eq!(new_ts, vec![t_new + 1000, t_new + 4000]);
        assert_eq!(new_vals, ColumnData::Float64(vec![10.0, 40.0]));
    }

    // Reopen engine: tombstones and expired_watermark must persist
    {
        let eng = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        assert!(eng
            .write_batch(
                "root.sys06.d1",
                vec![t_old + 6000],
                vec![(0, ColumnData::Float64(vec![88.0]))],
            )
            .is_err());

        let (new_ts, new_vals) = eng
            .query_range("root.sys06.d1", 0, t_new, t_new + 5000)
            .unwrap();
        assert_eq!(new_ts, vec![t_new + 1000, t_new + 4000]);
        assert_eq!(new_vals, ColumnData::Float64(vec![10.0, 40.0]));
    }

    let _ = fs::remove_dir_all(&dir);
}

/// Module 6: Authentication, RBAC/ACL isolation, disabled users, console OFF by default,
/// per-tenant rate limiting (429), and HTTP protocol hardening against malformed requests.
#[test]
fn sys_07_auth_rbac_rate_limit_and_http_protocol_hardening() {
    let dir = fresh_dir("07_auth_http");
    let eng = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
    let auth = Arc::new(AuthStore::open(&dir).unwrap());

    auth.create_role("tenant_a_rw").unwrap();
    auth.grant_rule(
        "tenant_a_rw",
        AclRule {
            privilege: Privilege::Read,
            scope: AclScope::PathPrefix("root.tenantA".into()),
        },
    )
    .unwrap();
    auth.grant_rule(
        "tenant_a_rw",
        AclRule {
            privilege: Privilege::Write,
            scope: AclScope::PathPrefix("root.tenantA".into()),
        },
    )
    .unwrap();

    auth.create_role("tenant_b_ro").unwrap();
    auth.grant_rule(
        "tenant_b_ro",
        AclRule {
            privilege: Privilege::Read,
            scope: AclScope::PathPrefix("root.tenantB".into()),
        },
    )
    .unwrap();

    auth.create_role("superadmin").unwrap();
    auth.grant_rule(
        "superadmin",
        AclRule {
            privilege: Privilege::Admin,
            scope: AclScope::Global,
        },
    )
    .unwrap();

    auth.create_user("alice", "passA").unwrap();
    auth.grant_role("alice", "tenant_a_rw").unwrap();

    auth.create_user("bob", "passB").unwrap();
    auth.grant_role("bob", "tenant_b_ro").unwrap();

    auth.create_user("ghost", "passG").unwrap();
    auth.grant_role("ghost", "superadmin").unwrap();
    auth.set_user_disabled("ghost", true).unwrap();

    auth.create_user("admin", "adminpass").unwrap();
    auth.grant_role("admin", "superadmin").unwrap();

    // Pre-warm PBKDF2 cache so slow VMs never skew rate-limit window timing
    auth.authenticate("admin", "adminpass").unwrap();

    let handle = RexServer::new(
        Arc::clone(&eng),
        auth,
        ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            auth_enabled: true,
            console_enabled: false,
            max_requests_per_sec_per_tenant: Some(4),
            rate_limit_window: Duration::from_secs(10),
            ..Default::default()
        },
    )
    .spawn()
    .unwrap();
    let addr = handle.addr();

    // Console disabled by default -> 404
    let (code, _) = send_http(addr, "GET", "/", None, "");
    assert_eq!(code, 404);

    // Health endpoint accessible
    let (code, body) = send_http(addr, "GET", "/health", None, "");
    assert_eq!(code, 200);
    assert!(body.contains("ok"));

    // Unauthenticated, wrong password, disabled user -> 401
    let line_a = "root.tenantA.d1 v=1.0 1700000001000\n";
    assert_eq!(
        send_http(addr, "POST", "/api/v1/write/ilp", None, line_a).0,
        401
    );
    assert_eq!(
        send_http(
            addr,
            "POST",
            "/api/v1/write/ilp",
            Some(("alice", "wrongpass")),
            line_a
        )
        .0,
        401
    );
    assert_eq!(
        send_http(
            addr,
            "POST",
            "/api/v1/write/ilp",
            Some(("ghost", "passG")),
            line_a
        )
        .0,
        401
    );

    // RBAC/ACL enforcement
    assert_eq!(
        send_http(
            addr,
            "POST",
            "/api/v1/write/ilp",
            Some(("alice", "passA")),
            line_a
        )
        .0,
        200
    );
    let line_b = "root.tenantB.d1 v=2.0 1700000001000\n";
    assert_eq!(
        send_http(
            addr,
            "POST",
            "/api/v1/write/ilp",
            Some(("alice", "passA")),
            line_b
        )
        .0,
        403
    );
    // Read-only bob cannot write tenantB
    assert_eq!(
        send_http(
            addr,
            "POST",
            "/api/v1/write/ilp",
            Some(("bob", "passB")),
            line_b
        )
        .0,
        403
    );
    // Non-admin alice cannot call admin flush
    assert_eq!(
        send_http(
            addr,
            "POST",
            "/api/v1/admin/flush",
            Some(("alice", "passA")),
            ""
        )
        .0,
        403
    );

    // Per-tenant rate limit: admin limit is 4 req/s -> 5th rapid request returns 429
    let mut hit_429 = false;
    for _ in 0..6 {
        let (code, _) = send_http(
            addr,
            "GET",
            "/api/v1/metrics",
            Some(("admin", "adminpass")),
            "",
        );
        if code == 429 {
            hit_429 = true;
            break;
        }
        assert_eq!(code, 200);
    }
    assert!(hit_429, "Expected per-tenant 429 rate limit to trigger");

    // Separate tenant (bob) is isolated from admin's rate limit
    let (bob_code, _) = send_http(
        addr,
        "POST",
        "/api/v1/query",
        Some(("bob", "passB")),
        "SELECT LAST(v) FROM root.tenantB.d1",
    );
    assert_ne!(bob_code, 429);
    assert_ne!(bob_code, 403);

    // HTTP protocol hardening: unknown route -> 404, malformed raw request -> 400/close, server stays alive
    assert_eq!(
        send_http(
            addr,
            "GET",
            "/api/v1/unknown_route",
            Some(("bob", "passB")),
            ""
        )
        .0,
        404
    );
    let (raw_code, _) = send_raw_http(addr, "BAD_METHOD_LINE\r\n\r\n");
    assert!(raw_code == 400 || raw_code == 0);
    assert_eq!(send_http(addr, "GET", "/health", None, "").0, 200);

    handle.shutdown();
    let _ = fs::remove_dir_all(&dir);
}

/// Module 6 (continued): Configuration file parser normal & illegal cases.
#[test]
fn sys_08_config_file_normal_and_illegal_cases() {
    let valid = r#"
        # RexDB edge node config
        ; semicolon comment
        data_dir = "/var/lib/rexdb"
        bind = '0.0.0.0:6655'
        max_memory_mb = 128
        auth = true
        console = off
        max_rps_per_tenant = 500
        compact_interval_secs = 60
        ttl_reclaim_interval_secs = 300
        global_ttl_ms = 2592000000
    "#;
    let cfg = parse_config_str(valid).unwrap();
    assert_eq!(cfg.data_dir, Some(PathBuf::from("/var/lib/rexdb")));
    assert_eq!(cfg.bind.as_deref(), Some("0.0.0.0:6655"));
    assert_eq!(cfg.max_memory_mb, Some(128));
    assert_eq!(cfg.auth, Some(true));
    assert_eq!(cfg.console, Some(false));
    assert_eq!(cfg.max_rps_per_tenant, Some(500));
    assert_eq!(cfg.compact_interval_secs, Some(60));
    assert_eq!(cfg.ttl_reclaim_interval_secs, Some(300));
    assert_eq!(cfg.global_ttl_ms, Some(2_592_000_000));

    // Illegal config cases
    assert!(parse_config_str("unknown_key = 123").is_err());
    assert!(parse_config_str("line_without_equals_sign").is_err());
    assert!(parse_config_str("max_memory_mb = not_a_number").is_err());
    assert!(parse_config_str("auth = maybe").is_err());
    assert!(parse_config_str("max_rps_per_tenant = -10").is_err());
}

/// Module 7: Concurrent mixed read/write + background flush + compaction stress check.
#[test]
fn sys_09_concurrent_mixed_rw_flush_compaction() {
    let dir = fresh_dir("09_concurrent_rw");
    let eng = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
    let tpl_id = eng
        .register_template("c_tpl", vec![ColumnSchema::new(0, "val", DataType::Float64)])
        .unwrap();

    let num_writers = 4usize;
    let pts_per_writer = 200usize;
    let mut devices = Vec::with_capacity(num_writers);
    for w in 0..num_writers {
        let path = if w % 2 == 0 {
            format!("root.sys09.dev_{w}")
        } else {
            format!("root.sys09.`dev@{w}`")
        };
        eng.register_device(1, tpl_id, &path).unwrap();
        devices.push(path);
    }

    let base_ts = 1_700_000_000_000i64;
    let barrier = Arc::new(Barrier::new(num_writers + 3));
    let mut handles = Vec::new();

    // 4 writer threads
    for (w, dev_path) in devices.iter().cloned().enumerate() {
        let e = Arc::clone(&eng);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            for i in 0..pts_per_writer {
                let ts = base_ts + (i as i64) * 1_000;
                let v = (w * 10_000 + i) as f64;
                e.write_batch(&dev_path, vec![ts], vec![(0, ColumnData::Float64(vec![v]))])
                    .unwrap();
            }
        }));
    }

    // 2 reader threads
    for r in 0..2usize {
        let e = Arc::clone(&eng);
        let b = Arc::clone(&barrier);
        let dev_path = devices[r].clone();
        handles.push(thread::spawn(move || {
            b.wait();
            for _ in 0..50 {
                let _ = e.query_last(&dev_path, 0).unwrap();
                let _ = e
                    .query_range(
                        &dev_path,
                        0,
                        base_ts,
                        base_ts + (pts_per_writer as i64) * 1_000,
                    )
                    .unwrap();
            }
        }));
    }

    // 1 maintenance thread (flush + compact)
    {
        let e = Arc::clone(&eng);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            for _ in 0..6 {
                let _ = e.flush().unwrap();
                let _ = e.compact().unwrap();
                thread::sleep(Duration::from_millis(5));
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    eng.flush().unwrap();
    eng.compact().unwrap();

    // Verify all 800 points intact and zero corrupted .rxf files
    let report = eng.verify_all_files().unwrap();
    assert!(
        report.corrupted_files.is_empty(),
        "corrupted={:?}",
        report.corrupted_files
    );

    let mut total_pts = 0usize;
    for dev_path in &devices {
        let (ts, vals) = eng
            .query_range(
                dev_path,
                0,
                base_ts,
                base_ts + (pts_per_writer as i64) * 1_000,
            )
            .unwrap();
        assert_eq!(ts.len(), pts_per_writer, "device={dev_path}");
        assert_eq!(vals.len(), pts_per_writer);
        total_pts += ts.len();
    }
    assert_eq!(total_pts, num_writers * pts_per_writer);

    let _ = fs::remove_dir_all(&dir);
}

/// Module 8: WAL crash recovery with torn/truncated tail, `.rxf` bit-flip corruption detection
/// via `verify_all_files`, and `DiskMode::ReadOnly` write protection with reads/deletes allowed.
#[test]
fn sys_10_wal_crash_recovery_truncated_tail_rxf_corruption_and_readonly() {
    // 10.1 WAL crash recovery with torn tail (garbage bytes appended to active WAL)
    let dir_wal = fresh_dir("10_wal_torn_tail");
    {
        let eng = RexEngine::open(&dir_wal, EngineConfig::default()).unwrap();
        let tpl_id = eng
            .register_template("w_tpl", vec![ColumnSchema::new(0, "p", DataType::Float64)])
            .unwrap();
        eng.register_device(1, tpl_id, "root.sys10.d1").unwrap();

        // Write without flushing so records live only in WAL + MemTable
        eng.write_batch(
            "root.sys10.d1",
            vec![1_700_000_001_000, 1_700_000_002_000, 1_700_000_003_000],
            vec![(0, ColumnData::Float64(vec![11.1, 22.2, 33.3]))],
        )
        .unwrap();
    }

    // Append 17 random/corrupt bytes to the active WAL file to simulate torn power-loss write
    let wal_file = find_first_file_with_ext(&dir_wal.join("wal"), "wal")
        .expect("expected active .wal segment");
    {
        let mut f = OpenOptions::new().append(true).open(&wal_file).unwrap();
        f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0xFF, 0xAA, 0x55, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77])
            .unwrap();
        f.sync_all().unwrap();
    }

    // Reopen must recover all 3 committed points and ignore the torn tail
    {
        let eng = RexEngine::open(&dir_wal, EngineConfig::default()).unwrap();
        let (ts, vals) = eng
            .query_range(
                "root.sys10.d1",
                0,
                1_700_000_000_000,
                1_700_000_010_000,
            )
            .unwrap();
        assert_eq!(
            ts,
            vec![1_700_000_001_000, 1_700_000_002_000, 1_700_000_003_000]
        );
        assert_eq!(vals, ColumnData::Float64(vec![11.1, 22.2, 33.3]));
    }
    let _ = fs::remove_dir_all(&dir_wal);

    // 10.2 `.rxf` Footer/Index corruption detection via verify_all_files()
    let dir_rxf = fresh_dir("10_rxf_corrupt");
    {
        let eng = RexEngine::open(&dir_rxf, EngineConfig::default()).unwrap();
        let tpl_id = eng
            .register_template("r_tpl", vec![ColumnSchema::new(0, "p", DataType::Float64)])
            .unwrap();
        eng.register_device(1, tpl_id, "root.sys10.r1").unwrap();
        eng.write_batch(
            "root.sys10.r1",
            vec![1_700_000_001_000, 1_700_000_002_000],
            vec![(0, ColumnData::Float64(vec![1.0, 2.0]))],
        )
        .unwrap();
        eng.flush().unwrap();

        let ok_report = eng.verify_all_files().unwrap();
        assert_eq!(ok_report.total_files, 1);
        assert_eq!(ok_report.ok_files, 1);
        assert!(ok_report.corrupted_files.is_empty());

        // Flip bits near the end of the `.rxf` file (Footer CRC32 region)
        let rxf_file = find_first_file_with_ext(&dir_rxf.join("data"), "rxf")
            .expect("expected flushed .rxf file");
        let len = fs::metadata(&rxf_file).unwrap().len();
        assert!(len > 16);
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&rxf_file)
            .unwrap();
        f.seek(SeekFrom::Start(len - 12)).unwrap();
        let mut buf = [0u8; 4];
        f.read_exact(&mut buf).unwrap();
        for b in &mut buf {
            *b ^= 0xFF;
        }
        f.seek(SeekFrom::Start(len - 12)).unwrap();
        f.write_all(&buf).unwrap();
        f.sync_all().unwrap();

        let bad_report = eng.verify_all_files().unwrap();
        assert_eq!(bad_report.total_files, 1);
        assert_eq!(bad_report.ok_files, 0);
        assert_eq!(bad_report.corrupted_files.len(), 1);
    }
    let _ = fs::remove_dir_all(&dir_rxf);

    // 10.3 DiskMode::ReadOnly blocks writes while allowing reads and deletes
    let dir_ro = fresh_dir("10_readonly");
    {
        let eng = RexEngine::open(&dir_ro, EngineConfig::default()).unwrap();
        let tpl_id = eng
            .register_template("ro_tpl", vec![ColumnSchema::new(0, "p", DataType::Float64)])
            .unwrap();
        eng.register_device(1, tpl_id, "root.sys10.ro").unwrap();
        eng.write_batch(
            "root.sys10.ro",
            vec![1_700_000_001_000, 1_700_000_002_000],
            vec![(0, ColumnData::Float64(vec![5.0, 6.0]))],
        )
        .unwrap();

        eng.set_disk_mode(DiskMode::ReadOnly);
        assert_eq!(eng.disk_mode(), DiskMode::ReadOnly);

        // Writes rejected in ReadOnly mode
        assert!(eng
            .write_batch(
                "root.sys10.ro",
                vec![1_700_000_003_000],
                vec![(0, ColumnData::Float64(vec![7.0]))],
            )
            .is_err());

        // Reads & deletes still allowed
        assert_eq!(
            eng.query_last("root.sys10.ro", 0).unwrap(),
            Some((1_700_000_002_000, 6.0))
        );
        assert!(eng
            .delete_range("root.sys10.ro", None, 1_700_000_001_000, 1_700_000_001_000)
            .is_ok());

        // Restore Normal mode -> writes resume
        eng.set_disk_mode(DiskMode::Normal);
        assert!(eng
            .write_batch(
                "root.sys10.ro",
                vec![1_700_000_003_000],
                vec![(0, ColumnData::Float64(vec![7.0]))],
            )
            .is_ok());
    }
    let _ = fs::remove_dir_all(&dir_ro);
}

/// Module 9 (Step 1 Hardening): ImmutableMemTable zero-visibility-gap flush, seq-safe WAL purge
/// under concurrent writes, cross-midnight partition splitting, atomic MANIFEST batch + snapshot,
/// and persisted TTL policy across restart.
#[test]
fn sys_11_step1_flush_visibility_wal_safety_cross_partition_and_ttl_persist() {
    let dir = fresh_dir("11_step1_safety");
    let midnight_utc8: i64 = 1_765_843_200_000 - 8 * 3_600_000; // exact 00:00:00 UTC+8
    let day0_end: i64 = midnight_utc8 - 60_000; // 23:59:00 UTC+8
    let day1_start: i64 = midnight_utc8 + 60_000; // 00:01:00 UTC+8

    // 11.1 Cross-midnight single batch must split cleanly into 2 distinct partition directories
    {
        let eng = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = eng
            .register_template("s1_tpl", vec![ColumnSchema::new(0, "p", DataType::Float64)])
            .unwrap();
        eng.register_device(1, tpl, "root.sys11.dev01").unwrap();

        eng.write_batch(
            "root.sys11.dev01",
            vec![day0_end, day1_start],
            vec![(0, ColumnData::Float64(vec![10.0, 20.0]))],
        )
        .unwrap();
        let written = eng.flush().unwrap();
        assert_eq!(written, 2, "cross-midnight batch must produce 2 partition files");
        let files = eng.list_active_files();
        assert_eq!(files.len(), 2);
        assert_ne!(files[0].partition_id, files[1].partition_id);

        // Persist multi-level TTL policies into MANIFEST
        eng.set_global_ttl(Some(86_400_000 * 30));
        eng.set_table_ttl(1, 86_400_000 * 7);
        eng.set_device_ttl("root.sys11.dev01", 86_400_000 * 3).unwrap();
    }

    // 11.2 Restart must restore persisted TTL policies & cross-partition data
    {
        let eng = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let policy = eng.ttl_policy_snapshot();
        assert_eq!(policy.global_ttl_ms, Some(86_400_000 * 30));
        assert_eq!(policy.table_ttls.get(&1), Some(&(86_400_000 * 7)));
        assert_eq!(policy.device_ttls.len(), 1);

        let (ts, _) = eng
            .query_range("root.sys11.dev01", 0, day0_end, day1_start)
            .unwrap();
        assert_eq!(ts, vec![day0_end, day1_start]);

        // 11.3 Concurrent writes + repeated flushes: zero visibility gaps & zero WAL data loss
        let eng = Arc::new(eng);
        let barrier = Arc::new(Barrier::new(5));
        let mut handles = Vec::new();
        for w in 0..3usize {
            let e = Arc::clone(&eng);
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                for i in 0..40i64 {
                    let ts = day1_start + 1_000_000 + (w as i64) * 100_000 + i * 1_000;
                    e.write_batch(
                        "root.sys11.dev01",
                        vec![ts],
                        vec![(0, ColumnData::Float64(vec![(w * 100 + i as usize) as f64]))],
                    )
                    .unwrap();
                }
            }));
        }
        // Concurrent flusher
        {
            let e = Arc::clone(&eng);
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                for _ in 0..10 {
                    let _ = e.flush();
                    thread::sleep(Duration::from_millis(2));
                }
            }));
        }
        // Concurrent reader verifying monotonic non-dropping point count (no visibility gap)
        {
            let e = Arc::clone(&eng);
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                let mut prev_count = 0usize;
                for _ in 0..30 {
                    let (ts, _) = e
                        .query_range(
                            "root.sys11.dev01",
                            0,
                            day1_start + 1_000_000,
                            day1_start + 2_000_000,
                        )
                        .unwrap();
                    assert!(
                        ts.len() >= prev_count,
                        "read visibility gap detected: {} < {}",
                        ts.len(),
                        prev_count
                    );
                    prev_count = ts.len();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // Drop without final flush -> verify unflushed concurrent writes survive via WAL replay!
    }

    // 11.4 Reopen and verify all 120 concurrent points + 2 initial points = 122 points intact
    {
        let eng = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let (ts, _) = eng
            .query_range("root.sys11.dev01", 0, day0_end, day1_start + 2_000_000)
            .unwrap();
        assert_eq!(ts.len(), 122);
    }

    let _ = fs::remove_dir_all(&dir);
}

/// Module 10 (Step 2 Hardening): Concurrent pread ReaderCache + Arc<Version> deferred unlink
/// during compaction, O(1) query_last under active expired_watermark, and HTTP/1.1 Keep-Alive
/// connection reuse on the bounded worker thread pool.
#[test]
fn sys_12_step2_reader_cache_version_deferred_unlink_fast_last_and_keepalive() {
    let dir = fresh_dir("12_step2_perf");
    let base_ts: i64 = 1_765_843_200_000;

    let eng = Arc::new(RexEngine::open(&dir, EngineConfig::default()).unwrap());
    let tpl = eng
        .register_template("s2_tpl", vec![ColumnSchema::new(0, "p", DataType::Float64)])
        .unwrap();
    eng.register_device(1, tpl, "root.sys12.inv01").unwrap();

    // Create multiple `.rxf` files to exercise ReaderCache & concurrent Compaction
    for f in 0..4i64 {
        let ts: Vec<i64> = (0..20).map(|i| base_ts + (f * 20 + i) * 5_000).collect();
        let vals: Vec<f64> = (0..20).map(|i| (f * 20 + i) as f64).collect();
        eng.write_batch("root.sys12.inv01", ts, vec![(0, ColumnData::Float64(vals))])
            .unwrap();
        eng.flush().unwrap();
    }

    // 12.1 Concurrent readers + concurrent Compaction (verifies Arc<Version> prevents ENOENT / Windows sharing errors)
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..3 {
        let e = Arc::clone(&eng);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            for _ in 0..25 {
                let (ts, _) = e
                    .query_range("root.sys12.inv01", 0, base_ts, base_ts + 1_000_000)
                    .unwrap();
                assert_eq!(ts.len(), 80);
            }
        }));
    }
    {
        let e = Arc::clone(&eng);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            let _ = e.compact().unwrap();
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(eng.active_file_count(), 1);

    // 12.2 Fast O(1) query_last with active expired_watermark
    eng.set_table_ttl(1, 100_000);
    // Reclaim at base_ts + 200_000 -> watermark = base_ts + 100_000 (points up to index 20 expired, latest index 79 = base_ts + 395_000 remains)
    eng.reclaim_expired(base_ts + 200_000).unwrap();
    assert!(eng.expired_watermark(1).is_some());
    assert_eq!(
        eng.query_last("root.sys12.inv01", 0).unwrap(),
        Some((base_ts + 79 * 5_000, 79.0))
    );

    // 12.3 HTTP/1.1 Keep-Alive: send 3 sequential requests over ONE persistent TcpStream
    let auth = Arc::new(AuthStore::open(&dir).unwrap());
    let server = RexServer::new(
        Arc::clone(&eng),
        auth,
        ServerConfig {
            bind_addr: "127.0.0.1:0".into(),
            ..Default::default()
        },
    )
    .spawn()
    .unwrap();
    let addr = server.addr();

    {
        let mut stream = TcpStream::connect(addr).unwrap();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

        for i in 0..3 {
            let conn_hdr = if i < 2 { "keep-alive" } else { "close" };
            let req = format!(
                "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: {conn_hdr}\r\n\r\n"
            );
            stream.write_all(req.as_bytes()).unwrap();
            stream.flush().unwrap();

            // Read HTTP headers + Content-Length body without closing the socket
            let mut resp_buf = Vec::new();
            let mut tmp = [0u8; 1024];
            let header_end;
            loop {
                let n = stream.read(&mut tmp).unwrap();
                assert!(n > 0, "Keep-Alive socket closed prematurely on request {i}");
                resp_buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = resp_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    header_end = pos + 4;
                    break;
                }
            }
            let headers_str = std::str::from_utf8(&resp_buf[..header_end]).unwrap();
            assert!(headers_str.starts_with("HTTP/1.1 200 OK"));
            if i < 2 {
                assert!(
                    headers_str.to_ascii_lowercase().contains("connection: keep-alive"),
                    "Expected keep-alive header, got: {headers_str}"
                );
            }
            let content_len: usize = headers_str
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    if k.trim().eq_ignore_ascii_case("content-length") {
                        v.trim().parse().ok()
                    } else {
                        None
                    }
                })
                .unwrap();
            while resp_buf.len() - header_end < content_len {
                let n = stream.read(&mut tmp).unwrap();
                assert!(n > 0);
                resp_buf.extend_from_slice(&tmp[..n]);
            }
            let body = std::str::from_utf8(&resp_buf[header_end..header_end + content_len]).unwrap();
            assert!(body.contains(r#""status":"ok""#));
        }
    }

    server.shutdown();
    let _ = fs::remove_dir_all(&dir);
}

/// Module 11 (Step 3 Hardening): Exact rollup boundary clipping, dirty-bucket duplicate timestamp
/// deduplication across `.rxf` + MemTable, QueryExecutionPool hard memory enforcement, and
/// AuthStore random-salt PBKDF2-HMAC-SHA256 + immediate disabled-user session revocation.
#[test]
fn sys_13_step3_rollup_boundary_dirty_bucket_query_mem_and_pbkdf2_auth() {
    let dir = fresh_dir("13_step3_semantics");
    let base_ts: i64 = 1_765_843_200_000; // aligned to 00:00:00 UTC+8

    // 13.1 Rollup boundary clipping + cross-file/MemTable duplicate-ts dirty bucket deduplication
    {
        let eng = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = eng
            .register_template("s3_tpl", vec![ColumnSchema::new(0, "p", DataType::Float64)])
            .unwrap();
        eng.register_device(1, tpl, "root.sys13.dev01").unwrap();

        // File 1: 4 points inside the first 1m bucket [base_ts, base_ts + 59_999]
        eng.write_batch(
            "root.sys13.dev01",
            vec![
                base_ts + 10_000,
                base_ts + 20_000,
                base_ts + 30_000,
                base_ts + 40_000,
            ],
            vec![(0, ColumnData::Float64(vec![10.0, 20.0, 30.0, 40.0]))],
        )
        .unwrap();
        eng.flush().unwrap();

        // Overwrite ts = base_ts + 20_000 with 200.0 in File 2 (Unseq/overlap)
        eng.write_batch(
            "root.sys13.dev01",
            vec![base_ts + 20_000],
            vec![(0, ColumnData::Float64(vec![200.0]))],
        )
        .unwrap();
        eng.flush().unwrap();

        // Overwrite ts = base_ts + 30_000 with 300.0 in MemTable
        eng.write_batch(
            "root.sys13.dev01",
            vec![base_ts + 30_000],
            vec![(0, ColumnData::Float64(vec![300.0]))],
        )
        .unwrap();

        // Full bucket query: must deduplicate to count == 4, sum == 10 + 200 + 300 + 40 = 550.0 (NOT count == 6!)
        let full = eng
            .query_rollup(
                "root.sys13.dev01",
                0,
                RollupGranularity::OneMin,
                base_ts,
                base_ts + 59_999,
            )
            .unwrap();
        assert_eq!(full.len(), 1);
        assert_eq!(full[0].count, 4);
        assert!((full[0].sum - 550.0).abs() < 1e-9);

        // Partial boundary query [base_ts + 15_000, base_ts + 35_000]:
        // must ONLY include ts+20s (200.0) and ts+30s (300.0) -> count == 2, sum == 500.0!
        let partial = eng
            .query_rollup(
                "root.sys13.dev01",
                0,
                RollupGranularity::OneMin,
                base_ts + 15_000,
                base_ts + 35_000,
            )
            .unwrap();
        assert_eq!(partial.len(), 1);
        assert_eq!(partial[0].count, 2);
        assert!((partial[0].sum - 500.0).abs() < 1e-9);
    }

    // 13.2 QueryExecutionPool hard memory enforcement
    let dir_qmem = fresh_dir("13_qmem");
    {
        let cfg = EngineConfig {
            max_memory_bytes: 32 * 1024, // QueryExecutionPool = 30% ~= 9.8 KB
            ..Default::default()
        };
        let eng = RexEngine::open(&dir_qmem, cfg).unwrap();
        let tpl = eng
            .register_template("qm_tpl", vec![ColumnSchema::new(0, "p", DataType::Float64)])
            .unwrap();
        eng.register_device(1, tpl, "root.sys13.qmem").unwrap();

        // Write 1000 rows in small batches so WriteBuffer flushes cleanly (~16KB raw > 9.8KB QueryExecutionPool)
        for b in 0..10i64 {
            let ts: Vec<i64> = (0..100).map(|i| base_ts + (b * 100 + i) * 1_000).collect();
            let vals = vec![1.0; 100];
            eng.write_batch("root.sys13.qmem", ts, vec![(0, ColumnData::Float64(vals))])
                .unwrap();
            eng.flush().unwrap();
        }
        // Full 1000-row raw scan exceeds 9.8KB QueryExecutionPool -> rejected with MemoryLimitExceeded
        assert!(eng
            .query_range("root.sys13.qmem", 0, base_ts, base_ts + 10_000_000)
            .is_err());
        // Small window scan fits comfortably within QueryExecutionPool -> succeeds
        let (small_ts, _) = eng
            .query_range("root.sys13.qmem", 0, base_ts, base_ts + 50_000)
            .unwrap();
        assert_eq!(small_ts.len(), 51);
    }
    let _ = fs::remove_dir_all(&dir_qmem);

    // 13.3 AuthStore random-salt PBKDF2-HMAC-SHA256 + immediate disabled-user session revocation
    let dir_auth = fresh_dir("13_auth");
    {
        let auth = AuthStore::open(&dir_auth).unwrap();
        auth.create_role("ops").unwrap();
        auth.grant_rule(
            "ops",
            AclRule {
                scope: AclScope::Global,
                privilege: Privilege::Read,
            },
        )
        .unwrap();
        auth.create_user("u1", "SamePass!23").unwrap();
        auth.create_user("u2", "SamePass!23").unwrap();
        auth.grant_role("u1", "ops").unwrap();

        // Inspect raw auth.wal to confirm random PBKDF2 salts are persisted (not predictable `rex_salt_`)
        let raw_wal = fs::read(dir_auth.join("auth.wal")).unwrap();
        let wal_lossy = String::from_utf8_lossy(&raw_wal);
        assert!(wal_lossy.contains("pbkdf2_sha256$"));
        assert!(!wal_lossy.contains("rex_salt_"));

        let sess = auth.authenticate("u1", "SamePass!23").unwrap();
        assert!(auth.authorize(&sess, Privilege::Read, "root.any").is_ok());

        // Disable user -> existing AuthSession must be rejected immediately!
        auth.set_user_disabled("u1", true).unwrap();
        assert!(auth.authorize(&sess, Privilege::Read, "root.any").is_err());
        assert!(auth.authenticate("u1", "SamePass!23").is_err());
    }
    let _ = fs::remove_dir_all(&dir_auth);

    // 13.4 HTTP hardening regression (F1 header cap, F2 fast first-byte idle timeout, F3 invalid Content-Length)
    let dir_http = fresh_dir("13_http_hardening");
    {
        let eng = Arc::new(RexEngine::open(&dir_http, EngineConfig::default()).unwrap());
        let auth = Arc::new(AuthStore::open(&dir_http).unwrap());
        let server = RexServer::new(
            Arc::clone(&eng),
            auth,
            ServerConfig {
                bind_addr: "127.0.0.1:0".into(),
                io_timeout_ms: 500, // short timeout for fast deterministic idle test
                ..Default::default()
            },
        )
        .spawn()
        .unwrap();
        let addr = server.addr();

        // F1: Oversized single header line (> 8KB) must be rejected immediately with 431
        let big_hdr = format!(
            "GET /health HTTP/1.1\r\nHost: localhost\r\nX-Pad: {}\r\n\r\n",
            "A".repeat(16 * 1024)
        );
        let (code, body) = send_raw_http(addr, &big_hdr);
        assert_eq!(code, 431, "Expected 431 for oversized header line, got {code}: {body}");

        // F1b: Oversized total headers (> 64KB) must be rejected with 431
        let mut many_hdrs = String::from("GET /health HTTP/1.1\r\nHost: localhost\r\n");
        let chunk = "B".repeat(4000);
        for i in 0..20 {
            many_hdrs.push_str(&format!("X-H{i}: {chunk}\r\n"));
        }
        many_hdrs.push_str("\r\n");
        let (code, body) = send_raw_http(addr, &many_hdrs);
        assert_eq!(code, 431, "Expected 431 for oversized total headers, got {code}: {body}");

        // F3: Invalid non-numeric Content-Length must return 400 (not silently treated as 0)
        let bad_cl = "POST /api/v1/write/ilp HTTP/1.1\r\nHost: localhost\r\nContent-Length: not_a_num\r\nConnection: close\r\n\r\n";
        let (code, body) = send_raw_http(addr, bad_cl);
        assert_eq!(code, 400, "Expected 400 for invalid Content-Length, got {code}: {body}");

        // F2: Idle connection sending zero bytes must be closed promptly within timeout
        let t0 = std::time::Instant::now();
        let mut idle = TcpStream::connect(addr).unwrap();
        let _ = idle.set_read_timeout(Some(Duration::from_secs(3)));
        let mut tmp = [0u8; 256];
        let _ = idle.read(&mut tmp);
        assert!(
            t0.elapsed() < Duration::from_millis(1800),
            "Idle connection took too long to time out: {:?}",
            t0.elapsed()
        );

        // Server remains healthy after all adversarial probes
        let (code, body) = send_http(addr, "GET", "/health", None, "");
        assert_eq!(code, 200, "Server unhealthy after probes: {body}");
        server.shutdown();
    }
    let _ = fs::remove_dir_all(&dir_http);
    let _ = fs::remove_dir_all(&dir);
}
