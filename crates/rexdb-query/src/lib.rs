use std::collections::BTreeMap;

use rexdb_common::{ColumnId, Result, RexError, Timestamp};
use rexdb_file::format::align_bucket;
use rexdb_file::{ColumnData, RollupBucket, RollupGranularity};
use rexdb_storage::RexEngine;

/// Gap-filling policy for aligned energy curves (e.g. 96-point daily 15m curves).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FillPolicy {
    None,
    Previous,
    Linear,
    Zero,
}

/// Aligned rollup point returned by energy curve queries.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CurvePoint {
    pub bucket_ts: Timestamp,
    pub count: u64,
    pub min: f64,
    pub max: f64,
    pub sum: f64,
    pub avg: f64,
    pub first: f64,
    pub last: f64,
    /// Timestamp of the first raw point in the bucket (meaningful when `count > 0`).
    pub first_ts: Timestamp,
    /// Timestamp of the last raw point in the bucket (meaningful when `count > 0`).
    pub last_ts: Timestamp,
    pub is_filled: bool,
}

impl CurvePoint {
    fn from_bucket(b: &RollupBucket) -> Self {
        Self {
            bucket_ts: b.bucket_ts,
            count: b.count,
            min: b.min_v,
            max: b.max_v,
            sum: b.sum,
            avg: b.avg(),
            first: b.first_v,
            last: b.last_v,
            first_ts: b.first_ts,
            last_ts: b.last_ts,
            is_filled: false,
        }
    }

    fn filled(bucket_ts: Timestamp, val: f64) -> Self {
        Self {
            bucket_ts,
            count: 0,
            min: val,
            max: val,
            sum: val,
            avg: val,
            first: val,
            last: val,
            first_ts: bucket_ts,
            last_ts: bucket_ts,
            is_filled: true,
        }
    }
}

/// Output point of `COUNTER_DELTA` (cumulative meter energy delta per bucket).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CounterDeltaPoint {
    pub bucket_ts: Timestamp,
    pub delta: f64,
    pub reset_detected: bool,
}

/// Result variants returned by `QueryEngine::execute_sql`.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryResult {
    Last(Option<(Timestamp, f64)>),
    Curve(Vec<CurvePoint>),
    CounterDeltas(Vec<CounterDeltaPoint>),
    Integral(f64),
    Deleted,
}

/// Energy-specialized query & aggregation engine built directly over `RexEngine`.
pub struct QueryEngine<'a> {
    engine: &'a RexEngine,
}

impl<'a> QueryEngine<'a> {
    pub fn new(engine: &'a RexEngine) -> Self {
        Self { engine }
    }

    /// Timezone-aligned energy curve (`1m / 5m / 15m (96-point) / 1h`) with optional gap filling.
    pub fn query_energy_curve(
        &self,
        device_path: &str,
        col_id: ColumnId,
        granularity: RollupGranularity,
        start_ts: Timestamp,
        end_ts: Timestamp,
        fill: FillPolicy,
    ) -> Result<Vec<CurvePoint>> {
        let buckets = self
            .engine
            .query_rollup(device_path, col_id, granularity, start_ts, end_ts)?;
        Ok(apply_fill_policy(
            &buckets,
            granularity,
            start_ts,
            end_ts,
            self.engine.tz_offset_ms(),
            fill,
        ))
    }

    /// Cumulative meter delta (`COUNTER_DELTA`) per aligned bucket with meter reset/rollover protection.
    ///
    /// When `curr < prev` (e.g. daily inverter reset to 0 or register rollover):
    /// - If `rollover_modulus` is `Some(m)`, computes `(m - prev) + curr`.
    /// - Otherwise treats it as a reset to 0 and uses `curr.max(0.0)`.
    pub fn query_counter_delta(
        &self,
        device_path: &str,
        col_id: ColumnId,
        granularity: RollupGranularity,
        start_ts: Timestamp,
        end_ts: Timestamp,
        rollover_modulus: Option<f64>,
    ) -> Result<Vec<CounterDeltaPoint>> {
        let buckets = self
            .engine
            .query_rollup(device_path, col_id, granularity, start_ts, end_ts)?;
        let mut out = Vec::with_capacity(buckets.len());
        let mut prev_last: Option<f64> = None;

        for b in buckets {
            let baseline = prev_last.unwrap_or(b.first_v);
            let curr = b.last_v;
            let (delta, reset_detected) = if curr >= baseline {
                (curr - baseline, false)
            } else if let Some(modulus) = rollover_modulus {
                (((modulus - baseline) + curr).max(0.0), true)
            } else {
                (curr.max(0.0), true)
            };
            prev_last = Some(curr);
            out.push(CounterDeltaPoint {
                bucket_ts: b.bucket_ts,
                delta,
                reset_detected,
            });
        }
        Ok(out)
    }

    /// Trapezoidal time-integration (`INTEGRAL`) converting power (e.g. `kW`) over `[start_ts, end_ts]`
    /// into energy (`kWh`, dividing `dt_ms` by `3_600_000.0`).
    pub fn query_integral(
        &self,
        device_path: &str,
        col_id: ColumnId,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<f64> {
        let (ts, col) = self
            .engine
            .query_range(device_path, col_id, start_ts, end_ts)?;
        if ts.len() < 2 {
            return Ok(0.0);
        }
        let vals = column_to_f64(&col)?;
        let mut area_kwh = 0.0f64;
        for i in 0..(ts.len() - 1) {
            let dt_hours = (ts[i + 1] - ts[i]) as f64 / 3_600_000.0;
            if dt_hours > 0.0 {
                area_kwh += 0.5 * (vals[i] + vals[i + 1]) * dt_hours;
            }
        }
        Ok(area_kwh)
    }

    /// Table-model multi-device aggregation: selects all devices in `table_name` matching
    /// `tag_key = tag_val` and aggregates their aligned `1m/5m/15m/1h` curves into a station-level curve.
    pub fn query_table_aggregate(
        &self,
        table_name: &str,
        tag_key: &str,
        tag_val: &str,
        col_name: &str,
        granularity: RollupGranularity,
        start_ts: Timestamp,
        end_ts: Timestamp,
    ) -> Result<Vec<CurvePoint>> {
        let devices = self.engine.query_devices_by_tag(table_name, tag_key, tag_val);
        if devices.is_empty() {
            return Ok(Vec::new());
        }

        // Algebraically merge RollupBuckets across all matching devices per aligned bucket_ts:
        // count/sum/min/max combine accurately, avg = sum/count, first/last follow earliest/latest timestamp.
        let mut merged: BTreeMap<Timestamp, RollupBucket> = BTreeMap::new();
        for dev in devices {
            let col_id = self.engine.resolve_column_id(&dev.path, col_name)?;
            let buckets =
                self.engine
                    .query_rollup(&dev.path, col_id, granularity, start_ts, end_ts)?;
            for b in buckets {
                merged
                    .entry(b.bucket_ts)
                    .and_modify(|acc| acc.merge(&b))
                    .or_insert(b);
            }
        }

        Ok(merged.values().map(CurvePoint::from_bucket).collect())
    }

    /// Lightweight IIoT / energy SQL executor supporting:
    /// - `SELECT LAST(col) FROM device`
    /// - `SELECT AVG(col) FROM device WHERE time >= T1 AND time <= T2 GROUP BY TIME(15m) [FILL(LINEAR|PREVIOUS|ZERO|NONE)]`
    /// - `SELECT COUNTER_DELTA(col) FROM device WHERE time >= T1 AND time <= T2 GROUP BY TIME(15m)`
    /// - `SELECT INTEGRAL(col) FROM device WHERE time >= T1 AND time <= T2`
    /// - `DELETE FROM device WHERE time >= T1 AND time <= T2`
    pub fn execute_sql(&self, sql: &str) -> Result<QueryResult> {
        let cleaned = sql.trim().trim_end_matches(';').trim();
        let upper = cleaned.to_ascii_uppercase();

        if upper.starts_with("DELETE FROM ") {
            let rest = &cleaned[12..];
            let (device, where_clause) = split_keyword_ci(rest, " WHERE ")
                .ok_or_else(|| RexError::InvalidArgument("DELETE requires WHERE clause".into()))?;
            let (start_ts, end_ts) = parse_time_range(where_clause)?;
            self.engine
                .delete_range(device.trim(), None, start_ts, end_ts)?;
            return Ok(QueryResult::Deleted);
        }

        if !upper.starts_with("SELECT ") {
            return Err(RexError::InvalidArgument(format!(
                "Unsupported SQL statement: {cleaned}"
            )));
        }
        let after_select = &cleaned[7..];
        let (proj_raw, from_rest) = split_keyword_ci(after_select, " FROM ")
            .ok_or_else(|| RexError::InvalidArgument("SELECT requires FROM clause".into()))?;

        let (func_name, col_name) = parse_agg_expr(proj_raw.trim())?;
        let (device_part, after_where_opt) = match split_keyword_ci(from_rest, " WHERE ") {
            Some((d, w)) => (d.trim(), Some(w)),
            None => (from_rest.trim(), None),
        };
        let col_id = self.engine.resolve_column_id(device_part, &col_name)?;

        match func_name.as_str() {
            "LAST" => {
                let res = self.engine.query_last(device_part, col_id)?;
                Ok(QueryResult::Last(res))
            }
            "INTEGRAL" => {
                let where_str = after_where_opt.ok_or_else(|| {
                    RexError::InvalidArgument("INTEGRAL requires WHERE time range".into())
                })?;
                let (start_ts, end_ts) = parse_time_range(where_str)?;
                let kwh = self
                    .query_integral(device_part, col_id, start_ts, end_ts)?;
                Ok(QueryResult::Integral(kwh))
            }
            "COUNTER_DELTA" => {
                let where_str = after_where_opt.ok_or_else(|| {
                    RexError::InvalidArgument("COUNTER_DELTA requires WHERE time range".into())
                })?;
                let (time_part, group_part) = split_keyword_ci(where_str, " GROUP BY ")
                    .ok_or_else(|| {
                        RexError::InvalidArgument("COUNTER_DELTA requires GROUP BY TIME(...)".into())
                    })?;
                let (start_ts, end_ts) = parse_time_range(time_part)?;
                let (gran, _) = parse_group_by_and_fill(group_part)?;
                let deltas = self.query_counter_delta(
                    device_part,
                    col_id,
                    gran,
                    start_ts,
                    end_ts,
                    None,
                )?;
                Ok(QueryResult::CounterDeltas(deltas))
            }
            "AVG" | "MAX" | "MIN" | "SUM" | "COUNT" => {
                let where_str = after_where_opt.ok_or_else(|| {
                    RexError::InvalidArgument("Rollup SELECT requires WHERE time range".into())
                })?;
                let (time_part, group_part) = split_keyword_ci(where_str, " GROUP BY ")
                    .ok_or_else(|| {
                        RexError::InvalidArgument("Rollup SELECT requires GROUP BY TIME(...)".into())
                    })?;
                let (start_ts, end_ts) = parse_time_range(time_part)?;
                let (gran, fill) = parse_group_by_and_fill(group_part)?;
                let curve = self.query_energy_curve(
                    device_part,
                    col_id,
                    gran,
                    start_ts,
                    end_ts,
                    fill,
                )?;
                Ok(QueryResult::Curve(curve))
            }
            other => Err(RexError::InvalidArgument(format!(
                "Unsupported aggregation function: {other}"
            ))),
        }
    }
}

fn apply_fill_policy(
    buckets: &[RollupBucket],
    granularity: RollupGranularity,
    start_ts: Timestamp,
    end_ts: Timestamp,
    tz_offset_ms: i64,
    fill: FillPolicy,
) -> Vec<CurvePoint> {
    if fill == FillPolicy::None {
        return buckets.iter().map(CurvePoint::from_bucket).collect();
    }

    let step = granularity.as_ms();
    let first_b = align_bucket(start_ts, step, tz_offset_ms);
    let last_b = align_bucket(end_ts, step, tz_offset_ms);
    if first_b > last_b {
        return Vec::new();
    }

    let map: BTreeMap<Timestamp, &RollupBucket> =
        buckets.iter().map(|b| (b.bucket_ts, b)).collect();

    let mut grid: Vec<(Timestamp, Option<CurvePoint>)> = Vec::new();
    let mut cur = first_b;
    while cur <= last_b {
        let pt = map.get(&cur).map(|b| CurvePoint::from_bucket(b));
        grid.push((cur, pt));
        cur = cur.saturating_add(step);
    }

    match fill {
        FillPolicy::None => unreachable!(),
        FillPolicy::Zero => grid
            .into_iter()
            .map(|(ts, opt)| opt.unwrap_or_else(|| CurvePoint::filled(ts, 0.0)))
            .collect(),
        FillPolicy::Previous => {
            let mut out = Vec::with_capacity(grid.len());
            let mut last_val: Option<f64> = None;
            for (ts, opt) in grid {
                if let Some(p) = opt {
                    last_val = Some(p.avg);
                    out.push(p);
                } else if let Some(prev) = last_val {
                    out.push(CurvePoint::filled(ts, prev));
                }
            }
            out
        }
        FillPolicy::Linear => {
            let n = grid.len();
            let mut out = Vec::with_capacity(n);
            for i in 0..n {
                let (ts, opt) = grid[i];
                if let Some(p) = opt {
                    out.push(p);
                    continue;
                }
                let left = (0..i).rev().find_map(|j| grid[j].1.map(|p| (j, p.avg)));
                let right = ((i + 1)..n).find_map(|j| grid[j].1.map(|p| (j, p.avg)));
                match (left, right) {
                    (Some((li, lv)), Some((ri, rv))) => {
                        let ratio = (i - li) as f64 / (ri - li) as f64;
                        out.push(CurvePoint::filled(ts, lv + (rv - lv) * ratio));
                    }
                    (Some((_, lv)), None) => out.push(CurvePoint::filled(ts, lv)),
                    (None, Some((_, rv))) => out.push(CurvePoint::filled(ts, rv)),
                    (None, None) => {}
                }
            }
            out
        }
    }
}

fn column_to_f64(col: &ColumnData) -> Result<Vec<f64>> {
    match col {
        ColumnData::Float64(v) => Ok(v.clone()),
        ColumnData::Float32(v) => Ok(v.iter().map(|&x| x as f64).collect()),
        ColumnData::Int64(v) => Ok(v.iter().map(|&x| x as f64).collect()),
        ColumnData::Int32(v) => Ok(v.iter().map(|&x| x as f64).collect()),
        _ => Err(RexError::InvalidArgument(
            "INTEGRAL requires numeric column".into(),
        )),
    }
}

fn split_keyword_ci<'a>(input: &'a str, kw_upper: &str) -> Option<(&'a str, &'a str)> {
    let upper = input.to_ascii_uppercase();
    let idx = upper.find(kw_upper)?;
    Some((&input[..idx], &input[idx + kw_upper.len()..]))
}

fn parse_agg_expr(expr: &str) -> Result<(String, String)> {
    let open = expr
        .find('(')
        .ok_or_else(|| RexError::InvalidArgument(format!("Invalid projection: {expr}")))?;
    let close = expr
        .rfind(')')
        .ok_or_else(|| RexError::InvalidArgument(format!("Invalid projection: {expr}")))?;
    if close <= open + 1 {
        return Err(RexError::InvalidArgument(format!(
            "Empty function argument in: {expr}"
        )));
    }
    let func = expr[..open].trim().to_ascii_uppercase();
    let col = expr[open + 1..close].trim().to_string();
    Ok((func, col))
}

fn parse_time_range(where_clause: &str) -> Result<(Timestamp, Timestamp)> {
    let mut start_ts = i64::MIN;
    let mut end_ts = i64::MAX;
    let upper = where_clause.to_ascii_uppercase();
    let parts: Vec<&str> = upper.split(" AND ").collect();
    for p in parts {
        let p = p.trim();
        if let Some(val) = p.strip_prefix("TIME >=") {
            start_ts = val.trim().parse::<i64>().map_err(|_| {
                RexError::InvalidArgument(format!("Invalid start timestamp: {val}"))
            })?;
        } else if let Some(val) = p.strip_prefix("TIME <=") {
            end_ts = val.trim().parse::<i64>().map_err(|_| {
                RexError::InvalidArgument(format!("Invalid end timestamp: {val}"))
            })?;
        } else if let Some(val) = p.strip_prefix("TIME >") {
            let v = val.trim().parse::<i64>().map_err(|_| {
                RexError::InvalidArgument(format!("Invalid start timestamp: {val}"))
            })?;
            start_ts = v.saturating_add(1);
        } else if let Some(val) = p.strip_prefix("TIME <") {
            let v = val.trim().parse::<i64>().map_err(|_| {
                RexError::InvalidArgument(format!("Invalid end timestamp: {val}"))
            })?;
            end_ts = v.saturating_sub(1);
        }
    }
    if start_ts > end_ts {
        return Err(RexError::InvalidArgument(
            "WHERE start_ts must be <= end_ts".into(),
        ));
    }
    Ok((start_ts, end_ts))
}

fn parse_group_by_and_fill(clause: &str) -> Result<(RollupGranularity, FillPolicy)> {
    let (group_part, fill) = match split_keyword_ci(clause, " FILL(") {
        Some((g, f)) => {
            let f_val = f.trim().trim_end_matches(')').trim().to_ascii_uppercase();
            let policy = match f_val.as_str() {
                "NONE" => FillPolicy::None,
                "PREVIOUS" => FillPolicy::Previous,
                "LINEAR" => FillPolicy::Linear,
                "ZERO" => FillPolicy::Zero,
                other => {
                    return Err(RexError::InvalidArgument(format!(
                        "Unsupported FILL policy: {other}"
                    )))
                }
            };
            (g.trim(), policy)
        }
        None => (clause.trim(), FillPolicy::None),
    };

    let (fn_name, arg) = parse_agg_expr(group_part)?;
    if fn_name != "TIME" {
        return Err(RexError::InvalidArgument(format!(
            "GROUP BY expects TIME(...), got: {group_part}"
        )));
    }
    let gran = match arg.to_ascii_lowercase().as_str() {
        "1m" => RollupGranularity::OneMin,
        "5m" => RollupGranularity::FiveMin,
        "15m" => RollupGranularity::FifteenMin,
        "1h" => RollupGranularity::OneHour,
        other => {
            return Err(RexError::InvalidArgument(format!(
                "Unsupported TIME granularity: {other}"
            )))
        }
    };
    Ok((gran, fill))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rexdb_common::{ColumnSchema, DataType};
    use rexdb_storage::EngineConfig;
    use std::fs;

    fn energy_cols() -> Vec<ColumnSchema> {
        vec![
            ColumnSchema::new(0, "power_kw", DataType::Float64),
            ColumnSchema::new(1, "total_kwh", DataType::Float64),
        ]
    }

    #[test]
    fn test_m3_energy_96_point_curve_and_fill_policies() {
        let dir = std::env::temp_dir().join("rexdb_m3_96pt_curve");
        let _ = fs::remove_dir_all(&dir);

        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = engine.register_template("pv", energy_cols()).unwrap();
        engine.register_device(1, tpl, "root.st1.inv01").unwrap();

        // 2025-12-16 00:00:00+08:00 aligned timestamp (UTC 2025-12-15 16:00:00)
        let day_start: i64 = 1_765_814_400_000;
        let bucket_ms = 900_000i64; // 15m

        // Write bucket 0 (10 kW) and bucket 2 (30 kW), deliberately leaving bucket 1 empty (gap)
        let ts = vec![day_start + 5_000, day_start + 2 * bucket_ms + 5_000];
        let pw = vec![10.0, 30.0];
        let en = vec![100.0, 110.0];
        engine
            .write_batch(
                "root.st1.inv01",
                ts,
                vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(en))],
            )
            .unwrap();
        engine.flush().unwrap();

        let qe = QueryEngine::new(&engine);
        let end_ts = day_start + 2 * bucket_ms + 10_000;

        let raw_curve = qe
            .query_energy_curve(
                "root.st1.inv01",
                0,
                RollupGranularity::FifteenMin,
                day_start,
                end_ts,
                FillPolicy::None,
            )
            .unwrap();
        assert_eq!(raw_curve.len(), 2);

        let lin_curve = qe
            .query_energy_curve(
                "root.st1.inv01",
                0,
                RollupGranularity::FifteenMin,
                day_start,
                end_ts,
                FillPolicy::Linear,
            )
            .unwrap();
        assert_eq!(lin_curve.len(), 3);
        assert!(lin_curve[1].is_filled);
        assert!((lin_curve[1].avg - 20.0).abs() < 1e-6);

        let prev_curve = qe
            .query_energy_curve(
                "root.st1.inv01",
                0,
                RollupGranularity::FifteenMin,
                day_start,
                end_ts,
                FillPolicy::Previous,
            )
            .unwrap();
        assert_eq!(prev_curve.len(), 3);
        assert!((prev_curve[1].avg - 10.0).abs() < 1e-6);

        let zero_curve = qe
            .query_energy_curve(
                "root.st1.inv01",
                0,
                RollupGranularity::FifteenMin,
                day_start,
                end_ts,
                FillPolicy::Zero,
            )
            .unwrap();
        assert_eq!(zero_curve.len(), 3);
        assert!((zero_curve[1].avg - 0.0).abs() < 1e-6);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m3_counter_delta_with_meter_reset_and_rollover() {
        let dir = std::env::temp_dir().join("rexdb_m3_counter_delta");
        let _ = fs::remove_dir_all(&dir);

        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = engine.register_template("meter", energy_cols()).unwrap();
        engine.register_device(1, tpl, "root.st1.meter01").unwrap();

        let base: i64 = 1_765_814_400_000;
        let b_ms = 900_000i64;
        // Bucket 0: 980 -> 990 (delta = 10)
        // Bucket 1: 995 -> 998 (delta from prev 990 = 8)
        // Bucket 2: meter resets / wraps to 5 -> 12 (reset mode: 12; rollover mod 1000: (1000 - 998) + 12 = 14)
        let ts = vec![
            base + 1_000,
            base + 60_000,
            base + b_ms + 1_000,
            base + b_ms + 60_000,
            base + 2 * b_ms + 1_000,
            base + 2 * b_ms + 60_000,
        ];
        let pw = vec![10.0; 6];
        let kwh = vec![980.0, 990.0, 995.0, 998.0, 5.0, 12.0];
        engine
            .write_batch(
                "root.st1.meter01",
                ts,
                vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(kwh))],
            )
            .unwrap();
        engine.flush().unwrap();

        let qe = QueryEngine::new(&engine);
        let reset_deltas = qe
            .query_counter_delta(
                "root.st1.meter01",
                1,
                RollupGranularity::FifteenMin,
                base,
                base + 3 * b_ms,
                None,
            )
            .unwrap();
        assert_eq!(reset_deltas.len(), 3);
        assert!((reset_deltas[0].delta - 10.0).abs() < 1e-6);
        assert!(!reset_deltas[0].reset_detected);
        assert!((reset_deltas[1].delta - 8.0).abs() < 1e-6);
        assert!(!reset_deltas[1].reset_detected);
        assert!((reset_deltas[2].delta - 12.0).abs() < 1e-6);
        assert!(reset_deltas[2].reset_detected);

        let wrap_deltas = qe
            .query_counter_delta(
                "root.st1.meter01",
                1,
                RollupGranularity::FifteenMin,
                base,
                base + 3 * b_ms,
                Some(1000.0),
            )
            .unwrap();
        assert!((wrap_deltas[2].delta - 14.0).abs() < 1e-6);
        assert!(wrap_deltas[2].reset_detected);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m3_integral_power_to_energy_kwh() {
        let dir = std::env::temp_dir().join("rexdb_m3_integral");
        let _ = fs::remove_dir_all(&dir);

        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = engine.register_template("pv", energy_cols()).unwrap();
        engine.register_device(1, tpl, "root.st1.inv01").unwrap();

        let base: i64 = 1_765_814_400_000;
        // Linearly ramp power from 0 kW at t=0h to 100 kW at t=1h -> exact integral = 50.0 kWh
        let ts = vec![base, base + 1_800_000, base + 3_600_000];
        let pw = vec![0.0, 50.0, 100.0];
        let en = vec![0.0, 12.5, 50.0];
        engine
            .write_batch(
                "root.st1.inv01",
                ts,
                vec![(0, ColumnData::Float64(pw)), (1, ColumnData::Float64(en))],
            )
            .unwrap();

        let qe = QueryEngine::new(&engine);
        let kwh = qe
            .query_integral("root.st1.inv01", 0, base, base + 3_600_000)
            .unwrap();
        assert!((kwh - 50.0).abs() < 1e-6, "got {kwh}");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_m3_table_tag_aggregation_and_sql_executor() {
        let dir = std::env::temp_dir().join("rexdb_m3_table_sql");
        let _ = fs::remove_dir_all(&dir);

        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        engine
            .register_table("pv_plant", vec!["station".into(), "inv".into()], energy_cols())
            .unwrap();
        let d1 = engine
            .register_table_device("pv_plant", &[("station", "st01"), ("inv", "inv01")])
            .unwrap();
        let d2 = engine
            .register_table_device("pv_plant", &[("station", "st01"), ("inv", "inv02")])
            .unwrap();

        let base: i64 = 1_765_814_400_000;
        let ts = vec![base + 1_000, base + 1_801_000]; // 0.5h apart
        engine
            .write_batch(
                &d1.path,
                ts.clone(),
                vec![
                    (0, ColumnData::Float64(vec![40.0, 40.0])),
                    (1, ColumnData::Float64(vec![100.0, 120.0])),
                ],
            )
            .unwrap();
        engine
            .write_batch(
                &d2.path,
                ts,
                vec![
                    (0, ColumnData::Float64(vec![60.0, 60.0])),
                    (1, ColumnData::Float64(vec![200.0, 230.0])),
                ],
            )
            .unwrap();
        engine.flush().unwrap();

        let qe = QueryEngine::new(&engine);
        let station_curve = qe
            .query_table_aggregate(
                "pv_plant",
                "station",
                "st01",
                "power_kw",
                RollupGranularity::OneHour,
                base,
                base + 3_600_000,
            )
            .unwrap();
        assert_eq!(station_curve.len(), 1);
        // Pooled across 2 inverters (2 pts @ 40 kW + 2 pts @ 60 kW): avg = 50 kW, min = 40, max = 60, count = 4
        assert_eq!(station_curve[0].count, 4);
        assert!((station_curve[0].avg - 50.0).abs() < 1e-6);
        assert!((station_curve[0].min - 40.0).abs() < 1e-6);
        assert!((station_curve[0].max - 60.0).abs() < 1e-6);
        assert!((station_curve[0].sum - 200.0).abs() < 1e-6);

        // SQL: LAST
        let last_res = qe
            .execute_sql(&format!("SELECT LAST(power_kw) FROM {}", d1.path))
            .unwrap();
        assert_eq!(last_res, QueryResult::Last(Some((base + 1_801_000, 40.0))));

        // SQL: INTEGRAL (40 kW * 0.5h = 20 kWh)
        let int_res = qe
            .execute_sql(&format!(
                "SELECT INTEGRAL(power_kw) FROM {} WHERE time >= {} AND time <= {}",
                d1.path,
                base,
                base + 3_600_000
            ))
            .unwrap();
        match int_res {
            QueryResult::Integral(v) => assert!((v - 20.0).abs() < 1e-6),
            other => panic!("unexpected {other:?}"),
        }

        // SQL: GROUP BY TIME(15m) FILL(LINEAR)
        let curve_res = qe
            .execute_sql(&format!(
                "SELECT AVG(power_kw) FROM {} WHERE time >= {} AND time <= {} GROUP BY TIME(15m) FILL(LINEAR)",
                d1.path,
                base,
                base + 1_801_000
            ))
            .unwrap();
        match curve_res {
            QueryResult::Curve(pts) => {
                assert_eq!(pts.len(), 3);
                assert!(pts[1].is_filled);
                assert!((pts[1].avg - 40.0).abs() < 1e-6);
            }
            other => panic!("unexpected {other:?}"),
        }

        // SQL: DELETE
        let del_res = qe
            .execute_sql(&format!(
                "DELETE FROM {} WHERE time >= {} AND time <= {}",
                d1.path,
                base + 1_000_000,
                base + 2_000_000
            ))
            .unwrap();
        assert_eq!(del_res, QueryResult::Deleted);

        let last_after_del = qe
            .execute_sql(&format!("SELECT LAST(power_kw) FROM {}", d1.path))
            .unwrap();
        assert_eq!(
            last_after_del,
            QueryResult::Last(Some((base + 1_000, 40.0)))
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
