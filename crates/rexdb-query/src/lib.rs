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

/// Time aggregation window for `GROUP BY TIME(<n><unit>)`.
///
/// Built-in rollup windows (`1m`, `5m`, `15m`, `1h`) route to the pre-aggregated `.rxf`
/// `RollupRegion` + F1 dirty-bucket fast path; any other positive `<n><s|m|h|d>` window
/// routes to exact `query_range` bucket aggregation protected by `QueryExecutionPool`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TimeWindow {
    Rollup(RollupGranularity),
    CustomMs(i64),
}

impl TimeWindow {
    /// Parses `<n><unit>` where `<n>` is a positive integer and `<unit>` is one of
    /// `s` (seconds), `m` (minutes), `h` (hours), `d` (days).
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        if trimmed.len() < 2 || !trimmed.is_ascii() {
            return Err(RexError::InvalidArgument(format!(
                "Invalid TIME window '{raw}': expected <n><s|m|h|d> with n > 0"
            )));
        }
        let unit = trimmed.as_bytes()[trimmed.len() - 1].to_ascii_lowercase();
        let unit_ms: i64 = match unit {
            b's' => 1_000,
            b'm' => 60_000,
            b'h' => 3_600_000,
            b'd' => 86_400_000,
            _ => {
                return Err(RexError::InvalidArgument(format!(
                    "Unsupported TIME window unit in '{raw}': expected s, m, h, or d"
                )));
            }
        };
        let num_str = &trimmed[..trimmed.len() - 1];
        if num_str.starts_with('+') || num_str.trim() != num_str {
            return Err(RexError::InvalidArgument(format!(
                "Invalid TIME window '{raw}': expected positive integer before unit"
            )));
        }
        let n = num_str.parse::<i64>().map_err(|_| {
            RexError::InvalidArgument(format!(
                "Invalid TIME window '{raw}': expected positive integer before unit"
            ))
        })?;
        if n <= 0 {
            return Err(RexError::InvalidArgument(format!(
                "Invalid TIME window '{raw}': duration must be > 0"
            )));
        }
        let total_ms = n.checked_mul(unit_ms).ok_or_else(|| {
            RexError::InvalidArgument(format!("TIME window '{raw}' overflows i64 milliseconds"))
        })?;
        Ok(match total_ms {
            60_000 => Self::Rollup(RollupGranularity::OneMin),
            300_000 => Self::Rollup(RollupGranularity::FiveMin),
            900_000 => Self::Rollup(RollupGranularity::FifteenMin),
            3_600_000 => Self::Rollup(RollupGranularity::OneHour),
            ms => Self::CustomMs(ms),
        })
    }

    pub fn as_ms(self) -> i64 {
        match self {
            Self::Rollup(g) => g.as_ms(),
            Self::CustomMs(ms) => ms,
        }
    }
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
        self.query_energy_curve_window(
            device_path,
            col_id,
            TimeWindow::Rollup(granularity),
            start_ts,
            end_ts,
            fill,
        )
    }

    /// Aligned energy curve supporting both built-in pre-aggregated rollup granularities
    /// (`1m / 5m / 15m / 1h`, zero-regression fast path) and arbitrary custom windows
    /// (`10s`, `30s`, `2m`, `6h`, `1d`, etc.) via `query_range` protected by `QueryExecutionPool`.
    pub fn query_energy_curve_window(
        &self,
        device_path: &str,
        col_id: ColumnId,
        window: TimeWindow,
        start_ts: Timestamp,
        end_ts: Timestamp,
        fill: FillPolicy,
    ) -> Result<Vec<CurvePoint>> {
        if fill != FillPolicy::None && (start_ts == i64::MIN || end_ts == i64::MAX) {
            return Err(RexError::InvalidArgument(
                "FILL policy requires bounded WHERE time >= T1 AND time <= T2".into(),
            ));
        }
        let buckets = match window {
            TimeWindow::Rollup(granularity) => self
                .engine
                .query_rollup(device_path, col_id, granularity, start_ts, end_ts)?,
            TimeWindow::CustomMs(step_ms) => self
                .engine
                .query_rollup_custom(device_path, col_id, step_ms, start_ts, end_ts)?,
        };
        Ok(apply_fill_policy(
            &buckets,
            window.as_ms(),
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
        self.query_counter_delta_window(
            device_path,
            col_id,
            TimeWindow::Rollup(granularity),
            start_ts,
            end_ts,
            rollover_modulus,
        )
    }

    /// Cumulative meter delta (`COUNTER_DELTA`) supporting both built-in rollup granularities
    /// and arbitrary custom `TimeWindow` durations.
    pub fn query_counter_delta_window(
        &self,
        device_path: &str,
        col_id: ColumnId,
        window: TimeWindow,
        start_ts: Timestamp,
        end_ts: Timestamp,
        rollover_modulus: Option<f64>,
    ) -> Result<Vec<CounterDeltaPoint>> {
        let buckets = match window {
            TimeWindow::Rollup(granularity) => self
                .engine
                .query_rollup(device_path, col_id, granularity, start_ts, end_ts)?,
            TimeWindow::CustomMs(step_ms) => self
                .engine
                .query_rollup_custom(device_path, col_id, step_ms, start_ts, end_ts)?,
        };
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
    /// - `SELECT LAST(col) FROM device [WHERE ...]`
    /// - `SELECT AVG(col) FROM device WHERE time >= T1 AND time <= T2 GROUP BY TIME(<n><s|m|h|d>) [FILL(LINEAR|PREVIOUS|ZERO|NONE)]`
    /// - `SELECT COUNTER_DELTA(col) FROM device WHERE time >= T1 AND time <= T2 GROUP BY TIME(<n><s|m|h|d>)`
    /// - `SELECT INTEGRAL(col) FROM device WHERE time >= T1 AND time <= T2`
    /// - `DELETE FROM device WHERE time >= T1 AND time <= T2`
    pub fn execute_sql(&self, sql: &str) -> Result<QueryResult> {
        let cleaned = sql.trim().trim_end_matches(';').trim();
        let upper = cleaned.to_ascii_uppercase();

        if upper.starts_with("DELETE FROM ") {
            let rest = &cleaned[12..];
            let (device, where_clause) = split_keyword_ci(rest, " WHERE ")
                .ok_or_else(|| RexError::InvalidArgument("DELETE requires WHERE clause".into()))?;
            let parsed = parse_where_clause(where_clause)?;
            if parsed.empty_time_range {
                return Err(RexError::InvalidArgument(
                    "WHERE start_ts must be <= end_ts".into(),
                ));
            }
            let target_dev = resolve_target_device(device.trim(), &parsed.tag_filters)?;
            self.engine
                .delete_range(&target_dev, None, parsed.start_ts, parsed.end_ts)?;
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
            None => {
                let trimmed = from_rest.trim_end();
                if trimmed.len() >= 6
                    && trimmed.as_bytes()[trimmed.len() - 6..].eq_ignore_ascii_case(b" WHERE")
                {
                    return Err(RexError::InvalidArgument("Empty WHERE clause".into()));
                }
                (trimmed.trim(), None)
            }
        };

        match func_name.as_str() {
            "LAST" => match after_where_opt {
                None => {
                    let col_id = self.engine.resolve_column_id(device_part, &col_name)?;
                    let res = self.engine.query_last(device_part, col_id)?;
                    Ok(QueryResult::Last(res))
                }
                Some(where_str) => {
                    let parsed = parse_where_clause(where_str)?;
                    let target_dev = resolve_target_device(device_part, &parsed.tag_filters)?;
                    let col_id = self.engine.resolve_column_id(&target_dev, &col_name)?;
                    if !parsed.has_time_filter {
                        // O(1) fast path preserved when WHERE has no time bounds
                        let res = self.engine.query_last(&target_dev, col_id)?;
                        Ok(QueryResult::Last(res))
                    } else if parsed.empty_time_range {
                        Ok(QueryResult::Last(None))
                    } else {
                        let res = self.engine.query_last_in_range(
                            &target_dev,
                            col_id,
                            parsed.start_ts,
                            parsed.end_ts,
                        )?;
                        Ok(QueryResult::Last(res))
                    }
                }
            },
            "INTEGRAL" => {
                let where_str = after_where_opt.ok_or_else(|| {
                    RexError::InvalidArgument("INTEGRAL requires WHERE time range".into())
                })?;
                let parsed = parse_where_clause(where_str)?;
                let target_dev = resolve_target_device(device_part, &parsed.tag_filters)?;
                let col_id = self.engine.resolve_column_id(&target_dev, &col_name)?;
                if parsed.empty_time_range {
                    return Ok(QueryResult::Integral(0.0));
                }
                let kwh = self
                    .query_integral(&target_dev, col_id, parsed.start_ts, parsed.end_ts)?;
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
                let parsed = parse_where_clause(time_part)?;
                let target_dev = resolve_target_device(device_part, &parsed.tag_filters)?;
                let col_id = self.engine.resolve_column_id(&target_dev, &col_name)?;
                let (window, _) = parse_group_by_and_fill(group_part)?;
                if parsed.empty_time_range {
                    return Ok(QueryResult::CounterDeltas(Vec::new()));
                }
                let deltas = self.query_counter_delta_window(
                    &target_dev,
                    col_id,
                    window,
                    parsed.start_ts,
                    parsed.end_ts,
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
                let parsed = parse_where_clause(time_part)?;
                let target_dev = resolve_target_device(device_part, &parsed.tag_filters)?;
                let col_id = self.engine.resolve_column_id(&target_dev, &col_name)?;
                let (window, fill) = parse_group_by_and_fill(group_part)?;
                if parsed.empty_time_range {
                    return Ok(QueryResult::Curve(Vec::new()));
                }
                let curve = self.query_energy_curve_window(
                    &target_dev,
                    col_id,
                    window,
                    parsed.start_ts,
                    parsed.end_ts,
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
    step: i64,
    start_ts: Timestamp,
    end_ts: Timestamp,
    tz_offset_ms: i64,
    fill: FillPolicy,
) -> Vec<CurvePoint> {
    if fill == FillPolicy::None {
        return buckets.iter().map(CurvePoint::from_bucket).collect();
    }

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
        match cur.checked_add(step) {
            Some(next) if next > cur => cur = next,
            _ => break,
        }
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

#[derive(Debug, Clone)]
struct ParsedWhere {
    has_time_filter: bool,
    start_ts: Timestamp,
    end_ts: Timestamp,
    empty_time_range: bool,
    tag_filters: Vec<(String, String)>,
}

fn resolve_target_device(device_part: &str, tag_filters: &[(String, String)]) -> Result<String> {
    if tag_filters.is_empty() {
        return Ok(device_part.to_string());
    }
    if device_part.starts_with("tbl::") {
        return Err(RexError::InvalidArgument(format!(
            "Cannot combine canonical table path '{device_part}' with tag WHERE predicates"
        )));
    }
    let mut out = format!("tbl::{device_part}");
    for (k, v) in tag_filters {
        out.push('/');
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
    Ok(out)
}

/// Splits a WHERE clause on case-insensitive whitespace-delimited `AND` outside quotes.
fn split_where_and(input: &str) -> Result<Vec<&str>> {
    let bytes = input.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut quote: Option<u8> = None;

    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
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
                parts.push(&input[start..ws_start]);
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

    if quote.is_some() {
        return Err(RexError::InvalidArgument(format!(
            "Unterminated quote in WHERE clause: {input}"
        )));
    }
    parts.push(&input[start..]);
    Ok(parts)
}

fn parse_where_clause(where_clause: &str) -> Result<ParsedWhere> {
    let trimmed = where_clause.trim();
    if trimmed.is_empty() {
        return Err(RexError::InvalidArgument("Empty WHERE clause".into()));
    }
    // Reject leading bare "AND ..." (e.g. "WHERE AND time >= 1")
    if trimmed.len() >= 3
        && trimmed.as_bytes()[..3].eq_ignore_ascii_case(b"AND")
        && (trimmed.len() == 3 || trimmed.as_bytes()[3].is_ascii_whitespace())
    {
        return Err(RexError::InvalidArgument(format!(
            "Unexpected leading AND in WHERE clause: {where_clause}"
        )));
    }

    let parts = split_where_and(trimmed)?;
    let mut has_time_filter = false;
    let mut start_ts = i64::MIN;
    let mut end_ts = i64::MAX;
    let mut empty_time_range = false;
    let mut tag_filters = Vec::new();

    for raw_part in parts {
        let p = raw_part.trim();
        if p.is_empty() {
            return Err(RexError::InvalidArgument(format!(
                "Empty predicate in WHERE clause: {where_clause}"
            )));
        }

        let is_time_lhs = p.len() >= 4
            && p.as_bytes()[..4].eq_ignore_ascii_case(b"TIME")
            && (p.len() == 4
                || matches!(
                    p.as_bytes()[4],
                    b' ' | b'\t' | b'\r' | b'\n' | b'>' | b'<' | b'=' | b'!'
                ));

        if is_time_lhs {
            let after_time = p[4..].trim_start();
            let (op, rhs_raw) = if let Some(rest) = after_time.strip_prefix(">=") {
                (">=", rest)
            } else if let Some(rest) = after_time.strip_prefix("<=") {
                ("<=", rest)
            } else if after_time.starts_with("==")
                || after_time.starts_with("!=")
                || after_time.starts_with("<>")
            {
                return Err(RexError::InvalidArgument(format!(
                    "Unsupported time operator in WHERE predicate: {p}"
                )));
            } else if let Some(rest) = after_time.strip_prefix('>') {
                (">", rest)
            } else if let Some(rest) = after_time.strip_prefix('<') {
                ("<", rest)
            } else if let Some(rest) = after_time.strip_prefix('=') {
                ("=", rest)
            } else {
                return Err(RexError::InvalidArgument(format!(
                    "Invalid time predicate in WHERE clause: {p}"
                )));
            };

            let val_str = rhs_raw.trim();
            let v = val_str.parse::<i64>().map_err(|_| {
                RexError::InvalidArgument(format!(
                    "Invalid timestamp '{val_str}' in WHERE predicate: {p}"
                ))
            })?;
            has_time_filter = true;
            match op {
                ">=" => start_ts = start_ts.max(v),
                "<=" => end_ts = end_ts.min(v),
                ">" => {
                    if v == i64::MAX {
                        empty_time_range = true;
                    } else {
                        start_ts = start_ts.max(v + 1);
                    }
                }
                "<" => {
                    if v == i64::MIN {
                        empty_time_range = true;
                    } else {
                        end_ts = end_ts.min(v - 1);
                    }
                }
                "=" => {
                    start_ts = start_ts.max(v);
                    end_ts = end_ts.min(v);
                }
                _ => unreachable!(),
            }
            continue;
        }

        // Tag equality predicate: `<tag_key> = '<val>'` or `<tag_key> = "<val>"`
        let Some(eq_idx) = p.find('=') else {
            return Err(RexError::InvalidArgument(format!(
                "Invalid WHERE predicate: {p}"
            )));
        };
        if eq_idx == 0
            || p.as_bytes().get(eq_idx.saturating_sub(1)) == Some(&b'!')
            || p.as_bytes().get(eq_idx.saturating_sub(1)) == Some(&b'<')
            || p.as_bytes().get(eq_idx.saturating_sub(1)) == Some(&b'>')
            || p.as_bytes().get(eq_idx + 1) == Some(&b'=')
        {
            return Err(RexError::InvalidArgument(format!(
                "Invalid WHERE predicate: {p}"
            )));
        }
        let key = p[..eq_idx].trim();
        let val_raw = p[eq_idx + 1..].trim();
        if key.is_empty() || key.bytes().any(|b| b.is_ascii_whitespace()) {
            return Err(RexError::InvalidArgument(format!(
                "Invalid column/tag name in WHERE predicate: {p}"
            )));
        }
        let quote_char = match val_raw.as_bytes().first().copied() {
            Some(b'\'') => '\'',
            Some(b'"') => '"',
            _ => {
                return Err(RexError::InvalidArgument(format!(
                    "Tag filter value must be quoted in WHERE predicate: {p}"
                )));
            }
        };
        if val_raw.len() < 3 || !val_raw.ends_with(quote_char) {
            return Err(RexError::InvalidArgument(format!(
                "Invalid quoted tag value in WHERE predicate: {p}"
            )));
        }
        let inner = &val_raw[1..val_raw.len() - 1];
        if inner.contains(quote_char) {
            return Err(RexError::InvalidArgument(format!(
                "Unexpected trailing syntax in WHERE predicate: {p}"
            )));
        }
        tag_filters.push((key.to_string(), inner.to_string()));
    }

    if start_ts > end_ts {
        empty_time_range = true;
    }

    Ok(ParsedWhere {
        has_time_filter,
        start_ts,
        end_ts,
        empty_time_range,
        tag_filters,
    })
}

fn parse_group_by_and_fill(clause: &str) -> Result<(TimeWindow, FillPolicy)> {
    let (group_part, fill) = match split_keyword_ci(clause, " FILL(") {
        Some((g, f)) => {
            let trimmed_f = f.trim();
            if !trimmed_f.ends_with(')') {
                return Err(RexError::InvalidArgument(format!(
                    "Malformed FILL clause: FILL({f}"
                )));
            }
            let f_val = trimmed_f[..trimmed_f.len() - 1].trim().to_ascii_uppercase();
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
    let window = TimeWindow::parse(&arg)?;
    Ok((window, fill))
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

    #[test]
    fn test_a1_1_last_with_where_filtering_and_dedup() {
        let dir = std::env::temp_dir().join("rexdb_a1_1_last_where");
        let _ = fs::remove_dir_all(&dir);

        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = engine.register_template("pv", energy_cols()).unwrap();
        engine.register_device(1, tpl, "root.a1.inv01").unwrap();

        // Also register table model to verify `FROM m WHERE device = 'd1' AND time <= ...`
        engine
            .register_table("m", vec!["device".into()], vec![ColumnSchema::new(0, "v", DataType::Float64)])
            .unwrap();
        let td = engine
            .register_table_device("m", &[("device", "d1")])
            .unwrap();

        // Batch 1 (flushed to .rxf): (1000, 10.0), (2000, 20.0), (3000, 30.0)
        engine
            .write_batch(
                "root.a1.inv01",
                vec![1000, 2000, 3000],
                vec![
                    (0, ColumnData::Float64(vec![10.0, 20.0, 30.0])),
                    (1, ColumnData::Float64(vec![1.0, 2.0, 3.0])),
                ],
            )
            .unwrap();
        engine
            .write_batch(
                &td.path,
                vec![1000, 2000, 3000],
                vec![(0, ColumnData::Float64(vec![10.0, 20.0, 30.0]))],
            )
            .unwrap();
        engine.flush().unwrap();

        // Duplicate timestamp overwrite in memtable: t=2000 updated from 20.0 -> 25.0
        engine
            .write_batch(
                "root.a1.inv01",
                vec![2000],
                vec![
                    (0, ColumnData::Float64(vec![25.0])),
                    (1, ColumnData::Float64(vec![2.5])),
                ],
            )
            .unwrap();

        let qe = QueryEngine::new(&engine);

        // No WHERE -> fast path returns global last (3000, 30.0)
        assert_eq!(
            qe.execute_sql("SELECT LAST(power_kw) FROM root.a1.inv01").unwrap(),
            QueryResult::Last(Some((3000, 30.0)))
        );
        // Single-sided <= 2000 -> deduplicated latest value (2000, 25.0)
        assert_eq!(
            qe.execute_sql("SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time <= 2000").unwrap(),
            QueryResult::Last(Some((2000, 25.0)))
        );
        // Single-sided < 2000 -> (1000, 10.0)
        assert_eq!(
            qe.execute_sql("SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time < 2000").unwrap(),
            QueryResult::Last(Some((1000, 10.0)))
        );
        // Single-sided >= 2000 -> (3000, 30.0)
        assert_eq!(
            qe.execute_sql("SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time >= 2000").unwrap(),
            QueryResult::Last(Some((3000, 30.0)))
        );
        // Single-sided > 2000 -> (3000, 30.0)
        assert_eq!(
            qe.execute_sql("SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time > 2000").unwrap(),
            QueryResult::Last(Some((3000, 30.0)))
        );
        // Double-sided >= 1000 AND < 3000 -> (2000, 25.0)
        assert_eq!(
            qe.execute_sql("SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time >= 1000 AND time < 3000").unwrap(),
            QueryResult::Last(Some((2000, 25.0)))
        );
        // Equality time = 2000 (no spaces around =) -> (2000, 25.0)
        assert_eq!(
            qe.execute_sql("SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time=2000").unwrap(),
            QueryResult::Last(Some((2000, 25.0)))
        );
        // Empty range (>= 4000, < 1000, = 1500, > 2000 AND < 2001) -> None (never padded with 0)
        for empty_sql in [
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time >= 4000",
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time < 1000",
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time = 1500",
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time > 2000 AND time < 2001",
        ] {
            assert_eq!(
                qe.execute_sql(empty_sql).unwrap(),
                QueryResult::Last(None),
                "sql={empty_sql}"
            );
        }

        // Table-model spec example: `FROM m WHERE device = 'd1' [AND time ...]`
        assert_eq!(
            qe.execute_sql("SELECT LAST(v) FROM m WHERE device = 'd1'").unwrap(),
            QueryResult::Last(Some((3000, 30.0)))
        );
        assert_eq!(
            qe.execute_sql("SELECT LAST(v) FROM m WHERE device = 'd1' AND time <= 2000").unwrap(),
            QueryResult::Last(Some((2000, 20.0)))
        );
        assert_eq!(
            qe.execute_sql("SELECT LAST(v) FROM m WHERE device = 'd1' AND time >= 4000").unwrap(),
            QueryResult::Last(None)
        );

        // Invalid syntax / timestamps must return Err (InvalidArgument -> HTTP 400)
        for bad_sql in [
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE   ",
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time >= abc",
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time == 2000",
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time != 2000",
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time >= 1000 OR time <= 2000",
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE AND time >= 1000",
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE time >= 1000 AND",
            "SELECT LAST(power_kw) FROM root.a1.inv01 WHERE bogus_predicate",
        ] {
            assert!(
                matches!(qe.execute_sql(bad_sql), Err(RexError::InvalidArgument(_))),
                "expected InvalidArgument for: {bad_sql}"
            );
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_a1_2_custom_group_by_time_windows() {
        // 1. Parser coverage: built-in fast path vs custom windows vs invalid windows
        assert_eq!(TimeWindow::parse("1m").unwrap(), TimeWindow::Rollup(RollupGranularity::OneMin));
        assert_eq!(TimeWindow::parse("60s").unwrap(), TimeWindow::Rollup(RollupGranularity::OneMin));
        assert_eq!(TimeWindow::parse("5m").unwrap(), TimeWindow::Rollup(RollupGranularity::FiveMin));
        assert_eq!(TimeWindow::parse("15m").unwrap(), TimeWindow::Rollup(RollupGranularity::FifteenMin));
        assert_eq!(TimeWindow::parse("1h").unwrap(), TimeWindow::Rollup(RollupGranularity::OneHour));
        assert_eq!(TimeWindow::parse("60m").unwrap(), TimeWindow::Rollup(RollupGranularity::OneHour));

        assert_eq!(TimeWindow::parse("10s").unwrap(), TimeWindow::CustomMs(10_000));
        assert_eq!(TimeWindow::parse("30s").unwrap(), TimeWindow::CustomMs(30_000));
        assert_eq!(TimeWindow::parse("2m").unwrap(), TimeWindow::CustomMs(120_000));
        assert_eq!(TimeWindow::parse("10m").unwrap(), TimeWindow::CustomMs(600_000));
        assert_eq!(TimeWindow::parse("6h").unwrap(), TimeWindow::CustomMs(6 * 3_600_000));
        assert_eq!(TimeWindow::parse("1d").unwrap(), TimeWindow::CustomMs(86_400_000));

        for bad in ["", "0s", "0m", "-10s", "-1h", "10x", "10ms", "1.5m", "s", "+5m", "abc", "9999999999999999d"] {
            assert!(TimeWindow::parse(bad).is_err(), "expected error for window '{bad}'");
        }

        // 2. End-to-end exact bucket computation for 10s, 30s, 2m, 10m, 6h, 1d + empty bucket omission
        let dir = std::env::temp_dir().join("rexdb_a1_2_custom_windows");
        let _ = fs::remove_dir_all(&dir);

        let engine = RexEngine::open(&dir, EngineConfig::default()).unwrap();
        let tpl = engine.register_template("pv", energy_cols()).unwrap();
        engine.register_device(1, tpl, "root.a1.cw01").unwrap();

        // 2025-12-16 00:00:00+08:00 (exact day & 6h & 10m & 2m & 30s & 10s boundary)
        let day0: i64 = 1_765_814_400_000;
        let ts = vec![
            day0 + 1_000,               // 10s bucket 0: 10.0
            day0 + 5_000,               // 10s bucket 0: 30.0 -> count=2, sum=40, min=10, max=30, avg=20, first=10, last=30
            day0 + 25_000,              // 10s bucket 2 (bucket 1 is empty!): 50.0
            day0 + 130_000,             // 2m bucket 1 (120s..240s): 70.0
            day0 + 6 * 3_600_000 + 500, // 6h bucket 1: 90.0
            day0 + 86_400_000 + 500,    // next day (1d bucket 1): 110.0
        ];
        let vals = vec![10.0, 30.0, 50.0, 70.0, 90.0, 110.0];
        engine
            .write_batch(
                "root.a1.cw01",
                ts.clone(),
                vec![
                    (0, ColumnData::Float64(vals)),
                    (1, ColumnData::Float64(vec![1.0; 6])),
                ],
            )
            .unwrap();
        engine.flush().unwrap();

        let qe = QueryEngine::new(&engine);

        // 10s window over first 30s: bucket 0 (count=2) and bucket 2 (count=1); bucket 1 omitted!
        let res_10s = qe
            .execute_sql(&format!(
                "SELECT AVG(power_kw) FROM root.a1.cw01 WHERE time >= {day0} AND time <= {} GROUP BY TIME(10s)",
                day0 + 29_999
            ))
            .unwrap();
        match res_10s {
            QueryResult::Curve(pts) => {
                assert_eq!(pts.len(), 2, "empty 10s bucket must not be emitted: {pts:?}");
                assert_eq!(pts[0].bucket_ts, day0);
                assert_eq!(pts[0].count, 2);
                assert!((pts[0].sum - 40.0).abs() < 1e-6);
                assert!((pts[0].min - 10.0).abs() < 1e-6);
                assert!((pts[0].max - 30.0).abs() < 1e-6);
                assert!((pts[0].avg - 20.0).abs() < 1e-6);
                assert!((pts[0].first - 10.0).abs() < 1e-6);
                assert!((pts[0].last - 30.0).abs() < 1e-6);
                assert_eq!(pts[0].first_ts, day0 + 1_000);
                assert_eq!(pts[0].last_ts, day0 + 5_000);

                assert_eq!(pts[1].bucket_ts, day0 + 20_000);
                assert_eq!(pts[1].count, 1);
                assert!((pts[1].avg - 50.0).abs() < 1e-6);
            }
            other => panic!("unexpected {other:?}"),
        }

        // 30s window over first 30s -> 1 bucket containing all 3 points (10, 30, 50)
        let res_30s = qe
            .execute_sql(&format!(
                "SELECT SUM(power_kw) FROM root.a1.cw01 WHERE time >= {day0} AND time <= {} GROUP BY TIME(30s)",
                day0 + 29_999
            ))
            .unwrap();
        match res_30s {
            QueryResult::Curve(pts) => {
                assert_eq!(pts.len(), 1);
                assert_eq!(pts[0].count, 3);
                assert!((pts[0].sum - 90.0).abs() < 1e-6);
                assert!((pts[0].avg - 30.0).abs() < 1e-6);
            }
            other => panic!("unexpected {other:?}"),
        }

        // 2m window over first 4 minutes -> 2 buckets: [0..120s) count=3, [120s..240s) count=1
        let res_2m = qe
            .execute_sql(&format!(
                "SELECT AVG(power_kw) FROM root.a1.cw01 WHERE time >= {day0} AND time <= {} GROUP BY TIME(2m)",
                day0 + 240_000
            ))
            .unwrap();
        match res_2m {
            QueryResult::Curve(pts) => {
                assert_eq!(pts.len(), 2);
                assert_eq!(pts[0].bucket_ts, day0);
                assert_eq!(pts[0].count, 3);
                assert_eq!(pts[1].bucket_ts, day0 + 120_000);
                assert_eq!(pts[1].count, 1);
                assert!((pts[1].avg - 70.0).abs() < 1e-6);
            }
            other => panic!("unexpected {other:?}"),
        }

        // 6h window over 12h -> 2 buckets: [0..6h) count=4, [6h..12h) count=1
        let res_6h = qe
            .execute_sql(&format!(
                "SELECT MAX(power_kw) FROM root.a1.cw01 WHERE time >= {day0} AND time <= {} GROUP BY TIME(6h)",
                day0 + 12 * 3_600_000
            ))
            .unwrap();
        match res_6h {
            QueryResult::Curve(pts) => {
                assert_eq!(pts.len(), 2);
                assert_eq!(pts[0].bucket_ts, day0);
                assert_eq!(pts[0].count, 4);
                assert!((pts[0].max - 70.0).abs() < 1e-6);
                assert_eq!(pts[1].bucket_ts, day0 + 6 * 3_600_000);
                assert_eq!(pts[1].count, 1);
                assert!((pts[1].max - 90.0).abs() < 1e-6);
            }
            other => panic!("unexpected {other:?}"),
        }

        // 1d window over 2 days -> 2 buckets: day0 (count=5, sum=250) and day1 (count=1, sum=110)
        let res_1d = qe
            .execute_sql(&format!(
                "SELECT COUNT(power_kw) FROM root.a1.cw01 WHERE time >= {day0} AND time <= {} GROUP BY TIME(1d)",
                day0 + 2 * 86_400_000
            ))
            .unwrap();
        match res_1d {
            QueryResult::Curve(pts) => {
                assert_eq!(pts.len(), 2);
                assert_eq!(pts[0].bucket_ts, day0);
                assert_eq!(pts[0].count, 5);
                assert!((pts[0].sum - 250.0).abs() < 1e-6);
                assert_eq!(pts[1].bucket_ts, day0 + 86_400_000);
                assert_eq!(pts[1].count, 1);
                assert!((pts[1].sum - 110.0).abs() < 1e-6);
            }
            other => panic!("unexpected {other:?}"),
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
