use rexdb_common::{Result, RexError, Timestamp};

/// Parsed InfluxDB Line Protocol (ILP) point.
///
/// Supported formats:
/// - Tree path: `root.st01.inv01 power_kw=12.5,total_kwh=100.0 1765814400000`
/// - Table+Tags: `pv_plant,station=st01,inv=inv01 power_kw=12.5,total_kwh=100.0 1765814400000`
#[derive(Debug, Clone)]
pub struct IlpLine {
    pub measurement: String,
    pub tags: Vec<(String, String)>,
    pub fields: Vec<(String, f64)>,
    pub timestamp: Timestamp,
}

impl IlpLine {
    /// Canonical RexDB target path (either Tree path or `tbl::<measurement>/<k>=<v>...`).
    pub fn canonical_device_path(&self) -> String {
        if self.tags.is_empty() {
            self.measurement.clone()
        } else {
            let mut p = format!("tbl::{}", self.measurement);
            for (k, v) in &self.tags {
                p.push('/');
                p.push_str(k);
                p.push('=');
                p.push_str(v);
            }
            p
        }
    }
}

pub fn parse_ilp_batch(body: &str) -> Result<Vec<IlpLine>> {
    let mut lines = Vec::new();
    for raw_line in body.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        lines.push(parse_ilp_line(trimmed)?);
    }
    Ok(lines)
}

pub fn parse_ilp_line(line: &str) -> Result<IlpLine> {
    let mut parts = line.split_whitespace();
    let head = parts
        .next()
        .ok_or_else(|| RexError::InvalidFormat("Empty ILP line".into()))?;
    let fields_str = parts
        .next()
        .ok_or_else(|| RexError::InvalidFormat(format!("ILP line missing fields: {line}")))?;
    let ts_str = parts
        .next()
        .ok_or_else(|| RexError::InvalidFormat(format!("ILP line missing timestamp: {line}")))?;

    let mut head_parts = head.split(',');
    let measurement = head_parts
        .next()
        .unwrap_or("")
        .trim()
        .to_string();
    if measurement.is_empty() {
        return Err(RexError::InvalidFormat("ILP measurement is empty".into()));
    }

    let mut tags = Vec::new();
    for kv in head_parts {
        let (k, v) = kv
            .split_once('=')
            .ok_or_else(|| RexError::InvalidFormat(format!("Invalid ILP tag: {kv}")))?;
        tags.push((k.trim().to_string(), v.trim().to_string()));
    }

    let mut fields = Vec::new();
    for kv in fields_str.split(',') {
        let (k, v_raw) = kv
            .split_once('=')
            .ok_or_else(|| RexError::InvalidFormat(format!("Invalid ILP field: {kv}")))?;
        let v_clean = v_raw.trim().trim_end_matches('i');
        let val = v_clean.parse::<f64>().map_err(|_| {
            RexError::InvalidFormat(format!("Invalid numeric ILP field value: {v_raw}"))
        })?;
        fields.push((k.trim().to_string(), val));
    }
    if fields.is_empty() {
        return Err(RexError::InvalidFormat("ILP line has no fields".into()));
    }

    let timestamp = ts_str.parse::<i64>().map_err(|_| {
        RexError::InvalidFormat(format!("Invalid ILP timestamp: {ts_str}"))
    })?;

    Ok(IlpLine {
        measurement,
        tags,
        fields,
        timestamp,
    })
}
