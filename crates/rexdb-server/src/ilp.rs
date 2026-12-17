use rexdb_common::{DataType, Result, RexError, Timestamp};
use rexdb_schema::{split_outside_backticks, validate_device_path, validate_segment};

/// Typed field value parsed from an ILP line.
///
/// Auto-inference rules:
/// - Bare numeric literal (`12`, `12.5`, `-3.14e2`) -> `Float64` (never `Float32`)
/// - Double-quoted string (`"running"`) -> `String`
/// - Explicit integer suffix (`123i`) -> `Int64`
/// - Explicit boolean (`true` / `false`) -> `Boolean`
#[derive(Debug, Clone, PartialEq)]
pub enum IlpValue {
    Float64(f64),
    Int64(i64),
    Boolean(bool),
    String(String),
}

impl IlpValue {
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Float64(_) => DataType::Float64,
            Self::Int64(_) => DataType::Int64,
            Self::Boolean(_) => DataType::Boolean,
            Self::String(_) => DataType::String,
        }
    }
}

/// Parsed InfluxDB Line Protocol (ILP) point.
///
/// Supported formats:
/// - Tree path: ``root.test01.`rt@1` power_kw=12.5,status="ok" 1765814400000``
/// - Table+Tags: `pv_plant,station=st01,inv=inv01 power_kw=12.5,cnt=10i,online=true 1765814400000`
#[derive(Debug, Clone)]
pub struct IlpLine {
    pub line_no: usize,
    pub measurement: String,
    pub tags: Vec<(String, String)>,
    pub fields: Vec<(String, IlpValue)>,
    pub timestamp: Timestamp,
}

impl IlpLine {
    /// Canonical RexDB target path (either Tree path or `tbl::<measurement>/<k>=<v>...`).
    /// TAGs are canonically sorted by key so tag order in ILP does not create duplicate devices.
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

/// Parses an ILP batch into `(valid_lines, parse_errors)` so callers can isolate bad lines
/// while still ingesting valid lines in the same batch.
pub fn parse_ilp_batch_lenient(body: &str) -> (Vec<IlpLine>, Vec<(usize, String)>) {
    let mut lines = Vec::new();
    let mut errors = Vec::new();
    for (idx, raw_line) in body.lines().enumerate() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let line_no = idx + 1;
        match parse_ilp_line_with_no(trimmed, line_no) {
            Ok(line) => lines.push(line),
            Err(e) => errors.push((line_no, e.to_string())),
        }
    }
    (lines, errors)
}

pub fn parse_ilp_batch(body: &str) -> Result<Vec<IlpLine>> {
    let mut lines = Vec::new();
    for (idx, raw_line) in body.lines().enumerate() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        lines.push(parse_ilp_line_with_no(trimmed, idx + 1)?);
    }
    Ok(lines)
}

pub fn parse_ilp_line(line: &str) -> Result<IlpLine> {
    parse_ilp_line_with_no(line, 1)
}

fn parse_ilp_line_with_no(line: &str, line_no: usize) -> Result<IlpLine> {
    let (head, fields_str, ts_str) = split_ilp_sections(line)?;

    let head_parts = split_outside_backticks(head, ',')?;
    let measurement = head_parts
        .first()
        .copied()
        .unwrap_or("")
        .trim()
        .to_string();
    if measurement.is_empty() {
        return Err(RexError::InvalidFormat("ILP measurement is empty".into()));
    }

    let mut tags = Vec::new();
    for kv in &head_parts[1..] {
        let eq_parts = split_outside_backticks(kv, '=')?;
        if eq_parts.len() < 2 {
            return Err(RexError::InvalidFormat(format!("Invalid ILP tag: {kv}")));
        }
        let k = eq_parts[0].trim();
        let v = kv[eq_parts[0].len() + 1..].trim();
        validate_segment(k)?;
        if v.is_empty() {
            return Err(RexError::InvalidFormat(format!(
                "Empty ILP tag value for '{k}'"
            )));
        }
        tags.push((k.to_string(), v.to_string()));
    }
    // Canonical tag sort so `a=1,b=2` and `b=2,a=1` map to the same device
    tags.sort_by(|a, b| a.0.cmp(&b.0));

    // Validate measurement path:
    // - No tags -> Tree device path (e.g. `root.test01.`rt@1``)
    // - With tags -> Table name segment
    if tags.is_empty() {
        validate_device_path(&measurement)?;
    } else {
        validate_segment(&measurement)?;
    }

    let field_entries = split_fields_csv(fields_str)?;
    let mut fields = Vec::with_capacity(field_entries.len());
    for kv in field_entries {
        let eq_idx = find_eq_outside_backticks(kv)
            .ok_or_else(|| RexError::InvalidFormat(format!("Invalid ILP field: {kv}")))?;
        let k = kv[..eq_idx].trim();
        let v_raw = kv[eq_idx + 1..].trim();
        validate_segment(k)?;
        let val = parse_ilp_value(v_raw)?;
        fields.push((k.to_string(), val));
    }
    if fields.is_empty() {
        return Err(RexError::InvalidFormat("ILP line has no fields".into()));
    }

    let timestamp = ts_str.parse::<i64>().map_err(|_| {
        RexError::InvalidFormat(format!("Invalid ILP timestamp: {ts_str}"))
    })?;

    Ok(IlpLine {
        line_no,
        measurement,
        tags,
        fields,
        timestamp,
    })
}

/// Splits an ILP line into `(head, fields, timestamp)` while respecting backticks (`...`)
/// and double-quoted string field values (`"..."`) that may contain spaces.
fn split_ilp_sections(line: &str) -> Result<(&str, &str, &str)> {
    let mut tokens: Vec<(usize, usize)> = Vec::new();
    let mut in_bt = false;
    let mut in_dq = false;
    let mut prev_bs = false;
    let mut tok_start: Option<usize> = None;

    let mut iter = line.char_indices().peekable();
    while let Some((idx, c)) = iter.next() {
        if in_bt {
            if prev_bs {
                prev_bs = false;
                continue;
            }
            if c == '\\' {
                prev_bs = true;
            } else if c == '`' {
                if iter.peek().map(|&(_, nc)| nc) == Some('`') {
                    iter.next();
                } else {
                    in_bt = false;
                }
            }
            continue;
        }
        if in_dq {
            if prev_bs {
                prev_bs = false;
                continue;
            }
            if c == '\\' {
                prev_bs = true;
            } else if c == '"' {
                in_dq = false;
            }
            continue;
        }

        if c.is_ascii_whitespace() {
            if let Some(st) = tok_start.take() {
                tokens.push((st, idx));
            }
        } else {
            if tok_start.is_none() {
                tok_start = Some(idx);
            }
            if c == '`' {
                in_bt = true;
                prev_bs = false;
            } else if c == '"' {
                in_dq = true;
                prev_bs = false;
            }
        }
    }
    if in_bt {
        return Err(RexError::InvalidFormat(format!(
            "Unclosed backtick in ILP line: {line}"
        )));
    }
    if in_dq {
        return Err(RexError::InvalidFormat(format!(
            "Unclosed string quote in ILP line: {line}"
        )));
    }
    if let Some(st) = tok_start {
        tokens.push((st, line.len()));
    }

    if tokens.len() < 3 {
        return Err(RexError::InvalidFormat(format!(
            "ILP line must contain '<measurement> <fields> <timestamp>': {line}"
        )));
    }
    let head = &line[tokens[0].0..tokens[0].1];
    let fields = &line[tokens[1].0..tokens[1].1];
    let ts = &line[tokens[2].0..tokens[2].1];
    Ok((head, fields, ts))
}

/// Splits `fields_str` by `,` outside both backticks and double-quoted strings.
fn split_fields_csv(s: &str) -> Result<Vec<&str>> {
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut in_bt = false;
    let mut in_dq = false;
    let mut prev_bs = false;
    let mut iter = s.char_indices().peekable();
    while let Some((idx, c)) = iter.next() {
        if in_bt {
            if prev_bs {
                prev_bs = false;
                continue;
            }
            if c == '\\' {
                prev_bs = true;
            } else if c == '`' {
                if iter.peek().map(|&(_, nc)| nc) == Some('`') {
                    iter.next();
                } else {
                    in_bt = false;
                }
            }
        } else if in_dq {
            if prev_bs {
                prev_bs = false;
                continue;
            }
            if c == '\\' {
                prev_bs = true;
            } else if c == '"' {
                in_dq = false;
            }
        } else if c == '`' {
            in_bt = true;
            prev_bs = false;
        } else if c == '"' {
            in_dq = true;
            prev_bs = false;
        } else if c == ',' {
            out.push(&s[start..idx]);
            start = idx + 1;
        }
    }
    if in_bt || in_dq {
        return Err(RexError::InvalidFormat(format!(
            "Unclosed delimiter in ILP fields: {s}"
        )));
    }
    out.push(&s[start..]);
    Ok(out)
}

fn find_eq_outside_backticks(s: &str) -> Option<usize> {
    let mut in_bt = false;
    let mut prev_bs = false;
    let mut iter = s.char_indices().peekable();
    while let Some((idx, c)) = iter.next() {
        if in_bt {
            if prev_bs {
                prev_bs = false;
                continue;
            }
            if c == '\\' {
                prev_bs = true;
            } else if c == '`' {
                if iter.peek().map(|&(_, nc)| nc) == Some('`') {
                    iter.next();
                } else {
                    in_bt = false;
                }
            }
        } else if c == '`' {
            in_bt = true;
            prev_bs = false;
        } else if c == '=' {
            return Some(idx);
        }
    }
    None
}

/// Parses an ILP field value according to RexDB auto-inference rules:
/// - `"..."` -> `IlpValue::String`
/// - `123i` -> `IlpValue::Int64` (explicit integer)
/// - `true` / `false` -> `IlpValue::Boolean` (explicit boolean)
/// - bare number (`12`, `12.5`, `-0.5`, `1e3`) -> `IlpValue::Float64` (never `Float32`)
fn parse_ilp_value(raw: &str) -> Result<IlpValue> {
    if raw.is_empty() {
        return Err(RexError::InvalidFormat("Empty ILP field value".into()));
    }
    if raw.starts_with('"') {
        if raw.len() < 2 || !raw.ends_with('"') {
            return Err(RexError::InvalidFormat(format!(
                "Unterminated string literal: {raw}"
            )));
        }
        let inner = &raw[1..raw.len() - 1];
        let mut unescaped = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next() {
                    Some('"') => unescaped.push('"'),
                    Some('\\') => unescaped.push('\\'),
                    Some('n') => unescaped.push('\n'),
                    Some('r') => unescaped.push('\r'),
                    Some('t') => unescaped.push('\t'),
                    Some(other) => {
                        unescaped.push('\\');
                        unescaped.push(other);
                    }
                    None => unescaped.push('\\'),
                }
            } else {
                unescaped.push(c);
            }
        }
        return Ok(IlpValue::String(unescaped));
    }

    if raw.eq_ignore_ascii_case("true") {
        return Ok(IlpValue::Boolean(true));
    }
    if raw.eq_ignore_ascii_case("false") {
        return Ok(IlpValue::Boolean(false));
    }

    if let Some(int_part) = raw.strip_suffix('i') {
        let v = int_part.parse::<i64>().map_err(|_| {
            RexError::InvalidFormat(format!("Invalid explicit Int64 ILP value: {raw}"))
        })?;
        return Ok(IlpValue::Int64(v));
    }

    let fv = raw.parse::<f64>().map_err(|_| {
        RexError::InvalidFormat(format!(
            "Invalid ILP field value '{raw}': expected Float64, \"String\", explicit <n>i, or true/false"
        ))
    })?;
    if !fv.is_finite() {
        return Err(RexError::InvalidFormat(format!(
            "Non-finite floating point value not allowed: {raw}"
        )));
    }
    Ok(IlpValue::Float64(fv))
}
