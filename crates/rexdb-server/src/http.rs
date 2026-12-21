use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;

use rexdb_common::{Result, RexError};

#[derive(Debug, Clone)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub query: HashMap<String, String>,
    pub headers: HashMap<String, String>,
    pub body: String,
}

impl HttpRequest {
    pub fn header(&self, key: &str) -> Option<&str> {
        self.headers.get(&key.to_ascii_lowercase()).map(|s| s.as_str())
    }

    /// Returns `true` when the client requests or allows HTTP/1.1 Keep-Alive.
    pub fn wants_keep_alive(&self) -> bool {
        match self.header("connection") {
            Some(v) if v.eq_ignore_ascii_case("close") => false,
            Some(v) if v.eq_ignore_ascii_case("keep-alive") => true,
            _ => true, // HTTP/1.1 default
        }
    }

    pub fn query_param(&self, key: &str) -> Option<&str> {
        self.query.get(key).map(|s| s.as_str())
    }

    pub fn query_bool(&self, key: &str) -> bool {
        self.query_param(key)
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false)
    }

    /// Extracts `(username, password)` from an `Authorization: Basic <b64>` header.
    pub fn basic_auth(&self) -> Option<(String, String)> {
        let raw = self.header("authorization")?;
        let token = raw.strip_prefix("Basic ").or_else(|| raw.strip_prefix("basic "))?;
        let decoded = base64_decode(token.trim())?;
        let text = String::from_utf8(decoded).ok()?;
        let (u, p) = text.split_once(':')?;
        Some((u.to_string(), p.to_string()))
    }
}

const MAX_HEADER_LINE_BYTES: usize = 8 * 1024;
const MAX_TOTAL_HEADERS_BYTES: usize = 64 * 1024;
const MAX_HEADER_COUNT: usize = 128;
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

/// Reads a single `\n`-terminated line up to `max_bytes`, preventing unbounded memory growth
/// on malicious or malformed clients that send gigabytes without a newline (F1).
fn read_line_bounded<R: BufRead>(reader: &mut R, max_bytes: usize) -> Result<Option<String>> {
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            if buf.len() + take > max_bytes {
                return Err(RexError::InvalidArgument(format!(
                    "HTTP header line exceeds {max_bytes} byte limit"
                )));
            }
            buf.extend_from_slice(&available[..take]);
            reader.consume(take);
            break;
        } else {
            let take = available.len();
            if buf.len() + take > max_bytes {
                return Err(RexError::InvalidArgument(format!(
                    "HTTP header line exceeds {max_bytes} byte limit"
                )));
            }
            buf.extend_from_slice(available);
            reader.consume(take);
        }
    }
    let s = String::from_utf8(buf)
        .map_err(|e| RexError::InvalidFormat(format!("HTTP header is not valid UTF-8: {e}")))?;
    Ok(Some(s))
}

pub fn read_http_request(stream: &mut TcpStream) -> Result<Option<HttpRequest>> {
    let mut reader = BufReader::new(stream);
    let Some(req_line) = read_line_bounded(&mut reader, MAX_HEADER_LINE_BYTES)? else {
        return Ok(None);
    };
    let mut total_header_bytes = req_line.len();

    let parts: Vec<&str> = req_line.trim().split_whitespace().collect();
    if parts.len() < 2 {
        return Err(RexError::InvalidFormat("Malformed HTTP request line".into()));
    }
    let method = parts[0].to_ascii_uppercase();
    let (path, query) = if let Some((p, qs)) = parts[1].split_once('?') {
        let mut qmap = HashMap::new();
        for pair in qs.split('&') {
            if pair.is_empty() {
                continue;
            }
            if let Some((k, v)) = pair.split_once('=') {
                qmap.insert(k.to_string(), v.to_string());
            } else {
                qmap.insert(pair.to_string(), "true".to_string());
            }
        }
        (p.to_string(), qmap)
    } else {
        (parts[1].to_string(), HashMap::new())
    };

    let mut headers = HashMap::new();
    let mut content_len = 0usize;
    let mut header_count = 0usize;
    loop {
        let Some(line) = read_line_bounded(&mut reader, MAX_HEADER_LINE_BYTES)? else {
            break;
        };
        total_header_bytes = total_header_bytes.saturating_add(line.len());
        if total_header_bytes > MAX_TOTAL_HEADERS_BYTES {
            return Err(RexError::InvalidArgument(format!(
                "HTTP headers exceed {MAX_TOTAL_HEADERS_BYTES} byte limit"
            )));
        }
        if line == "\r\n" || line == "\n" {
            break;
        }
        header_count += 1;
        if header_count > MAX_HEADER_COUNT {
            return Err(RexError::InvalidArgument(format!(
                "HTTP header count exceeds {MAX_HEADER_COUNT} limit"
            )));
        }
        if let Some((k, v)) = line.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            if kl == "content-length" {
                content_len = val.parse::<usize>().map_err(|_| {
                    RexError::InvalidArgument(format!("Invalid Content-Length header: '{val}'"))
                })?;
            }
            headers.insert(kl, val);
        }
    }

    // Cap single HTTP body at 16MB to protect edge memory budget
    if content_len > MAX_BODY_BYTES {
        return Err(RexError::InvalidArgument("HTTP payload exceeds 16MB limit".into()));
    }

    let mut body_bytes = vec![0u8; content_len];
    if content_len > 0 {
        reader.read_exact(&mut body_bytes)?;
    }
    let body = String::from_utf8(body_bytes)
        .map_err(|e| RexError::InvalidFormat(format!("HTTP body is not UTF-8: {e}")))?;

    Ok(Some(HttpRequest {
        method,
        path,
        query,
        headers,
        body,
    }))
}

pub fn write_http_json_ka(
    stream: &mut TcpStream,
    status_code: u16,
    reason: &str,
    json_body: &str,
    keep_alive: bool,
) -> Result<()> {
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let resp = format!(
        "HTTP/1.1 {status_code} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: {conn}\r\n\r\n{}",
        json_body.len(),
        json_body
    );
    stream.write_all(resp.as_bytes())?;
    stream.flush()?;
    Ok(())
}

pub fn write_http_json(
    stream: &mut TcpStream,
    status_code: u16,
    reason: &str,
    json_body: &str,
) -> Result<()> {
    write_http_json_ka(stream, status_code, reason, json_body, false)
}

pub fn write_http_html_ka(
    stream: &mut TcpStream,
    status_code: u16,
    reason: &str,
    html_body: &str,
    keep_alive: bool,
) -> Result<()> {
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let resp = format!(
        "HTTP/1.1 {status_code} {reason}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: {conn}\r\n\r\n{}",
        html_body.len(),
        html_body
    );
    stream.write_all(resp.as_bytes())?;
    stream.flush()?;
    Ok(())
}

pub fn write_http_html(
    stream: &mut TcpStream,
    status_code: u16,
    reason: &str,
    html_body: &str,
) -> Result<()> {
    write_http_html_ka(stream, status_code, reason, html_body, false)
}

pub fn write_http_text_ka(
    stream: &mut TcpStream,
    status_code: u16,
    reason: &str,
    content_type: &str,
    body: &str,
    keep_alive: bool,
) -> Result<()> {
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let resp = format!(
        "HTTP/1.1 {status_code} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: {conn}\r\n\r\n{}",
        body.len(),
        body
    );
    stream.write_all(resp.as_bytes())?;
    stream.flush()?;
    Ok(())
}

pub fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out
}

pub fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

pub fn base64_decode(input: &str) -> Option<Vec<u8>> {
    let bytes: Vec<u8> = input
        .bytes()
        .filter(|b| !b.is_ascii_whitespace())
        .collect();
    if bytes.len() % 4 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks_exact(4) {
        let mut vals = [0u8; 4];
        let mut pad = 0usize;
        for (i, &b) in chunk.iter().enumerate() {
            if b == b'=' {
                pad += 1;
                vals[i] = 0;
            } else {
                vals[i] = decode_b64_char(b)?;
            }
        }
        let triple = ((vals[0] as u32) << 18)
            | ((vals[1] as u32) << 12)
            | ((vals[2] as u32) << 6)
            | (vals[3] as u32);
        out.push(((triple >> 16) & 0xFF) as u8);
        if pad < 2 {
            out.push(((triple >> 8) & 0xFF) as u8);
        }
        if pad == 0 {
            out.push((triple & 0xFF) as u8);
        }
    }
    Some(out)
}

fn decode_b64_char(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}
