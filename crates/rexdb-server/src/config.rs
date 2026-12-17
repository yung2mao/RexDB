use std::fs;
use std::path::{Path, PathBuf};

use rexdb_common::{Result, RexError};

/// Zero-dependency `key = value` configuration file representation for `rexdb-server`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileConfig {
    pub data_dir: Option<PathBuf>,
    pub bind: Option<String>,
    pub max_memory_mb: Option<usize>,
    pub auth: Option<bool>,
    pub console: Option<bool>,
    pub max_rps_per_tenant: Option<u32>,
    pub compact_interval_secs: Option<u64>,
    pub ttl_reclaim_interval_secs: Option<u64>,
    pub global_ttl_ms: Option<i64>,
}

pub fn load_config_file(path: &Path) -> Result<FileConfig> {
    let content = fs::read_to_string(path)?;
    parse_config_str(&content)
}

pub fn parse_config_str(content: &str) -> Result<FileConfig> {
    let mut cfg = FileConfig::default();
    for (idx, raw_line) in content.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            return Err(RexError::InvalidArgument(format!(
                "Invalid config line {}: expected 'key = value'",
                idx + 1
            )));
        };
        let key = k.trim().to_ascii_lowercase();
        let val = strip_quotes(v.trim());
        if val.is_empty() {
            continue;
        }
        match key.as_str() {
            "data_dir" => cfg.data_dir = Some(PathBuf::from(val)),
            "bind" => cfg.bind = Some(val.to_string()),
            "max_memory_mb" => {
                cfg.max_memory_mb = Some(val.parse().map_err(|_| {
                    RexError::InvalidArgument(format!("Invalid max_memory_mb on line {}", idx + 1))
                })?);
            }
            "auth" => cfg.auth = Some(parse_bool(val, idx + 1)?),
            "console" => cfg.console = Some(parse_bool(val, idx + 1)?),
            "max_rps_per_tenant" => {
                cfg.max_rps_per_tenant = Some(val.parse().map_err(|_| {
                    RexError::InvalidArgument(format!(
                        "Invalid max_rps_per_tenant on line {}",
                        idx + 1
                    ))
                })?);
            }
            "compact_interval_secs" => {
                cfg.compact_interval_secs = Some(val.parse().map_err(|_| {
                    RexError::InvalidArgument(format!(
                        "Invalid compact_interval_secs on line {}",
                        idx + 1
                    ))
                })?);
            }
            "ttl_reclaim_interval_secs" => {
                cfg.ttl_reclaim_interval_secs = Some(val.parse().map_err(|_| {
                    RexError::InvalidArgument(format!(
                        "Invalid ttl_reclaim_interval_secs on line {}",
                        idx + 1
                    ))
                })?);
            }
            "global_ttl_ms" => {
                cfg.global_ttl_ms = Some(val.parse().map_err(|_| {
                    RexError::InvalidArgument(format!("Invalid global_ttl_ms on line {}", idx + 1))
                })?);
            }
            other => {
                return Err(RexError::InvalidArgument(format!(
                    "Unknown config key '{other}' on line {}",
                    idx + 1
                )));
            }
        }
    }
    Ok(cfg)
}

fn strip_quotes(s: &str) -> &str {
    if (s.starts_with('"') && s.ends_with('"') && s.len() >= 2)
        || (s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2)
    {
        &s[1..s.len() - 1]
    } else {
        s
    }
}

fn parse_bool(val: &str, line_no: usize) -> Result<bool> {
    match val.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(RexError::InvalidArgument(format!(
            "Invalid boolean '{val}' on line {line_no}"
        ))),
    }
}
