//! Strict command-line parsing for `rexdb-server` (H2).
//!
//! Unknown arguments, `--key=value` forms, missing values, unparsable or
//! out-of-range numbers and unresolvable bind addresses are hard errors:
//! the caller prints `rexdb-server: <reason>` on stderr and exits with
//! code 2 without touching the data directory.

use std::net::ToSocketAddrs;
use std::path::PathBuf;

/// Server-mode options after strict parsing. `None` fields were not given on
/// the command line and fall back to config file / built-in defaults in main.
#[derive(Debug, Default, PartialEq)]
pub struct ServerArgs {
    pub config_path: Option<PathBuf>,
    pub data_dir: Option<PathBuf>,
    pub bind: Option<String>,
    pub max_memory_mb: Option<usize>,
    pub auth: bool,
    pub console: Option<bool>,
    pub max_rps_per_tenant: Option<u32>,
    pub compact_interval_secs: Option<u64>,
    pub ttl_reclaim_interval_secs: Option<u64>,
    pub global_ttl_ms: Option<i64>,
}

/// Validated `user` subcommand action.
#[derive(Debug, PartialEq, Eq)]
pub enum UserAction {
    CreateUser {
        username: String,
        password: String,
    },
    CreateRole {
        role: String,
    },
    GrantRole {
        username: String,
        role: String,
    },
    Grant {
        role: String,
        privilege: String,
        scope: String,
    },
    ListUsers,
    DisableUser {
        username: String,
    },
    EnableUser {
        username: String,
    },
    ChangePassword {
        username: String,
        password: String,
    },
}

/// What `rexdb-server` was asked to do on the command line.
#[derive(Debug, PartialEq)]
pub enum CliCommand {
    Serve(ServerArgs),
    Repair { data_dir: PathBuf },
    Restore {
        backup_dir: PathBuf,
        data_dir: PathBuf,
    },
    User { data_dir: PathBuf, action: UserAction },
    Help,
    Version,
}

pub const HELP_TEXT: &str = "\
rexdb-server - energy-focused time-series storage server

Usage:
  rexdb-server [OPTIONS]
  rexdb-server repair [--data-dir <dir>]
  rexdb-server restore --backup-dir <dir> --data-dir <dir>
  rexdb-server user [--data-dir <dir>] create-user <username> <password>
  rexdb-server user [--data-dir <dir>] create-role <role>
  rexdb-server user [--data-dir <dir>] grant-role <username> <role>
  rexdb-server user [--data-dir <dir>] grant <role> <priv> <scope>
  rexdb-server user list-users [--data-dir <dir>]
  rexdb-server user disable-user [--data-dir <dir>] --username <name>
  rexdb-server user enable-user [--data-dir <dir>] --username <name>
  rexdb-server user change-password [--data-dir <dir>] --username <name> --password <new_pass>

Server options:
  --config <path>                  Load a key=value config file first (default: none)
  --data-dir <dir>                 Data directory (default: ./rexdb_data)
  --bind <addr>                    HTTP listen address (default: 127.0.0.1:6655)
  --max-memory-mb <n>              Memory pool budget in MB (default: 256)
  --auth                           Require Basic authentication (default: disabled)
  --console                        Enable the built-in web console (default: disabled)
  --no-console                     Force-disable the web console
  --max-rps-per-tenant <n>         Per-tenant request rate limit, must be > 0 (default: unlimited)
  --compact-interval-secs <n>      Background compaction interval, 0 disables (default: 60)
  --ttl-reclaim-interval-secs <n>  Background TTL reclamation interval, 0 disables (default: 0)
  --global-ttl-ms <ms>             Global TTL in milliseconds (default: none)
  --help                           Print this help and exit (code 0)
  --version                        Print the version and exit (code 0)
";

/// Consumes the value of the option at `*i`, advancing past `--opt <value>`.
fn take_value<'a>(rest: &'a [String], i: &mut usize, arg: &str) -> Result<&'a str, String> {
    match rest.get(*i + 1) {
        Some(v) => {
            *i += 2;
            Ok(v.as_str())
        }
        None => Err(format!("option '{arg}' requires a value")),
    }
}

/// Strictly parses arguments for the `user` subcommand, supporting both positional
/// forms (`create-user`, `create-role`, `grant-role`, `grant`) and flagged management
/// subcommands (`list-users`, `disable-user`, `enable-user`, `change-password`).
fn parse_user_subcommand(rest: &[String]) -> Result<(PathBuf, UserAction), String> {
    let mut data_dir = PathBuf::from("./rexdb_data");
    let mut username_flag: Option<String> = None;
    let mut password_flag: Option<String> = None;
    let mut pos: Vec<String> = Vec::new();
    let mut i = 0usize;

    while i < rest.len() {
        let arg = rest[i].as_str();
        if arg.starts_with("--") && arg.contains('=') {
            return Err(format!(
                "unsupported 'key=value' form '{arg}'; pass the value as a separate argument"
            ));
        }
        match arg {
            "--data-dir" => data_dir = PathBuf::from(take_value(rest, &mut i, arg)?),
            "--username" => username_flag = Some(take_value(rest, &mut i, arg)?.to_string()),
            "--password" => password_flag = Some(take_value(rest, &mut i, arg)?.to_string()),
            other if other.starts_with("--") => {
                return Err(format!("unrecognized option '{other}' for 'user'"));
            }
            _ => {
                pos.push(rest[i].clone());
                i += 1;
            }
        }
    }

    let Some(sub) = pos.first().map(|s| s.as_str()) else {
        return Err("missing 'user' subcommand (expected list-users | disable-user | enable-user | change-password | create-user | create-role | grant-role | grant)".into());
    };
    let tail = &pos[1..];

    let action = match sub {
        "list-users" => {
            if username_flag.is_some() || password_flag.is_some() || !tail.is_empty() {
                return Err("user list-users accepts no extra arguments beyond --data-dir".into());
            }
            UserAction::ListUsers
        }
        "disable-user" => {
            if password_flag.is_some() {
                return Err("unrecognized option '--password' for 'user disable-user'".into());
            }
            let username = match (username_flag, tail) {
                (Some(u), []) => u,
                (None, [u]) => u.clone(),
                _ => {
                    return Err(
                        "user disable-user requires --username <name>".into(),
                    );
                }
            };
            if username.is_empty() {
                return Err("username cannot be empty".into());
            }
            UserAction::DisableUser { username }
        }
        "enable-user" => {
            if password_flag.is_some() {
                return Err("unrecognized option '--password' for 'user enable-user'".into());
            }
            let username = match (username_flag, tail) {
                (Some(u), []) => u,
                (None, [u]) => u.clone(),
                _ => {
                    return Err(
                        "user enable-user requires --username <name>".into(),
                    );
                }
            };
            if username.is_empty() {
                return Err("username cannot be empty".into());
            }
            UserAction::EnableUser { username }
        }
        "change-password" => {
            let (username, password) = match (username_flag, password_flag, tail) {
                (Some(u), Some(p), []) => (u, p),
                (None, None, [u, p]) => (u.clone(), p.clone()),
                _ => {
                    return Err(
                        "user change-password requires --username <name> --password <new_pass>"
                            .into(),
                    );
                }
            };
            if username.is_empty() {
                return Err("username cannot be empty".into());
            }
            if password.is_empty() {
                return Err("password cannot be empty".into());
            }
            UserAction::ChangePassword { username, password }
        }
        "create-user" => {
            let (username, password) = match (username_flag, password_flag, tail) {
                (Some(u), Some(p), []) => (u, p),
                (None, None, [u, p]) => (u.clone(), p.clone()),
                _ => return Err("user create-user requires <username> <password>".into()),
            };
            if username.is_empty() {
                return Err("username cannot be empty".into());
            }
            if password.is_empty() {
                return Err("password cannot be empty".into());
            }
            UserAction::CreateUser { username, password }
        }
        "create-role" => {
            if username_flag.is_some() || password_flag.is_some() || tail.len() != 1 {
                return Err("user create-role requires <role>".into());
            }
            UserAction::CreateRole {
                role: tail[0].clone(),
            }
        }
        "grant-role" => {
            if username_flag.is_some() || password_flag.is_some() || tail.len() != 2 {
                return Err("user grant-role requires <username> <role>".into());
            }
            UserAction::GrantRole {
                username: tail[0].clone(),
                role: tail[1].clone(),
            }
        }
        "grant" => {
            if username_flag.is_some() || password_flag.is_some() || tail.len() != 3 {
                return Err("user grant requires <role> <privilege> <scope>".into());
            }
            UserAction::Grant {
                role: tail[0].clone(),
                privilege: tail[1].clone(),
                scope: tail[2].clone(),
            }
        }
        other => return Err(format!("unrecognized user subcommand '{other}'")),
    };

    Ok((data_dir, action))
}
fn parse_restore_subcommand(rest: &[String]) -> Result<(PathBuf, PathBuf), String> {
    let mut backup_dir: Option<PathBuf> = None;
    let mut data_dir: Option<PathBuf> = None;
    let mut i = 0usize;
    while i < rest.len() {
        let arg = rest[i].as_str();
        if arg.starts_with("--") && arg.contains('=') {
            return Err(format!(
                "unsupported 'key=value' form '{arg}'; pass the value as a separate argument"
            ));
        }
        match arg {
            "--backup-dir" => {
                let v = take_value(rest, &mut i, arg)?;
                if v.trim().is_empty() {
                    return Err("'--backup-dir' cannot be empty".into());
                }
                backup_dir = Some(PathBuf::from(v));
            }
            "--data-dir" => {
                let v = take_value(rest, &mut i, arg)?;
                if v.trim().is_empty() {
                    return Err("'--data-dir' cannot be empty".into());
                }
                data_dir = Some(PathBuf::from(v));
            }
            other if other.starts_with("--") => {
                return Err(format!("unrecognized option '{other}' for 'restore'"));
            }
            other => {
                return Err(format!("unrecognized argument '{other}' for 'restore'"));
            }
        }
    }
    let backup_dir =
        backup_dir.ok_or_else(|| "restore requires '--backup-dir <dir>'".to_string())?;
    let data_dir = data_dir.ok_or_else(|| "restore requires '--data-dir <dir>'".to_string())?;
    Ok((backup_dir, data_dir))
}

fn parse_subcommand(name: &str, rest: &[String]) -> Result<(PathBuf, Vec<String>), String> {
    let mut data_dir = PathBuf::from("./rexdb_data");
    let mut pos: Vec<String> = Vec::new();
    let mut i = 0usize;
    while i < rest.len() {
        let arg = rest[i].as_str();
        if arg == "--data-dir" {
            data_dir = PathBuf::from(take_value(rest, &mut i, arg)?);
        } else if arg.starts_with("--") {
            return Err(format!("unrecognized option '{arg}' for '{name}'"));
        } else {
            pos.push(rest[i].clone());
            i += 1;
        }
    }
    Ok((data_dir, pos))
}

fn parse_unsigned(name: &str, raw: &str) -> Result<u64, String> {
    raw.parse::<u64>()
        .map_err(|_| format!("invalid value '{raw}' for '{name}': expected an unsigned integer"))
}

fn parse_server_args(rest: &[String]) -> Result<ServerArgs, String> {
    let mut out = ServerArgs::default();
    let mut i = 0usize;
    while i < rest.len() {
        let arg = rest[i].as_str();
        if arg.starts_with("--") && arg.contains('=') {
            return Err(format!(
                "unsupported 'key=value' form '{arg}'; pass the value as a separate argument"
            ));
        }
        match arg {
            "--config" => out.config_path = Some(PathBuf::from(take_value(rest, &mut i, arg)?)),
            "--data-dir" => out.data_dir = Some(PathBuf::from(take_value(rest, &mut i, arg)?)),
            "--bind" => out.bind = Some(take_value(rest, &mut i, arg)?.to_string()),
            "--max-memory-mb" => {
                let v = take_value(rest, &mut i, arg)?;
                out.max_memory_mb = Some(v.parse::<usize>().map_err(|_| {
                    format!("invalid value '{v}' for '--max-memory-mb': expected an unsigned integer")
                })?);
            }
            "--max-rps-per-tenant" => {
                let v = take_value(rest, &mut i, arg)?;
                out.max_rps_per_tenant = Some(v.parse::<u32>().map_err(|_| {
                    format!("invalid value '{v}' for '--max-rps-per-tenant': expected an unsigned integer")
                })?);
            }
            "--compact-interval-secs" => {
                let v = take_value(rest, &mut i, arg)?;
                out.compact_interval_secs = Some(parse_unsigned(arg, v)?);
            }
            "--ttl-reclaim-interval-secs" => {
                let v = take_value(rest, &mut i, arg)?;
                out.ttl_reclaim_interval_secs = Some(parse_unsigned(arg, v)?);
            }
            "--global-ttl-ms" => {
                let v = take_value(rest, &mut i, arg)?;
                out.global_ttl_ms = Some(v.parse::<i64>().map_err(|_| {
                    format!("invalid value '{v}' for '--global-ttl-ms': expected an integer")
                })?);
            }
            "--auth" => {
                out.auth = true;
                i += 1;
            }
            "--console" => {
                out.console = Some(true);
                i += 1;
            }
            "--no-console" => {
                out.console = Some(false);
                i += 1;
            }
            other => return Err(format!("unrecognized argument '{other}'")),
        }
    }
    Ok(out)
}

/// Parses the full `argv` (including the program name at index 0).
pub fn parse_cli(args: &[String]) -> Result<CliCommand, String> {
    let rest = args.get(1..).unwrap_or(&[]);
    // --help / --version short-circuit wherever they appear.
    if rest.iter().any(|a| a == "--help") {
        return Ok(CliCommand::Help);
    }
    if rest.iter().any(|a| a == "--version") {
        return Ok(CliCommand::Version);
    }
    match rest.first().map(|s| s.as_str()) {
        None => Ok(CliCommand::Serve(ServerArgs::default())),
        Some("repair") => {
            let (data_dir, pos) = parse_subcommand("repair", &rest[1..])?;
            if let Some(p) = pos.first() {
                return Err(format!("unrecognized argument '{p}' for 'repair'"));
            }
            Ok(CliCommand::Repair { data_dir })
        }
        Some("restore") => {
            let (backup_dir, data_dir) = parse_restore_subcommand(&rest[1..])?;
            Ok(CliCommand::Restore {
                backup_dir,
                data_dir,
            })
        }
        Some("user") => {
            let (data_dir, action) = parse_user_subcommand(&rest[1..])?;
            Ok(CliCommand::User { data_dir, action })
        }
        Some(arg) if arg.starts_with("--") => parse_server_args(rest).map(CliCommand::Serve),
        Some(other) => Err(format!("unrecognized argument '{other}'")),
    }
}

/// Rejects bind addresses the OS cannot resolve (H2): the caller must exit 2
/// before opening any data files.
pub fn validate_bind_addr(addr: &str) -> Result<(), String> {
    addr.to_socket_addrs()
        .map(|_| ())
        .map_err(|e| format!("invalid --bind address '{addr}': {e}"))
}

/// Rejects `max_rps_per_tenant = 0`, which would silently deny every request (H4).
pub fn validate_rate_limit(max_rps_per_tenant: Option<u32>) -> Result<(), String> {
    if max_rps_per_tenant == Some(0) {
        Err("max_rps_per_tenant must be > 0; unset it to disable rate limiting".to_string())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        std::iter::once("rexdb-server")
            .chain(list.iter().copied())
            .map(String::from)
            .collect()
    }

    #[test]
    fn test_h2_unknown_argument_rejected() {
        let err = parse_cli(&args(&["--bogus"])).unwrap_err();
        assert!(err.contains("--bogus"), "err={err}");

        let err = parse_cli(&args(&["--data-dir", "d", "stray"])).unwrap_err();
        assert!(err.contains("stray"), "err={err}");

        // Unknown subcommand word in server mode is also rejected.
        let err = parse_cli(&args(&["frobnicate"])).unwrap_err();
        assert!(err.contains("frobnicate"), "err={err}");

        let err = parse_cli(&args(&["repair", "stray", "--data-dir", "d"])).unwrap_err();
        assert!(err.contains("stray"), "err={err}");
    }

    #[test]
    fn test_h2_key_value_form_rejected() {
        let err = parse_cli(&args(&["--bind=127.0.0.1:6655"])).unwrap_err();
        assert!(err.contains("key=value"), "err={err}");
        assert!(err.contains("--bind=127.0.0.1:6655"), "err={err}");
    }

    #[test]
    fn test_h2_missing_value_rejected() {
        for flag in ["--data-dir", "--bind", "--config", "--max-memory-mb", "--global-ttl-ms"] {
            let err = parse_cli(&args(&[flag])).unwrap_err();
            assert!(err.contains(flag), "flag={flag} err={err}");
        }
        let err = parse_cli(&args(&["repair", "--data-dir"])).unwrap_err();
        assert!(err.contains("--data-dir"), "err={err}");
    }

    #[test]
    fn test_h2_invalid_and_out_of_range_numbers_rejected() {
        let err = parse_cli(&args(&["--max-memory-mb", "abc"])).unwrap_err();
        assert!(err.contains("--max-memory-mb") && err.contains("abc"), "err={err}");

        // Negative numbers are out of range for unsigned flags.
        let err = parse_cli(&args(&["--max-memory-mb", "-5"])).unwrap_err();
        assert!(err.contains("-5"), "err={err}");

        let err = parse_cli(&args(&["--max-rps-per-tenant", "99999999999"])).unwrap_err();
        assert!(err.contains("--max-rps-per-tenant"), "err={err}");

        let err = parse_cli(&args(&["--compact-interval-secs", "1.5"])).unwrap_err();
        assert!(err.contains("--compact-interval-secs"), "err={err}");

        // Signed flag still accepts negative values (pre-existing semantics).
        let cmd = parse_cli(&args(&["--global-ttl-ms", "-1000"])).unwrap();
        match cmd {
            CliCommand::Serve(a) => assert_eq!(a.global_ttl_ms, Some(-1000)),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn test_h2_help_and_version_selected() {
        assert_eq!(parse_cli(&args(&["--help"])).unwrap(), CliCommand::Help);
        assert_eq!(parse_cli(&args(&["--version"])).unwrap(), CliCommand::Version);
        // Even after other (valid) flags and subcommands.
        assert_eq!(parse_cli(&args(&["--auth", "--help"])).unwrap(), CliCommand::Help);
        assert_eq!(
            parse_cli(&args(&["repair", "--data-dir", "x", "--version"])).unwrap(),
            CliCommand::Version
        );
        assert!(HELP_TEXT.contains("--max-rps-per-tenant"));
        assert!(HELP_TEXT.contains("127.0.0.1:6655"));
    }

    #[test]
    fn test_h2_known_usages_still_parse() {
        // Exactly the invocation style used by chaos_recovery.rs subprocess tests.
        let cmd = parse_cli(&args(&["--data-dir", "D:/tmp/rexdb", "--bind", "127.0.0.1:0"])).unwrap();
        match cmd {
            CliCommand::Serve(a) => {
                assert_eq!(a.data_dir, Some(PathBuf::from("D:/tmp/rexdb")));
                assert_eq!(a.bind.as_deref(), Some("127.0.0.1:0"));
            }
            other => panic!("unexpected {other:?}"),
        }

        let cmd = parse_cli(&args(&["repair", "--data-dir", "d1"])).unwrap();
        assert_eq!(cmd, CliCommand::Repair { data_dir: PathBuf::from("d1") });

        let cmd = parse_cli(&args(&["user", "--data-dir", "d2", "create-user", "u", "p"])).unwrap();
        assert_eq!(
            cmd,
            CliCommand::User {
                data_dir: PathBuf::from("d2"),
                action: UserAction::CreateUser {
                    username: "u".into(),
                    password: "p".into(),
                },
            }
        );

        let cmd = parse_cli(&args(&["user", "list-users", "--data-dir", "d2"])).unwrap();
        assert_eq!(
            cmd,
            CliCommand::User {
                data_dir: PathBuf::from("d2"),
                action: UserAction::ListUsers,
            }
        );

        let cmd = parse_cli(&args(&[
            "user",
            "disable-user",
            "--data-dir",
            "d2",
            "--username",
            "alice",
        ]))
        .unwrap();
        assert_eq!(
            cmd,
            CliCommand::User {
                data_dir: PathBuf::from("d2"),
                action: UserAction::DisableUser {
                    username: "alice".into(),
                },
            }
        );

        let cmd = parse_cli(&args(&[
            "user",
            "enable-user",
            "--data-dir",
            "d2",
            "--username",
            "alice",
        ]))
        .unwrap();
        assert_eq!(
            cmd,
            CliCommand::User {
                data_dir: PathBuf::from("d2"),
                action: UserAction::EnableUser {
                    username: "alice".into(),
                },
            }
        );

        let cmd = parse_cli(&args(&[
            "user",
            "change-password",
            "--data-dir",
            "d2",
            "--username",
            "alice",
            "--password",
            "newpw",
        ]))
        .unwrap();
        assert_eq!(
            cmd,
            CliCommand::User {
                data_dir: PathBuf::from("d2"),
                action: UserAction::ChangePassword {
                    username: "alice".into(),
                    password: "newpw".into(),
                },
            }
        );

        // Empty password on change-password must fail CLI parsing (exit 2)
        assert!(parse_cli(&args(&[
            "user",
            "change-password",
            "--data-dir",
            "d2",
            "--username",
            "alice",
            "--password",
            "",
        ]))
        .is_err());

        let cmd = parse_cli(&args(&[])).unwrap();
        assert_eq!(cmd, CliCommand::Serve(ServerArgs::default()));

        // Unknown option inside a subcommand is rejected.
        assert!(parse_cli(&args(&["repair", "--bogus"])).is_err());
        assert!(parse_cli(&args(&["user", "--bogus", "create-user"])).is_err());

        // Restore subcommand parsing
        let cmd = parse_cli(&args(&[
            "restore",
            "--backup-dir",
            "/tmp/bkp",
            "--data-dir",
            "/tmp/restored",
        ]))
        .unwrap();
        assert_eq!(
            cmd,
            CliCommand::Restore {
                backup_dir: PathBuf::from("/tmp/bkp"),
                data_dir: PathBuf::from("/tmp/restored"),
            }
        );
        assert!(parse_cli(&args(&["restore", "--backup-dir", "/tmp/bkp"])).is_err());
        assert!(parse_cli(&args(&["restore", "--data-dir", "/tmp/restored"])).is_err());
        assert!(parse_cli(&args(&["restore", "--bogus", "x"])).is_err());
    }

    #[test]
    fn test_h2_bind_address_validation() {
        assert!(validate_bind_addr("127.0.0.1:0").is_ok());
        assert!(validate_bind_addr("127.0.0.1:6655").is_ok());
        // Contains a space: never a valid address, fails without DNS traffic.
        let err = validate_bind_addr("not a valid address").unwrap_err();
        assert!(err.contains("invalid --bind address"), "err={err}");
        assert!(validate_bind_addr("999.999.1.1:1").is_err());
    }

    #[test]
    fn test_h4_zero_rate_limit_rejected_with_exact_message() {
        let err = validate_rate_limit(Some(0)).unwrap_err();
        assert_eq!(err, "max_rps_per_tenant must be > 0; unset it to disable rate limiting");
        assert!(validate_rate_limit(None).is_ok());
        assert!(validate_rate_limit(Some(1)).is_ok());
        assert!(validate_rate_limit(Some(5_000)).is_ok());
    }
}
