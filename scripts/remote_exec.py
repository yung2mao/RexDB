#!/usr/bin/env python3
"""
RexDB Test-Machine SSH Helper (paramiko-based, password auth).

Purpose: password-login to the RexDB clean test machine, run commands, upload and
download files. Intended for driving the S3/S4 validation steps from a Windows
workstation via Git Bash (`python scripts/remote_exec.py ...`).

Connection source (deliberately restricted):
  - Host / password are read ONLY from the conn file given by `--conn-file`
    (default: the RexDB main workspace `tmp/test-service.txt`, which is
    git-ignored). The file is expected to contain `host:` and `password:` lines
    (colon-separated; `=` separators, stray whitespace, BOM and CRLF are
    tolerated). Optional `user:` / `port:` lines are honored; CLI `--user` /
    `--port` take precedence over both.
  - Username defaults to `root`, port defaults to `22`. First-login-wins: we try
    root/22 once and fail loudly on error; the script never guesses other
    usernames or ports.
  - The password is never printed, logged, or embedded in error messages.

Security trade-off (test-machine only):
  - Host keys are accepted automatically (paramiko AutoAddPolicy, in memory,
    `known_hosts` is never written). This avoids MITM protection and is
    acceptable ONLY for a dedicated throwaway test machine on a private LAN.
    Do not reuse this script against production hosts.

Subcommands:
  run [--timeout SEC] CMD...      Execute a remote command; stdout/stderr are
                                  streamed through in real time; this process
                                  exits with the remote exit code (or 124 on
                                  --timeout expiry, mirroring GNU timeout).
  put [--recursive] LOCAL REMOTE  Upload a file (or a directory tree with
                                  --recursive) via SFTP.
  get [--recursive] REMOTE LOCAL  Download a remote file (or directory tree
                                  with --recursive) via SFTP.

Exit codes:
  0 success (for `run`: remote command returned 0)
  2 connection/setup failure (bad conn file, unreachable host, auth failure)
  124 remote command timed out (--timeout)
  other values: the remote command's exit status is passed through for `run`.

Requires paramiko (already installed locally; not a repository dependency).
Python 3.8+ compatible.
"""

import argparse
import errno
import os
import stat as stat_module
import sys
import threading
import time

DEFAULT_CONN_FILE = "D:/work_projects/all/RexDB/tmp/test-service.txt"
CONNECT_TIMEOUT_SEC = 15.0


def parse_conn_file(path: str) -> dict:
    """Parse the conn file: colon-separated key/value pairs, tolerant input."""
    info = {}
    try:
        with open(path, "r", encoding="utf-8-sig") as f:  # utf-8-sig strips BOM
            for raw in f:
                line = raw.strip()
                if not line or line.startswith("#"):
                    continue
                # Tolerate both `key: value` and `key=value`
                if "=" in line and ":" not in line.split("=")[0]:
                    sep = "="
                else:
                    sep = ":"
                key, _, value = line.partition(sep)
                key = key.strip().lower()
                value = value.strip()
                if key:
                    info[key] = value
    except OSError as exc:
        raise SystemExit(
            "ERROR: cannot read conn file %s: %s" % (path, exc.strerror or exc)
        )
    if "host" not in info or "password" not in info:
        raise SystemExit(
            "ERROR: conn file %s must contain 'host:' and 'password:' lines" % path
        )
    return info


def connect(args: argparse.Namespace):
    """Connect with password auth; host keys auto-accepted in memory only."""
    import paramiko

    info = parse_conn_file(args.conn_file)
    host = info["host"]
    password = info["password"]
    user = args.user if args.user is not None else info.get("user", "root")
    port = args.port if args.port is not None else int(info.get("port", "22"))
    client = paramiko.SSHClient()
    # Test-machine trade-off: accept unknown host keys in memory, persist nothing.
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    try:
        client.connect(
            hostname=host,
            port=port,
            username=user,
            password=password,
            timeout=CONNECT_TIMEOUT_SEC,
            allow_agent=False,
            look_for_keys=False,
        )
    except Exception as exc:
        try:
            client.close()
        except Exception:
            pass
        # Never include the password; paramiko exceptions do not carry it.
        raise SystemExit(
            "ERROR: login failed for %s@%s:%d (%s: %s)"
            % (user, host, port, type(exc).__name__, exc)
        )
    return client


def _pump_stream(stream, write_lock) -> None:
    try:
        for chunk in iter(lambda: stream.read(4096), b""):
            with write_lock:
                sys.stdout.buffer.write(chunk)
                sys.stdout.buffer.flush()
    except Exception:
        pass


def cmd_run(args: argparse.Namespace) -> int:
    client = connect(args)
    command = " ".join(args.command)
    transport = client.get_transport()
    channel = transport.open_session()
    channel.set_combine_stderr(False)
    channel.exec_command(command)

    write_lock = threading.Lock()
    out_thread = threading.Thread(target=_pump_stream, args=(channel.makefile("rb", -1), write_lock), daemon=True)
    err_thread = threading.Thread(
        target=_pump_stream, args=(channel.makefile_stderr("rb", -1), write_lock), daemon=True
    )
    out_thread.start()
    err_thread.start()

    deadline = time.monotonic() + args.timeout if args.timeout else None
    timed_out = False
    while True:
        if channel.exit_status_ready():
            break
        if deadline is not None and time.monotonic() >= deadline:
            timed_out = True
            break
        time.sleep(0.1)

    if timed_out:
        channel.close()
        out_thread.join(timeout=2)
        err_thread.join(timeout=2)
        client.close()
        sys.stdout.write(
            "\n[remote_exec] command timed out after %ss: %s\n" % (args.timeout, command)
        )
        sys.stdout.flush()
        return 124

    rc = channel.recv_exit_status()
    # Drain any remaining buffered output before closing.
    out_thread.join(timeout=5)
    err_thread.join(timeout=5)
    client.close()
    return int(rc)


def _sftp_upload_path(sftp, local: str, remote: str, recursive: bool) -> int:
    """Upload a file or directory tree; returns count of files uploaded."""
    if os.path.isdir(local):
        if not recursive:
            raise SystemExit(
                "ERROR: %s is a directory; pass --recursive to upload a tree" % local
            )
        count = 0
        try:
            sftp.mkdir(remote)
        except IOError as exc:
            if getattr(exc, "errno", None) != errno.EEXIST:
                pass  # already exists (or sftp lacks errno detail); try to continue
        for name in sorted(os.listdir(local)):
            count += _sftp_upload_path(
                sftp, os.path.join(local, name), remote.rstrip("/") + "/" + name, recursive
            )
        return count
    sftp.put(local, remote)
    print("[remote_exec] uploaded %s -> %s (%d bytes)" % (local, remote, os.path.getsize(local)))
    return 1


def _sftp_download_path(sftp, remote: str, local: str, recursive: bool) -> int:
    """Download a file or directory tree; returns count of files downloaded."""
    st = sftp.stat(remote)
    if stat_module.S_ISDIR(st.st_mode):
        if not recursive:
            raise SystemExit(
                "ERROR: remote %s is a directory; pass --recursive to download a tree" % remote
            )
        os.makedirs(local, exist_ok=True)
        count = 0
        for entry in sorted(sftp.listdir_attr(remote), key=lambda e: e.filename):
            count += _sftp_download_path(
                sftp,
                remote.rstrip("/") + "/" + entry.filename,
                os.path.join(local, entry.filename),
                recursive,
            )
        return count
    sftp.get(remote, local)
    print("[remote_exec] downloaded %s -> %s (%d bytes)" % (remote, local, st.st_size))
    return 1


def cmd_put(args: argparse.Namespace) -> int:
    client = connect(args)
    sftp = client.open_sftp()
    try:
        _sftp_upload_path(sftp, args.local, args.remote, args.recursive)
    finally:
        try:
            sftp.close()
        except Exception:
            pass
        client.close()
    return 0


def cmd_get(args: argparse.Namespace) -> int:
    client = connect(args)
    sftp = client.open_sftp()
    try:
        _sftp_download_path(sftp, args.remote, args.local, args.recursive)
    finally:
        try:
            sftp.close()
        except Exception:
            pass
        client.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "SSH helper for the RexDB clean test machine (password auth, host keys "
            "auto-accepted in memory; test-machine use only). Connection info is "
            "read only from the conn file."
        )
    )
    parser.add_argument(
        "--conn-file",
        default=DEFAULT_CONN_FILE,
        help="Path to conn file with 'host:' and 'password:' lines (default: main workspace tmp/test-service.txt)",
    )
    parser.add_argument("--user", default=None, help="SSH username (default: root)")
    parser.add_argument("--port", type=int, default=None, help="SSH port (default: 22)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_run = sub.add_parser("run", help="Execute a remote command (streams output, passes through exit code)")
    p_run.add_argument("--timeout", type=float, default=None, help="Abort if the command runs longer than SEC seconds (exit 124)")
    p_run.add_argument("command", nargs="+", metavar="CMD", help="Remote command line")

    p_put = sub.add_parser("put", help="Upload a local file (or tree with --recursive) to the remote machine")
    p_put.add_argument("--recursive", action="store_true")
    p_put.add_argument("local", metavar="LOCAL")
    p_put.add_argument("remote", metavar="REMOTE")

    p_get = sub.add_parser("get", help="Download a remote file (or tree with --recursive)")
    p_get.add_argument("--recursive", action="store_true")
    p_get.add_argument("remote", metavar="REMOTE")
    p_get.add_argument("local", metavar="LOCAL")
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    if args.cmd == "run":
        return cmd_run(args)
    if args.cmd == "put":
        return cmd_put(args)
    if args.cmd == "get":
        return cmd_get(args)
    parser.error("unknown command")


if __name__ == "__main__":
    sys.exit(main())
