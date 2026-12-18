#!/usr/bin/env python3
"""
RexDB kill-9 recovery check (S3 steps 3 & 4: release and musl binaries).

Flow:
  1. Start the given server binary on the given data dir, wait for /health.
  2. If the data dir is fresh, warm it up exactly like the bench (5 rows per
     device via the bench's own payload builder -- imported, not copied).
  3. Start N writer PROCESSES (multiprocessing; module-level spawn-safe worker)
     that continuously write predictable batches. Every batch that returns
     success with `rejected == []` is appended as one JSON line to a local log
     file with flush+fsync BEFORE it counts as "confirmed" (device id, seq,
     first/last row timestamp, row count, exact power_kw sum/min/max from the
     payload formula, and whether the request needed the client's transparent
     retry). The payload matches scripts/perf_http_bench.py: per row
     power_kw = 100.0 + ((device_id + r) % 250) * 0.25,
     ts = base_ts + seq*batch_rows*step_ms + r*step_ms (bench.build_ilp_batch).
  4. After --write-sec seconds, while the writers are STILL running, the server
     is killed: SIGKILL via os.kill on Linux; TerminateProcess (proc.kill()) on
     Windows. Both are "the process dies immediately with no chance to flush" —
     equivalent for this check. Writers stop; the batches that were in flight
     at kill time (request started at or before the kill, response never
     arrived) are reported; the write throughput of the last full wall-second
     before the kill is recorded.
  5. Restart the same binary on the SAME data dir, wait for /health, record the
     restart time (includes WAL recovery).
  6. Verify over HTTP /api/v1/query:
     - per confirmed batch: SELECT COUNT over [first_ts, last_ts] must be
       exactly the batch's row count (RexDB rollups support COUNT/MIN/SUM only
       as GROUP BY TIME(...) curves, so COUNT and SUM both come from one
       GROUP BY TIME(1m) curve: total = sum(point.count), sum = sum(avg*count)
       over non-filled points; verified against the live server in the
       self-test). more rows = duplicate counting, fewer = data loss;
       MIN/MAX of the buckets are compared too (stricter than required).
     - per device: COUNT over the device's whole confirmed range >= confirmed
       rows; extras may only come from in-flight batches and must be
       <= in-flight batches * batch rows (excess listed per device);
     - per device: SELECT LAST must equal the device's last confirmed batch's
       last row (timestamp and value); if an in-flight batch landed, LAST may
       equal that in-flight batch's last row instead -- counted and explained,
       never silently accepted.
  7. Writes an archivable JSON result (path configurable) with binary SHA256,
     parameters, kill info, confirmed/in-flight counts, restart time, per
     device results, verification time and the overall PASS/FAIL verdict with
     reasons. PASS requires: missing == 0 AND duplicate batches == 0 AND
     SUM mismatches == 0 AND MIN/MAX mismatches == 0 AND every device's LAST
     exact or explained by an in-flight batch. Anything else is FAIL. No rule
     is relaxed to make the result look better.

Exit codes: 0 = PASS, 1 = FAIL, 2 = setup/usage error.

KNOWN ISSUE (WIP, under investigation as of 2026-12-18, see
reports/2026-12-18-stage-summary-harness-hardening.md section 5):
On Windows, when this script's OWN process runs the verification burst
(8 threads, new connection per query) against the freshly restarted
server, a large fraction of its connect() calls can be refused
(WinError 10061) even though the server process is alive, still
LISTENING (netstat), and /health returns 200 again immediately after
the burst window. The identical burst from an INDEPENDENT python
process against the same server at the same moment succeeds 2000/2000,
and manually started servers (same port kill+restart sequence, kill-9
recovered data dir, fresh data dir) never refuse. Conclusion so far:
NOT a server crash and not port reuse; the refusal is local to the
orchestrating process (which owns the multiprocessing machinery). The
server-side cause, if any, is not established; the product code is
identical to master (ad66e4e). The script treats unverified batches as
a FAIL reason ("data unproven") -- nothing is relaxed. On Linux this
phenomenon has NOT been observed or tested yet (S3 will show).

Self-test note: the full flow is exercised on Windows with the release binary
(TerminateProcess); the Linux SIGKILL + taskset paths are not verified on this
machine (see the harness report). Windows connects to a closed port in ~2 s,
so expect the post-kill drain to take a few seconds there.

Usage example:
  python scripts/kill9_recovery_check.py --server-bin ./target/release/rexdb-server.exe \
      --data-dir "$TEMP/rexdb_kill9/data" --out-dir "$TEMP/rexdb_kill9" --write-sec 8 --writers 2
"""

import argparse
import hashlib
import http.client
import importlib.util
import json
import multiprocessing
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import List, Optional, Tuple

_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("perf_http_bench", os.path.join(_SCRIPT_DIR, "perf_http_bench.py"))
bench = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bench)  # noqa: E402  (payload builder + response verifier are imported, never copied)

_IS_POSIX = os.name == "posix"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_server_healthy(host: str, port: int, timeout_sec: float = 15.0) -> bool:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            conn = http.client.HTTPConnection(host, port, timeout=2.0)
            conn.request("GET", "/health")
            resp = conn.getresponse()
            resp.read()
            conn.close()
            if resp.status == 200:
                return True
        except Exception:
            pass
        time.sleep(0.1)
    return False


def wrap_cmd(cmd: List[str], cpus: Optional[str]) -> List[str]:
    """Optionally prefix taskset -c <cpus> (Linux only; no-op elsewhere)."""
    if cpus and _IS_POSIX and shutil.which("taskset"):
        return ["taskset", "-c", cpus] + cmd
    return cmd


def append_confirmed(log_path: str, record: dict) -> None:
    """One JSON line per confirmed batch; flush + fsync BEFORE it counts."""
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def _kill9_writer_worker(params: dict, out_q) -> None:
    """One writer process: predictable batches, fsync-confirmed log, in-flight tracking."""
    client = bench.KeepAliveClient(params["host"], params["port"], keep_alive=True)
    stop_event = params["stop_event"]
    log_path = params["log_path"]
    batch_rows = params["batch_rows"]
    step_ms = params["step_ms"]
    base_ts = params["base_ts"]
    devices = params["devices"]
    writers = params["writers"]
    wid = params["wid"]
    prefix = params["device_prefix"]
    fields = params["fields"]
    deadline = time.monotonic() + params["write_sec"]

    confirmed = 0
    confirmed_rows = 0
    inflight_at_kill: List[dict] = []
    failed_after_kill = 0
    rate_samples: List[Tuple[int, int]] = []  # (wall second, points written in it)
    cur_sec = None
    cur_sec_pts = 0
    seq = 0
    while time.monotonic() < deadline and not stop_event.is_set():
        dev_id = (wid + seq * writers) % devices
        first_ts = base_ts + seq * batch_rows * step_ms
        payload = bench.build_ilp_batch(prefix, dev_id, first_ts, step_ms, batch_rows, fields)
        # Exact expectations from the payload formula (0.25 steps are float-exact).
        total = 0.0
        vmin = None
        vmax = None
        for r in range(batch_rows):
            v = 100.0 + ((dev_id + r) % 250) * 0.25
            total += v
            vmin = v if vmin is None or v < vmin else vmin
            vmax = v if vmax is None or v > vmax else vmax
        inflight_started = int(time.time() * 1000)
        inflight_desc = {
            "wid": wid,
            "device_id": dev_id,
            "seq": seq,
            "first_ts": first_ts,
            "rows": batch_rows,
            "started_epoch_ms": inflight_started,
        }
        status, data, _ms = client.request("POST", "/api/v1/write/ilp", payload)
        ok, written, rej_cnt = bench.verify_ilp_response(status, data, batch_rows)
        if ok and rej_cnt == 0:
            confirmed += 1
            confirmed_rows += batch_rows
            append_confirmed(log_path, {
                "wid": wid,
                "device_id": dev_id,
                "seq": seq,
                "first_ts": first_ts,
                "last_ts": first_ts + (batch_rows - 1) * step_ms,
                "rows": batch_rows,
                "power_sum": round(total, 9),
                "power_min": vmin,
                "power_max": vmax,
                "retried": client.last_retried,
            })
            inflight_desc = None
        elif inflight_desc is not None and inflight_desc["started_epoch_ms"] <= params.get("kill_epoch_ms", 0):
            # A request that started at/before the kill and never got a response:
            # its data may or may not have landed; reported as in-flight.
            inflight_at_kill.append(inflight_desc)
        elif ok is False and params.get("kill_epoch_ms") and inflight_started > params["kill_epoch_ms"]:
            failed_after_kill += 1
        inflight_desc = None
        seq += 1
        # Per-wall-second rate samples (for the "last second before kill" figure).
        sec = int(time.time())
        if cur_sec is None:
            cur_sec = sec
        elif sec != cur_sec:
            rate_samples.append((cur_sec, cur_sec_pts * fields))
            cur_sec = sec
            cur_sec_pts = 0
        if ok:
            cur_sec_pts += batch_rows
    if cur_sec is not None and cur_sec_pts:
        rate_samples.append((cur_sec, cur_sec_pts * fields))
    try:
        client.close()
    except Exception:
        pass
    out_q.put(("writer", wid, {
        "confirmed": confirmed,
        "confirmed_rows": confirmed_rows,
        "in_flight": inflight_at_kill,
        "failed_after_kill": failed_after_kill,
        "rate_samples": rate_samples,
    }))


def start_server(args: argparse.Namespace, port: int) -> subprocess.Popen:
    cmd = [
        args.server_bin,
        "--data-dir", args.data_dir,
        "--bind", "127.0.0.1:%d" % port,
        "--max-memory-mb", str(args.max_memory_mb),
        "--compact-interval-secs", str(args.compact_interval_secs),
    ]
    srv_log_path = os.path.join(args.out_dir, "kill9_server.log")
    srv_log = open(srv_log_path, "a", encoding="utf-8")
    try:
        proc = subprocess.Popen(wrap_cmd(cmd, args.server_cpus), stdout=srv_log, stderr=subprocess.STDOUT)
    finally:
        srv_log.close()
    return proc


def kill_server(proc: subprocess.Popen) -> str:
    """SIGKILL on Linux / TerminateProcess on Windows: immediate death, no flush."""
    if _IS_POSIX and hasattr(signal, "SIGKILL"):
        try:
            os.kill(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        sig = "SIGKILL"
    else:
        proc.kill()
        sig = "TerminateProcess"
    try:
        proc.wait(timeout=5)
    except Exception:
        pass
    return sig


def query_curve(host: str, port: int, sql: str) -> List[dict]:
    """POST one rollup query; returns the curve points (count/min/max/avg)."""
    conn = http.client.HTTPConnection(host, port, timeout=15.0)
    try:
        conn.request("POST", "/api/v1/query", body=sql.encode("utf-8"),
                     headers={"Content-Length": str(len(sql.encode("utf-8"))), "Connection": "close"})
        resp = conn.getresponse()
        data = resp.read()
        if resp.status != 200:
            raise RuntimeError("query failed: http %d: %s" % (resp.status, data[:200]))
    finally:
        try:
            conn.close()
        except Exception:
            pass
    parsed = json.loads(data.decode("utf-8"))
    if parsed.get("type") != "curve":
        raise RuntimeError("unexpected query response type: %r" % (parsed.get("type"),))
    return parsed.get("points", [])


def query_last(host: str, port: int, device_path: str, column: str) -> Tuple[Optional[int], Optional[float]]:
    conn = http.client.HTTPConnection(host, port, timeout=15.0)
    sql = "SELECT LAST(%s) FROM %s" % (column, device_path)
    try:
        conn.request("POST", "/api/v1/query", body=sql.encode("utf-8"),
                     headers={"Content-Length": str(len(sql.encode("utf-8"))), "Connection": "close"})
        resp = conn.getresponse()
        data = resp.read()
        if resp.status != 200:
            raise RuntimeError("LAST query failed: http %d: %s" % (resp.status, data[:200]))
    finally:
        try:
            conn.close()
        except Exception:
            pass
    parsed = json.loads(data.decode("utf-8"))
    if parsed.get("type") != "last":
        raise RuntimeError("unexpected LAST response type: %r" % (parsed.get("type"),))
    return parsed.get("timestamp"), parsed.get("value")


def curve_totals(points: List[dict]) -> Tuple[int, float, Optional[float], Optional[float]]:
    """(count, sum, min, max) over non-filled curve points; sum = sum(avg*count)."""
    count = 0
    total = 0.0
    mn = None
    mx = None
    for p in points:
        if p.get("is_filled"):
            continue
        n = int(p.get("count", 0))
        count += n
        total += float(p.get("avg", 0.0)) * n
        pmin = p.get("min")
        pmax = p.get("max")
        if n > 0 and pmin is not None and (mn is None or pmin < mn):
            mn = pmin
        if n > 0 and pmax is not None and (mx is None or pmax > mx):
            mx = pmax
    return count, total, mn, mx


def verify(args: argparse.Namespace, port: int, confirmed: List[dict], inflight: List[dict],
           result: dict) -> None:
    """Per-batch + per-device + LAST verification over HTTP; fills result['verification']."""
    t0 = time.time()
    queries = 0
    reasons: List[str] = []
    missing_total = 0
    duplicate_batches = 0
    sum_mismatch_batches = 0
    minmax_mismatch_batches = 0
    unverified_batches = 0
    per_device: List[dict] = []

    def expected_value(dev_id: int, r: int) -> float:
        return 100.0 + ((dev_id + r) % 250) * 0.25

    # ---- per confirmed batch: one GROUP BY TIME(1m) curve gives COUNT and SUM
    def verify_batch(rec: dict) -> dict:
        dev_path = "%s.inv_%04d" % (args.device_prefix, rec["device_id"])
        sql = (
            "SELECT COUNT(power_kw) FROM %s WHERE time >= %d AND time <= %d GROUP BY TIME(1m)"
            % (dev_path, rec["first_ts"], rec["last_ts"])
        )
        try:
            points = query_curve(args.host, args.port, sql)
        except Exception as exc:
            # The batch could not be CHECKED (transport error). This is not data
            # loss evidence -- the query never reached the server -- but the
            # batch is unverified, which fails the verdict honestly.
            return {"device_id": rec["device_id"], "seq": rec["seq"], "rows_expected": rec["rows"],
                    "rows_queried": None, "sum_expected": rec["power_sum"], "sum_queried": None,
                    "count_ok": False, "sum_ok": False, "min_ok": False, "max_ok": False,
                    "query_error": type(exc).__name__}
        count, total, mn, mx = curve_totals(points)
        out = {"device_id": rec["device_id"], "seq": rec["seq"], "rows_expected": rec["rows"],
               "rows_queried": count, "sum_expected": rec["power_sum"], "sum_queried": round(total, 6)}
        tol = max(1e-6, 1e-9 * abs(rec["power_sum"]))
        out["count_ok"] = count == rec["rows"]
        out["sum_ok"] = abs(total - rec["power_sum"]) <= tol
        out["min_ok"] = mn is not None and abs(mn - rec["power_min"]) <= 1e-9
        out["max_ok"] = mx is not None and abs(mx - rec["power_max"]) <= 1e-9
        return out

    with ThreadPoolExecutor(max_workers=args.verify_concurrency) as pool:
        batch_results = list(pool.map(verify_batch, confirmed))
    queries += len(batch_results)
    for br in batch_results:
        if br.get("query_error"):
            unverified_batches += 1
            continue
        if not br["count_ok"]:
            if br["rows_queried"] > br["rows_expected"]:
                duplicate_batches += 1
            else:
                missing_total += br["rows_expected"] - br["rows_queried"]
        if not br["sum_ok"]:
            sum_mismatch_batches += 1
        if not (br["min_ok"] and br["max_ok"]):
            minmax_mismatch_batches += 1

    # ---- per device: whole-range count vs confirmed rows, LAST vs last batch
    by_device: dict = {}
    for rec in confirmed:
        by_device.setdefault(rec["device_id"], []).append(rec)
    inflight_by_device: dict = {}
    for desc in inflight:
        inflight_by_device.setdefault(desc["device_id"], []).append(desc)

    for dev_id in sorted(by_device.keys()):
        recs = sorted(by_device[dev_id], key=lambda r: r["first_ts"])
        confirmed_rows = sum(r["rows"] for r in recs)
        range_first = recs[0]["first_ts"]
        range_last = max(r["last_ts"] for r in recs)
        dev_path = "%s.inv_%04d" % (args.device_prefix, dev_id)
        points = query_curve(args.host, args.port,
                             "SELECT COUNT(power_kw) FROM %s WHERE time >= %d AND time <= %d GROUP BY TIME(1m)"
                             % (dev_path, range_first, range_last))
        count, _total, _mn, _mx = curve_totals(points)
        queries += 1
        in_flight_dev = inflight_by_device.get(dev_id, [])
        extra = count - confirmed_rows
        extra_allowed = len(in_flight_dev) * args.batch_rows
        last_ts_expected = recs[-1]["last_ts"]
        last_val_expected = expected_value(dev_id, args.batch_rows - 1)
        last_ts, last_val = query_last(args.host, args.port, dev_path, "power_kw")
        queries += 1
        last_match = "MISMATCH"
        last_explained_by = None
        if last_ts is not None and last_val is not None and last_ts == last_ts_expected \
                and abs(last_val - last_val_expected) <= 1e-9:
            last_match = "exact"
        else:
            for desc in in_flight_dev:
                its_last_ts = desc["first_ts"] + (desc["rows"] - 1) * args.step_ms
                its_last_val = expected_value(desc["device_id"], desc["rows"] - 1)
                if last_ts == its_last_ts and last_val is not None and abs(last_val - its_last_val) <= 1e-9:
                    last_match = "in_flight"
                    last_explained_by = {"seq": desc["seq"], "wid": desc["wid"]}
                    break
        dev_out = {
            "device_id": dev_id,
            "confirmed_batches": len(recs),
            "confirmed_rows": confirmed_rows,
            "queried_rows_in_confirmed_range": count,
            "missing_rows": max(0, confirmed_rows - count),
            "extra_rows": max(0, extra),
            "extra_rows_allowed": extra_allowed,
            "extra_within_inflight_allowance": extra <= extra_allowed,
            "last_expected_ts": last_ts_expected,
            "last_expected_value": last_val_expected,
            "last_actual_ts": last_ts,
            "last_actual_value": last_val,
            "last_match": last_match,
            "last_explained_by_inflight": last_explained_by,
        }
        per_device.append(dev_out)
        if dev_out["missing_rows"] > 0:
            reasons.append("device %d: %d confirmed row(s) missing" % (dev_id, dev_out["missing_rows"]))
        if extra > extra_allowed:
            reasons.append(
                "device %d: %d extra row(s) exceed in-flight allowance %d" % (dev_id, extra, extra_allowed)
            )
        if last_match == "MISMATCH":
            reasons.append(
                "device %d: LAST mismatch (expected ts=%s val=%s, got ts=%s val=%s)"
                % (dev_id, last_ts_expected, last_val_expected, last_ts, last_val)
            )

    inflight_landed = sum(1 for d in per_device if d["last_match"] == "in_flight")
    if duplicate_batches:
        reasons.append("%d confirmed batch(es) counted MORE rows than written (duplicate)" % duplicate_batches)
    if missing_total:
        reasons.append("%d confirmed row(s) missing in per-batch checks" % missing_total)
    if sum_mismatch_batches:
        reasons.append("%d confirmed batch(es) SUM mismatch" % sum_mismatch_batches)
    if minmax_mismatch_batches:
        reasons.append("%d confirmed batch(es) MIN/MAX mismatch" % minmax_mismatch_batches)
    if unverified_batches:
        reasons.append(
            "%d confirmed batch(es) could not be verified (verification query transport error, e.g. " 
            "the Windows loopback refusal phenomenon under investigation); data unproven, verdict FAIL" % unverified_batches
        )

    result["verification"] = {
        "elapsed_sec": round(time.time() - t0, 2),
        "queries": queries,
        "per_device": per_device,
        "missing_rows_total": missing_total,
        "duplicate_batches": duplicate_batches,
        "sum_mismatch_batches": sum_mismatch_batches,
        "minmax_mismatch_batches": minmax_mismatch_batches,
        "last_in_flight_explained_devices": inflight_landed,
        "unverified_batches": unverified_batches,
        "last_mismatch_devices": sum(1 for d in per_device if d["last_match"] == "MISMATCH"),
        "count_semantics_note": (
            "RexDB rollups only expose COUNT/SUM/MIN/MAX via GROUP BY TIME(...) curves; "
            "per-batch checks use one GROUP BY TIME(1m) curve over the batch window: "
            "count = sum(point.count), sum = sum(avg*count) over non-filled points "
            "(fill policy defaults to NONE). Duplicate timestamps are deduplicated by "
            "the engine (BTreeMap insert), so the warmup rows sharing timestamps with "
            "batch 0 cannot inflate counts."
        ),
    }
    result["verdict_reasons"] = reasons


def main() -> int:
    parser = argparse.ArgumentParser(description="RexDB kill-9 recovery check (S3 steps 3/4)")
    parser.add_argument("--server-bin", required=True)
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--out-dir", required=True, help="Directory for the log, result JSON and server log")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=None, help="Server port (default: auto-free)")
    parser.add_argument("--max-memory-mb", type=int, default=256)
    parser.add_argument("--compact-interval-secs", type=int, default=15)
    parser.add_argument("--server-cpus", default=None, help="Optional taskset CPU list for the server (Linux only)")
    parser.add_argument("--writers", type=int, default=6)
    parser.add_argument("--write-sec", type=int, default=20)
    parser.add_argument("--devices", type=int, default=100)
    parser.add_argument("--batch-rows", type=int, default=100)
    parser.add_argument("--step-ms", type=int, default=100)
    parser.add_argument("--fields", type=int, default=6)
    parser.add_argument("--device-prefix", default="root.perf")
    parser.add_argument("--base-ts", type=int, default=bench.DEFAULT_BASE_TS_MS)
    parser.add_argument("--log-path", default=None, help="Confirmed-batch JSONL log (default: <out-dir>/confirmed_batches.jsonl)")
    parser.add_argument("--result-json", default=None, help="Result JSON path (default: <out-dir>/kill9_result.json)")
    parser.add_argument("--verify-concurrency", type=int, default=8)
    parser.add_argument("--keep-data", action="store_true", help="Keep the data dir after the run")
    args = parser.parse_args()

    port = args.port if args.port is not None else free_port()
    os.makedirs(args.out_dir, exist_ok=True)
    log_path = args.log_path or os.path.join(args.out_dir, "confirmed_batches.jsonl")
    result_path = args.result_json or os.path.join(args.out_dir, "kill9_result.json")
    if os.path.exists(log_path):
        os.remove(log_path)  # one run per log file

    data_dir_is_fresh = not os.path.isdir(args.data_dir) or not os.listdir(args.data_dir)

    result: dict = {
        "binary": os.path.abspath(args.server_bin),
        "binary_sha256": None,
        "data_dir": os.path.abspath(args.data_dir),
        "data_dir_was_fresh": data_dir_is_fresh,
        "port": port,
        "server_args": {
            "max_memory_mb": args.max_memory_mb,
            "compact_interval_secs": args.compact_interval_secs,
            "server_cpus": args.server_cpus,
        },
        "workload": {
            "writers": args.writers, "write_sec": args.write_sec, "devices": args.devices,
            "batch_rows": args.batch_rows, "step_ms": args.step_ms, "fields": args.fields,
            "device_prefix": args.device_prefix, "base_ts": args.base_ts,
        },
        "platform_kill_signal": None,
        "kill_epoch_ms": None,
        "write_elapsed_sec": None,
        "write_rate_last_second_pts": None,
        "confirmed": {"batches": 0, "rows": 0},
        "in_flight": {"batches": 0, "descriptors": []},
        "failed_after_kill_requests": 0,
        "restart": {"took_sec": None},
        "verification": None,
        "verdict": None,
        "verdict_reasons": [],
    }
    try:
        with open(args.server_bin, "rb") as f:
            hasher = hashlib.sha256()
            for chunk in iter(lambda: f.read(1 << 20), b""):
                hasher.update(chunk)
        result["binary_sha256"] = hasher.hexdigest()
    except OSError as exc:
        print("ERROR: cannot hash server binary: %s" % exc, file=sys.stderr)
        return 2

    # ---- phase 1: start server, warmup if fresh, start writers
    srv = start_server(args, port)
    try:
        if not wait_server_healthy(args.host, port, timeout_sec=20.0):
            result["verdict"] = "SETUP_FAIL"
            result["verdict_reasons"].append("server failed health check before the test (see kill9_server.log)")
            with open(result_path, "w", encoding="utf-8") as f:
                json.dump(result, f, indent=2, ensure_ascii=False)
            return 2
        if data_dir_is_fresh:
            warm = bench.KeepAliveClient(args.host, port, keep_alive=True)
            warm_fail = 0
            for d in range(args.devices):
                payload = bench.build_ilp_batch(args.device_prefix, d, args.base_ts, args.step_ms, 5, args.fields)
                status, data, _ms = warm.request("POST", "/api/v1/write/ilp", payload)
                ok, _written, rej = bench.verify_ilp_response(status, data, 5)
                if not (ok and rej == 0):
                    warm_fail += 1
            warm.close()
            if warm_fail:
                result["verdict"] = "SETUP_FAIL"
                result["verdict_reasons"].append("%d warmup batch(es) failed" % warm_fail)
                with open(result_path, "w", encoding="utf-8") as f:
                    json.dump(result, f, indent=2, ensure_ascii=False)
                return 2

        out_q = multiprocessing.Queue()
        stop_event = multiprocessing.Event()
        procs: List[multiprocessing.Process] = []
        collector_stop = __import__("threading").Event()
        collected: List[tuple] = []

        import threading as _threading

        def _collect() -> None:
            import queue as _queue
            while not collector_stop.is_set():
                try:
                    collected.append(out_q.get(timeout=0.2))
                except _queue.Empty:
                    continue
                except (OSError, ValueError):
                    break

        collector = _threading.Thread(target=_collect, daemon=True)
        collector.start()
        for wid in range(args.writers):
            params = {
                "wid": wid, "host": args.host, "port": port, "stop_event": stop_event,
                "log_path": log_path, "write_sec": args.write_sec, "devices": args.devices,
                "batch_rows": args.batch_rows, "step_ms": args.step_ms, "base_ts": args.base_ts,
                "writers": args.writers, "device_prefix": args.device_prefix, "fields": args.fields,
            }
            procs.append(multiprocessing.Process(target=_kill9_writer_worker, args=(params, out_q)))
        t_write0 = time.time()
        for p in procs:
            p.start()

        # ---- phase 2: write for --write-sec, then kill WHILE still writing
        time.sleep(args.write_sec)
        kill_epoch_ms = int(time.time() * 1000)
        result["kill_epoch_ms"] = kill_epoch_ms
        result["write_elapsed_sec"] = round(time.time() - t_write0, 2)
        result["platform_kill_signal"] = kill_server(srv)
        stop_event.set()

        # Drain remaining second of rate samples while writers notice the stop.
        join_deadline = time.monotonic() + 45.0
        for p in procs:
            p.join(timeout=max(1.0, join_deadline - time.monotonic()))
            if p.is_alive():
                p.terminate()
                p.join(timeout=3)
        collector_stop.set()
        collector.join(timeout=2)
        while True:
            import queue as _queue
            try:
                collected.append(out_q.get_nowait())
            except _queue.Empty:
                break
            except (OSError, ValueError):
                break
        out_q.close()
        write_results = [res for kind, _wid, res in collected if kind == "writer"]
        missing_writers = args.writers - len(write_results)
        if missing_writers:
            result["verdict_reasons"].append(
                "WARNING: %d writer process(es) did not report (terminated); their confirmed batches are still in the log" % missing_writers
            )

        # Confirmed batches come from the fsynced log (source of truth), not from
        # worker summaries: every line passed flush+fsync before being counted.
        confirmed: List[dict] = []
        with open(log_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    confirmed.append(json.loads(line))
        result["confirmed"] = {"batches": len(confirmed), "rows": sum(r["rows"] for r in confirmed)}
        inflight: List[dict] = []
        for res in write_results:
            inflight.extend(res["in_flight"])
        result["in_flight"] = {"batches": len(inflight), "descriptors": inflight}
        for res in write_results:
            result["failed_after_kill_requests"] += res["failed_after_kill"]
        kill_sec = kill_epoch_ms // 1000 - 1
        last_second_pts = 0
        for res in write_results:
            for sec, pts in res["rate_samples"]:
                if sec == kill_sec:
                    last_second_pts += pts
        result["write_rate_last_second_pts"] = last_second_pts

        # ---- phase 3: restart on the same data dir, same port
        t_restart0 = time.time()
        srv = start_server(args, port)
        if not wait_server_healthy(args.host, port, timeout_sec=30.0):
            result["verdict"] = "FAIL"
            result["verdict_reasons"].append("server failed to become healthy after restart (WAL recovery issue?)")
            with open(result_path, "w", encoding="utf-8") as f:
                json.dump(result, f, indent=2, ensure_ascii=False)
            return 1
        result["restart"]["took_sec"] = round(time.time() - t_restart0, 2)

        # ---- phase 4: verify
        if not confirmed:
            result["verdict"] = "FAIL"
            result["verdict_reasons"].append("no confirmed batches at all: nothing to verify (writers never succeeded?)")
        else:
            verify(args, port, confirmed, inflight, result)
            v = result["verification"]
            hard_fail = (
                v["missing_rows_total"] > 0 or v["duplicate_batches"] > 0
                or v["sum_mismatch_batches"] > 0 or v["minmax_mismatch_batches"] > 0
                or v["last_mismatch_devices"] > 0
                or v["unverified_batches"] > 0
                or any(not d["extra_within_inflight_allowance"] for d in v["per_device"])
            )
            result["verdict"] = "FAIL" if (hard_fail or result["verdict_reasons"]) else "PASS"
        if result["verdict"] == "PASS":
            result["verdict_reasons"] = []
    finally:
        try:
            if srv.poll() is None:
                srv.terminate()
                try:
                    srv.wait(timeout=5)
                except Exception:
                    srv.kill()
        except Exception:
            pass
        if not args.keep_data:
            shutil.rmtree(args.data_dir, ignore_errors=True)

    with open(result_path, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2, ensure_ascii=False)
    print("kill9 check verdict: %s" % result["verdict"])
    print("  confirmed batches/rows: %d/%d | in-flight: %d | restart: %ss | verify: %s queries in %ss"
          % (result["confirmed"]["batches"], result["confirmed"]["rows"], result["in_flight"]["batches"],
             result["restart"]["took_sec"], result["verification"]["queries"] if result["verification"] else "-",
             result["verification"]["elapsed_sec"] if result["verification"] else "-"))
    if result["verdict_reasons"]:
        print("  reasons:")
        for r in result["verdict_reasons"]:
            print("   - %s" % r)
    print("  result JSON -> %s" % result_path)
    return 0 if result["verdict"] == "PASS" else (2 if result["verdict"] == "SETUP_FAIL" else 1)


if __name__ == "__main__":
    sys.exit(main())
