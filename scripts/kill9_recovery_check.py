#!/usr/bin/env python3
"""
RexDB kill-9 recovery check (S3 steps 3 & 4: release and musl binaries).

Flow:
  1. Start the given server binary on the given data dir, wait for /health.
  2. If the data dir is fresh, warm it up exactly like the bench (5 rows per
     device via the bench's own payload builder -- imported, not copied).
  3. Start N writer PROCESSES (multiprocessing; module-level spawn-safe worker)
     that continuously write predictable batches. Every batch that returns
     success with `rejected == []` is appended as one JSON line to THAT
     writer's own log file (<prefix>.w<wid>) with flush+fsync BEFORE it counts
     as "confirmed" (device id, seq, first/last row timestamp, row count,
     exact power_kw sum/min/max from the payload formula, and whether the
     request needed the client's transparent retry). One file per writer:
     concurrent appends from several processes to one shared file are not
     safe on Windows (append = seek-to-end per write; observed as overwritten
     records and a corrupted blank line in the 2026-12-18 pre-fix run). The
     payload matches scripts/perf_http_bench.py: per row
     power_kw = 100.0 + ((device_id + r) % 250) * 0.25,
     ts = base_ts + seq*batch_rows*step_ms + r*step_ms (bench.build_ilp_batch).
  4. After --write-sec seconds, while the writers are STILL running, the kill
     epoch (wall-clock ms) is written into a multiprocessing.Value shared with
     the writers and THEN the server is killed: SIGKILL via os.kill on Linux;
     TerminateProcess (proc.kill()) on Windows. Both are "the process dies
     immediately with no chance to flush" — equivalent for this check.
     Writers stop; the batches that were in flight at kill time (request
     started at or before the kill epoch, response never arrived) are
     reported; the write throughput of the last full wall-second before the
     kill is recorded.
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

KNOWN ISSUE -> FIXED (2026-12-18, see
reports/2026-12-18-stage-summary-harness-hardening.md section 5):
On Windows, when this script's OWN process used to run the verification
burst (8 threads, new connection per query) against the freshly restarted
server, a large fraction of its connect() calls could be refused
(WinError 10061) even though the server process was alive, still
LISTENING (netstat), and /health returned 200 again immediately after
the burst window. The identical burst from an INDEPENDENT python
process against the same server at the same moment succeeded 2000/2000,
and manually started servers (same port kill+restart sequence, kill-9
recovered data dir, fresh data dir) never refused. The refusal was local
to the orchestrating process (which owns the multiprocessing machinery).
FIX: the whole verification phase now runs in an independent OS process
(scripts/kill9_verify_worker.py, plain `sys.executable` subprocess with no
multiprocessing machinery in its ancestry), so the burst originates from a
clean client exactly like the successful external probes. If the worker
itself fails, times out or crashes, the run is marked FAIL ("data
unproven") -- nothing is relaxed.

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
    """One writer process: predictable batches, fsync-confirmed log, in-flight tracking.

    Appends to its OWN log file only (params["log_path"]): concurrent appends
    from several processes to one shared file are not safe on Windows
    (append = seek-to-end per write, so writers overwrite each other's
    records -- observed as lost confirmed batches and a corrupted blank
    line in the 2026-12-18 pre-fix run).
    """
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
    kill_epoch_holder = params.get("kill_epoch_holder")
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
        # The kill epoch is written by the parent into the shared value right
        # before the kill; read it at classification time (the params dict is
        # built before the writers start, so it cannot carry the timestamp).
        killed_ms = int(kill_epoch_holder.value) if kill_epoch_holder is not None \
            else int(params.get("kill_epoch_ms", 0))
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
        elif inflight_desc is not None and inflight_desc["started_epoch_ms"] <= killed_ms:
            # A request that started at/before the kill and never got a response:
            # its data may or may not have landed; reported as in-flight.
            inflight_at_kill.append(inflight_desc)
        elif ok is False and killed_ms and inflight_started > killed_ms:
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


VERIFY_WORKER_TIMEOUT_SEC = 900.0


def run_verify_subprocess(args: argparse.Namespace, port: int, confirmed: List[dict], inflight: List[dict],
                          result: dict) -> None:
    """Run the verify phase in an independent OS process (see module docstring).

    The orchestrating process owns the multiprocessing machinery; on Windows its
    own connect() calls were refused during a burst (WinError 10061) even though
    the server was healthy and the identical burst from an independent process
    succeeded. All verification HTTP traffic now originates from the fresh,
    machinery-free child (scripts/kill9_verify_worker.py), so the burst behaves
    exactly like any external client. Worker crash/timeout => FAIL ("data
    unproven"), never silently skipped.
    """
    params = {
        "host": args.host, "port": port, "device_prefix": args.device_prefix,
        "batch_rows": args.batch_rows, "step_ms": args.step_ms,
        "verify_concurrency": args.verify_concurrency,
        "confirmed": confirmed, "inflight": inflight,
    }
    params_path = os.path.join(args.out_dir, "verify_params.json")
    out_path = os.path.join(args.out_dir, "verify_out.json")
    with open(params_path, "w", encoding="utf-8") as f:
        json.dump(params, f, ensure_ascii=False)
    worker = os.path.join(os.path.dirname(os.path.abspath(__file__)), "kill9_verify_worker.py")
    cmd = [sys.executable, worker, "--params", params_path, "--out", out_path]
    t0 = time.time()
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    try:
        _out, err = proc.communicate(timeout=VERIFY_WORKER_TIMEOUT_SEC)
        rc = proc.returncode
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.communicate()
        result["verification"] = None
        result["verdict_reasons"].append(
            "verification worker timed out after %ds; data unproven, verdict FAIL"
            % int(VERIFY_WORKER_TIMEOUT_SEC)
        )
        return
    if rc != 0 or not os.path.exists(out_path):
        result["verification"] = None
        result["verdict_reasons"].append(
            "verification worker failed (rc=%s) after %.1fs: %s; data unproven, verdict FAIL"
            % (rc, time.time() - t0, (err or "").strip()[-400:])
        )
        return
    with open(out_path, "r", encoding="utf-8") as f:
        worker_out = json.load(f)
    v = worker_out["verification"]
    v["worker_pid"] = proc.pid
    v["worker_elapsed_sec"] = round(time.time() - t0, 2)
    result["verification"] = v
    result["verdict_reasons"].extend(worker_out.get("reasons", []))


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
    parser.add_argument("--log-path", default=None, help="Prefix for per-writer confirmed-batch JSONL logs (<prefix>.w0, .w1, ...; default: <out-dir>/confirmed_batches.jsonl)")
    parser.add_argument("--result-json", default=None, help="Result JSON path (default: <out-dir>/kill9_result.json)")
    parser.add_argument("--verify-concurrency", type=int, default=8)
    parser.add_argument("--keep-data", action="store_true", help="Keep the data dir after the run")
    args = parser.parse_args()

    port = args.port if args.port is not None else free_port()
    os.makedirs(args.out_dir, exist_ok=True)
    # Per-writer confirmed logs: several processes appending to ONE file race on
    # Windows (append = seek-to-end per write) and overwrite each other's
    # records; one file per writer is race-free by construction.
    log_prefix = args.log_path or os.path.join(args.out_dir, "confirmed_batches.jsonl")
    writer_log_paths = ["%s.w%d" % (log_prefix, wid) for wid in range(args.writers)]
    result_path = args.result_json or os.path.join(args.out_dir, "kill9_result.json")
    for path in writer_log_paths:
        if os.path.exists(path):
            os.remove(path)  # one run per log file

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
        # Shared kill epoch: the parent writes the wall-clock ms of the kill
        # right before it kills; writers read it to classify in-flight
        # requests. (A plain value inside `params` cannot work -- params is
        # built before the writers start, so it can never carry the timestamp.)
        kill_epoch_holder = multiprocessing.Value("q", 0)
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
                "log_path": writer_log_paths[wid], "write_sec": args.write_sec, "devices": args.devices,
                "batch_rows": args.batch_rows, "step_ms": args.step_ms, "base_ts": args.base_ts,
                "writers": args.writers, "device_prefix": args.device_prefix, "fields": args.fields,
                "kill_epoch_holder": kill_epoch_holder,
            }
            procs.append(multiprocessing.Process(target=_kill9_writer_worker, args=(params, out_q)))
        t_write0 = time.time()
        for p in procs:
            p.start()

        # ---- phase 2: write for --write-sec, then kill WHILE still writing
        time.sleep(args.write_sec)
        kill_epoch_ms = int(time.time() * 1000)
        kill_epoch_holder.value = kill_epoch_ms  # visible to writers BEFORE the kill lands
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

        # Confirmed batches come from the fsynced per-writer logs (source of
        # truth), not from worker summaries: every line passed flush+fsync
        # before being counted. A line that fails to parse is NOT skipped
        # silently -- it is counted and fails the verdict.
        confirmed: List[dict] = []
        corrupt_lines = 0
        for path in writer_log_paths:
            if not os.path.exists(path):
                continue
            with open(path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        confirmed.append(json.loads(line))
                    except ValueError:
                        corrupt_lines += 1
        result["confirmed"] = {"batches": len(confirmed), "rows": sum(r["rows"] for r in confirmed)}
        result["confirmed"]["log_files"] = writer_log_paths
        if corrupt_lines:
            result["verdict_reasons"].append(
                "%d confirmed-log line(s) failed to parse (log corruption); verdict FAIL" % corrupt_lines
            )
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

        # ---- phase 4: verify (in an independent OS process, see module docstring)
        if not confirmed:
            result["verdict"] = "FAIL"
            result["verdict_reasons"].append("no confirmed batches at all: nothing to verify (writers never succeeded?)")
        else:
            run_verify_subprocess(args, port, confirmed, inflight, result)
            v = result["verification"]
            if v is None:
                # Worker crash/timeout: the reason was already appended; the
                # data stays unproven and the verdict stays honestly FAIL.
                result["verdict"] = "FAIL"
            else:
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
