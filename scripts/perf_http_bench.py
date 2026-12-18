#!/usr/bin/env python3
"""
RexDB Performance & Soak Benchmark Driver (Zero External Dependencies, Python 3.8+)

Supports 4 benchmark modes over HTTP/1.1 (with Keep-Alive connection reuse):
  1. ingest    : Multi-client concurrent ILP batch ingestion throughput & latency (P50/P95/P99)
                 with strict `written_points == expected_rows` and `rejected == []` verification.
  2. query     : Energy query latency benchmark (LAST, 1m/5m/15m/1h Rollup, COUNTER_DELTA, INTEGRAL).
                 Supports `--multiprocess` to bypass Python GIL for true server-side latency/QPS.
  3. mixed     : Concurrent read/write mixed workload with strict response-body verification.
                 Client architecture selectable via `--client-mode process|thread`
                 (default process); see "Mixed-mode client" below.
  4. soak-http : Sustained HTTP ingestion + periodic `/api/v1/metrics` sampling.

Mixed-mode client (`mixed` only):
  `--client-mode process` (default): every write/read worker runs in its own OS
  process (multiprocessing, spawn-safe module-level worker functions). Each
  worker stops at its own deadline (duration passed down by the parent); the
  parent joins with a timeout and terminates stragglers -- terminated workers
  are counted in `client_worker_terminated` and contribute no data (no zeros
  are fabricated). Device warmup stays in the parent. Children return latency
  arrays, counters and failure records; the parent merges and re-applies the
  100-record cap. `--client-mode thread`: the legacy single-process
  GIL-shared client, kept to quantify client-side amplification. Both modes
  emit the SAME result structure, tagged with `"client_mode"`.

Read latency per query type (`mixed` only):
  Readers alternate `SELECT LAST(power_kw) FROM <dev>` and
  `SELECT AVG(power_kw) ... GROUP BY TIME(15m)`. The result splits these into
  `read.last` and `read.agg`, each with `count`, `qps`, `errors`, `latency`
  (same fields as `summarize_latencies`) and per-category `failure_counts`.
  `read.qps` / `read.errors` / `read.latency` / `read.failure_counts` remain
  the totals and equal the sum of the two parts (count and errors exactly).

Aggregation query window (`mixed` only) -- calibration note:
  Each write batch advances the DATA time axis by `batch_rows * step_ms`
  (default 100 x 100 ms = 10 s per batch), far faster than wall time, so a
  fixed window `[base_ts, base_ts + 24h]` stops covering freshly written data
  after `window_sec / data_time_rate` seconds (with the old defaults the
  first ~31 s read hot data and the rest read a compacted cold region).
  `--query-window-mode sliding` (default) makes the aggregation window follow
  the WRITE FRONTIER: after every batch that returns success, the writer
  publishes the batch's right end (`ts + batch_rows * step_ms`) to a shared,
  monotonic non-decreasing frontier (thread mode: lock-guarded shared int;
  process mode: `multiprocessing.Value` int64, lock on publish, unlocked
  read). The aggregation window is
  `end = --query-end-ts if given else frontier`;
  `start = max(base_ts, end - --query-window-ms)`. This keeps the query shape
  (96 x 15-minute buckets, 100 ms step) and the write load unchanged while
  reads always land on the region being written. `LAST` has no window and is
  untouched. `--query-window-mode fixed` keeps the legacy behavior
  (`[base_ts, base_ts + --query-window-ms]`) for comparison only.
  Result fields: `write.frontier_ts_ms` (frontier at the end),
  `write.data_time_rate_x` ((frontier - base_ts) / 1000 / elapsed_sec),
  `read.query_window = {mode, span_ms, end_ts_first, end_ts_last, end_ts_max}`
  (first/last/max of the window's right end across all aggregation queries;
  first = earliest worker's first, last/max = latest observed), and in fixed
  mode `read.query_window.exhausted_after_sec` (= window_sec / data_time_rate,
  i.e. after how many wall seconds new data falls outside the window).

Read-only phase (`mixed` with `--writers 0`):
  No warmup writes are performed (warmup writes rows!). Device-schema warmup
  only happens when writers > 0 and `--no-warmup` is absent. Use
  `--query-end-ts <frontier of the write phase>` to pin the aggregation
  window's right end for a read-only run against an existing data dir.

Failure recording (all modes):
  Every ultimately-failed request is recorded once -- transport errors (after the
  existing 15s-timeout x 1 auto-retry is exhausted), HTTP non-200 responses, and
  response-body verification failures (e.g. written_points mismatch / non-empty
  rejected). One failure record:

    ts_epoch_ms  int    epoch milliseconds (UTC) at the moment the failure was recorded
    op           str    "read" | "write"
    category     str    stable category: timeout | conn_reset | conn_refused |
                        http_4xx | http_5xx | other
    http_status  int?   HTTP status code when the server responded, else null
    exception    str?   exception class name for transport errors, else null
    detail       str    response-body snippet (first 200 bytes, control chars
                        stripped) or the exception message

  Result JSON fields:
    failures            array of at most the first 100 records, returned sorted
                        by ts_epoch_ms; with --multiprocess the retained slice
                        is the first-collected merge from the workers, not
                        guaranteed to be the globally earliest 100 failures
    failures_total      int, the true total number of failed requests
    failures_truncated  bool, true when failures_total > len(failures)
    failure_counts      {category: count} for the single-sided modes
                        (ingest / soak-http: writes; query: reads, per
                        benchmark). In mixed mode counts are split per side into
                        write.failure_counts and read.failure_counts instead.
                        All six categories are always present (zeros included)
                        and their sum equals the corresponding side's `errors`.

  Counting semantics are unchanged: `errors` is still the total number of failed
  requests, and verified_written_rows / rejected_items keep their original
  algorithms. With zero failures `failures` is an empty array and every category
  count is 0, but all fields still appear. With `--multiprocess`, workers
  collect failures locally and the parent merges them and re-applies the
  100-record cap.

Example usage:
  python3 scripts/perf_http_bench.py ingest --host 127.0.0.1 --port 6655 --clients 8 --devices 100 --batch-rows 200 --batches 500 --multiprocess
  python3 scripts/perf_http_bench.py query  --host 127.0.0.1 --port 6655 --devices 100 --concurrency 8 --iterations 800 --multiprocess
  python3 scripts/perf_http_bench.py mixed  --host 127.0.0.1 --port 6655 --writers 6 --readers 4 --duration 120
  python3 scripts/perf_http_bench.py soak-http --host 127.0.0.1 --port 6655 --duration 180 --sample-interval 5
"""

import argparse
import base64
import concurrent.futures
import http.client
import json
import math
import multiprocessing
import os
import queue
import socket
import threading
import time
from typing import Dict, List, Optional, Tuple


# Default aligned base timestamp: 2025-12-16 00:00:00 UTC+8
DEFAULT_BASE_TS_MS = 1_765_843_200_000 - 8 * 3_600_000

# --- Failure recording -------------------------------------------------------
# Stable failure categories; counts always include all of them (zeros included).
FAILURE_CATEGORIES = ("timeout", "conn_reset", "conn_refused", "http_4xx", "http_5xx", "other")
# Result JSON keeps at most this many individual records; everything beyond it is
# still counted in failures_total / failure_counts.
MAX_FAILURE_RECORDS = 100
# Response-body snippet kept per failure record, in bytes (before control-char strip).
MAX_FAILURE_DETAIL_BYTES = 200


def _sanitize_detail(raw: bytes, limit: int = MAX_FAILURE_DETAIL_BYTES) -> str:
    """Decode a byte snippet, drop control characters (C0 + DEL), keep it short."""
    if not raw:
        return ""
    text = raw[:limit].decode("utf-8", errors="replace")
    return "".join(ch for ch in text if ch >= " " and ch != "\x7f").strip()


def classify_failure(status: int, exc: Optional[BaseException]) -> str:
    """Map a failed request to a stable category name."""
    if status and 400 <= status < 500:
        return "http_4xx"
    if status and status >= 500:
        return "http_5xx"
    if exc is not None:
        if isinstance(exc, (socket.timeout, TimeoutError)):
            return "timeout"
        if isinstance(exc, ConnectionRefusedError):
            return "conn_refused"
        # Covers ConnectionResetError / ConnectionAbortedError / BrokenPipeError and
        # http.client.RemoteDisconnected (a ConnectionResetError subclass).
        if isinstance(exc, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)):
            return "conn_reset"
        return "other"
    return "other"


def make_failure_record(op: str, status: int, exc: Optional[BaseException], body: bytes) -> dict:
    """Build one failure record (see module docstring for the field contract)."""
    detail = _sanitize_detail(body)
    if not detail and exc is not None:
        detail = _sanitize_detail(str(exc).encode("utf-8", errors="replace"))
    return {
        "ts_epoch_ms": int(time.time() * 1000),
        "op": op,
        "category": classify_failure(status, exc),
        "http_status": int(status) if status else None,
        "exception": type(exc).__name__ if exc is not None else None,
        "detail": detail,
    }


class FailureRecorder:
    """Thread-safe collector for per-request failure records.

    Semantics (see module docstring): every ultimately-failed request is recorded
    exactly once; `failures` keeps the first MAX_FAILURE_RECORDS records while
    `failures_total` counts all of them; per-category counts are tracked per op
    ("read" / "write"), always include every category (zeros included), and sum
    to that op's `errors` count. `merge_info` folds in the info dict of another
    recorder (used by `--multiprocess` workers); the cap is re-applied on merge.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: List[dict] = []
        self._total = 0
        self._counts: Dict[str, Dict[str, int]] = {
            op: {c: 0 for c in FAILURE_CATEGORIES} for op in ("read", "write")
        }

    def record(self, op: str, status: int, exc: Optional[BaseException] = None, body: bytes = b"") -> str:
        """Record one failed request; returns its category name (so callers can
        maintain per-query-type counts from the same classification)."""
        rec = make_failure_record(op, status, exc, body)
        with self._lock:
            self._total += 1
            self._counts[op][rec["category"]] += 1
            if len(self._records) < MAX_FAILURE_RECORDS:
                self._records.append(rec)
        return rec["category"]

    def merge_info(self, info: dict) -> None:
        with self._lock:
            self._total += info["failures_total"]
            for rec in info["failures"]:
                if len(self._records) < MAX_FAILURE_RECORDS:
                    self._records.append(rec)
            for op, counts in info["failure_counts"].items():
                target = self._counts.setdefault(op, {c: 0 for c in FAILURE_CATEGORIES})
                for cat, n in counts.items():
                    target[cat] = target.get(cat, 0) + n

    def info(self) -> dict:
        with self._lock:
            records = sorted(self._records, key=lambda rec: rec["ts_epoch_ms"])
            return {
                "failures": records,
                "failures_total": self._total,
                "failures_truncated": self._total > len(self._records),
                "failure_counts": {op: dict(cnts) for op, cnts in self._counts.items()},
            }


class ThreadFrontier:
    """Write frontier for the thread-mode mixed client: lock-guarded shared int,
    monotonic non-decreasing (publish only raises it)."""

    def __init__(self, initial: int) -> None:
        self._lock = threading.Lock()
        self._value = initial

    def publish(self, ts_ms: int) -> None:
        with self._lock:
            if ts_ms > self._value:
                self._value = ts_ms

    def current(self) -> int:
        with self._lock:
            return self._value


class ProcessFrontier:
    """Write frontier for the process-mode mixed client: multiprocessing.Value
    int64 shared with the workers; publish takes the lock, read is lock-free
    (an int read is atomic and the frontier is only advisory for the window)."""

    def __init__(self, initial: int) -> None:
        self._value = multiprocessing.Value("q", initial)

    def publish(self, ts_ms: int) -> None:
        with self._value.get_lock():
            if ts_ms > self._value.value:
                self._value.value = ts_ms

    def current(self) -> int:
        return self._value.value


def resolve_agg_window(
    window_mode: str,
    window_ms: int,
    end_ts_pin: Optional[int],
    frontier_value: int,
    base_ts: int,
) -> int:
    """Return the aggregation window's right end (end_ts) for one query.

    sliding: end = --query-end-ts if pinned, else the current write frontier.
    fixed:   end = base_ts + window_ms (legacy behavior).
    """
    if window_mode == "fixed":
        return base_ts + window_ms
    if end_ts_pin is not None:
        return end_ts_pin
    return frontier_value


def percentile(sorted_vals: List[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    idx = (len(sorted_vals) - 1) * p
    lo = int(math.floor(idx))
    hi = int(math.ceil(idx))
    if lo == hi:
        return sorted_vals[lo]
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (idx - lo)


def summarize_latencies(lat_ms: List[float]) -> Dict[str, float]:
    if not lat_ms:
        return {"count": 0, "avg_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
    s = sorted(lat_ms)
    return {
        "count": len(s),
        "avg_ms": round(sum(s) / len(s), 3),
        "p50_ms": round(percentile(s, 0.50), 3),
        "p95_ms": round(percentile(s, 0.95), 3),
        "p99_ms": round(percentile(s, 0.99), 3),
        "max_ms": round(s[-1], 3),
    }


def make_auth_header(auth: Optional[str]) -> Dict[str, str]:
    if not auth:
        return {}
    token = base64.b64encode(auth.encode("utf-8")).decode("ascii")
    return {"Authorization": f"Basic {token}"}


def verify_ilp_response(status: int, data: bytes, expected_rows: int) -> Tuple[bool, int, int]:
    """
    Strictly validates HTTP 200 AND response body:
      - `written_points == expected_rows`
      - `len(rejected) == 0`
    Returns `(is_ok, written_rows, rejected_count)`.
    """
    if status != 200:
        return False, 0, expected_rows
    try:
        parsed = json.loads(data.decode("utf-8"))
        written = int(parsed.get("written_points", -1))
        rejected = parsed.get("rejected", [])
        rej_cnt = len(rejected) if isinstance(rejected, list) else 1
        ok = (written == expected_rows) and (rej_cnt == 0)
        return ok, max(0, written), rej_cnt
    except Exception:
        return False, 0, expected_rows


class KeepAliveClient:
    """Reusable HTTP/1.1 Keep-Alive client with automatic transparent reconnect.

    On transport failure the request is retried once (unchanged behavior); if the
    final attempt also fails, `request()` returns status 0 and `self.last_exc`
    holds the exception of that final attempt for failure recording.
    """

    def __init__(self, host: str, port: int, auth: Optional[str] = None, keep_alive: bool = True, timeout: float = 15.0):
        self.host = host
        self.port = port
        self.keep_alive = keep_alive
        self.timeout = timeout
        self.base_headers = make_auth_header(auth)
        self.base_headers["Connection"] = "keep-alive" if keep_alive else "close"
        self.conn: Optional[http.client.HTTPConnection] = None
        self.last_exc: Optional[Exception] = None
        self.last_retried: bool = False

    def _ensure_conn(self) -> http.client.HTTPConnection:
        if self.conn is None:
            self.conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
            self.conn.connect()
            if self.conn.sock is not None:
                try:
                    self.conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except OSError:
                    pass
        return self.conn

    def request(self, method: str, path: str, body: bytes = b"") -> Tuple[int, bytes, float]:
        t0 = time.perf_counter()
        last_err: Optional[Exception] = None
        self.last_exc = None
        self.last_retried = False
        for attempt in range(2):
            try:
                conn = self._ensure_conn()
                headers = dict(self.base_headers)
                if body:
                    headers["Content-Length"] = str(len(body))
                conn.request(method, path, body=body, headers=headers)
                resp = conn.getresponse()
                data = resp.read()
                status = resp.status
                if not self.keep_alive or resp.will_close:
                    self.close()
                return status, data, (time.perf_counter() - t0) * 1000.0
            except Exception as exc:
                last_err = exc
                self.last_exc = exc
                self.last_retried = True
                self.close()
                if attempt == 1:
                    break
        return 0, str(last_err).encode("utf-8"), (time.perf_counter() - t0) * 1000.0

    def close(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None


def build_ilp_batch(
    device_prefix: str,
    device_id: int,
    start_ts_ms: int,
    step_ms: int,
    rows: int,
    fields: int,
) -> bytes:
    """Builds an energy-domain ILP payload for one device (rows * fields data points)."""
    dev = f"{device_prefix}.inv_{device_id:04d}"
    lines = []
    for r in range(rows):
        ts = start_ts_ms + r * step_ms
        fparts = [
            f"power_kw={100.0 + ((device_id + r) % 250) * 0.25:.2f}",
            f"energy_kwh={5000.0 + r * 0.125:.3f}",
        ]
        if fields >= 3:
            fparts.append(f"voltage_v={380.0 + (r % 15) * 0.1:.2f}")
        if fields >= 4:
            fparts.append(f"current_a={120.0 + (r % 30) * 0.2:.2f}")
        if fields >= 5:
            fparts.append(f"temp_c={35.0 + (r % 20) * 0.1:.2f}")
        if fields >= 6:
            fparts.append(f"freq_hz={50.00 + ((r % 5) - 2) * 0.01:.2f}")
        for extra in range(6, fields):
            fparts.append(f"m_{extra}={10.0 + (r % 100) * 0.1:.2f}")
        lines.append(f"{dev} {','.join(fparts)} {ts}")
    return ("\n".join(lines) + "\n").encode("utf-8")


def fetch_metrics(host: str, port: int, auth: Optional[str]) -> Optional[dict]:
    c = KeepAliveClient(host, port, auth=auth, keep_alive=False)
    status, data, _ = c.request("GET", "/api/v1/metrics")
    c.close()
    if status == 200:
        try:
            return json.loads(data.decode("utf-8"))
        except Exception:
            return None
    return None


def fetch_active_files(host: str, port: int, auth: Optional[str]) -> Optional[int]:
    """GET /health and return active_files (None on any failure)."""
    c = KeepAliveClient(host, port, auth=auth, keep_alive=False)
    status, data, _ = c.request("GET", "/health")
    c.close()
    if status != 200:
        return None
    try:
        af = json.loads(data.decode("utf-8")).get("active_files")
        return None if af is None else int(af)
    except Exception:
        return None


def _files_target_monitor(host: str, port: int, auth: Optional[str], target: int,
                          stop_event, stop_info: dict, poll_sec: float = 0.5) -> None:
    """Parent-side poller: flips stop_event once /health active_files >= target.

    Runs in the benchmark driver process only (never shipped to a worker). The
    observed value and the stop reason are recorded in stop_info for the result
    JSON, so an early stop is visible, never silently merged into a deadline stop.
    """
    while not stop_event.is_set():
        af = fetch_active_files(host, port, auth)
        if af is not None and af >= target:
            stop_info["active_files_at_stop"] = af
            stop_info["reason"] = "files_target"
            stop_event.set()
            return
        time.sleep(poll_sec)


# Top-level picklable worker functions for `--multiprocess` (Windows + Linux safe)
def _ingest_worker(params: dict) -> Tuple[List[float], int, int, int, int, dict]:
    cid = params["cid"]
    client = KeepAliveClient(
        params["host"], params["port"], auth=params["auth"], keep_alive=params["keep_alive"]
    )
    lats: List[float] = []
    ok_rows = 0
    ok_pts = 0
    errs = 0
    rejected_items = 0
    recorder = FailureRecorder()
    fields = params["fields"]
    batch_rows = params["batch_rows"]

    for b in range(params["batches"]):
        dev_id = (cid + b * params["clients"]) % params["devices"]
        batch_seq = (cid + b * params["clients"]) // params["devices"]
        start_ts = params["base_ts"] + batch_seq * batch_rows * params["step_ms"]
        payload = build_ilp_batch(
            params["device_prefix"], dev_id, start_ts, params["step_ms"], batch_rows, fields
        )
        status, data, ms = client.request("POST", "/api/v1/write/ilp", payload)
        ok, written_rows, rej_cnt = verify_ilp_response(status, data, batch_rows)
        if ok:
            lats.append(ms)
            ok_rows += written_rows
            ok_pts += written_rows * fields
        else:
            errs += 1
            rejected_items += rej_cnt
            ok_rows += written_rows
            ok_pts += written_rows * fields
            recorder.record("write", status, client.last_exc, data)
    client.close()
    return lats, ok_rows, ok_pts, errs, rejected_items, recorder.info()


def _build_query_sql(name: str, device_prefix: str, dev_id: int, base_ts: int, window_ms: int) -> str:
    end_ts = base_ts + window_ms
    dev = f"{device_prefix}.inv_{dev_id:04d}"
    if name == "LAST":
        return f"SELECT LAST(power_kw) FROM {dev}"
    if name == "ROLLUP_15M_96PT":
        return (
            f"SELECT AVG(power_kw) FROM {dev} "
            f"WHERE time >= {base_ts} AND time <= {end_ts} GROUP BY TIME(15m) FILL(LINEAR)"
        )
    if name == "ROLLUP_1M":
        return (
            f"SELECT AVG(power_kw) FROM {dev} "
            f"WHERE time >= {base_ts} AND time <= {base_ts + 3_600_000} GROUP BY TIME(1m)"
        )
    if name == "ROLLUP_1H":
        return (
            f"SELECT MAX(power_kw) FROM {dev} "
            f"WHERE time >= {base_ts} AND time <= {end_ts} GROUP BY TIME(1h)"
        )
    if name == "COUNTER_DELTA_15M":
        return (
            f"SELECT COUNTER_DELTA(energy_kwh) FROM {dev} "
            f"WHERE time >= {base_ts} AND time <= {end_ts} GROUP BY TIME(15m)"
        )
    if name == "INTEGRAL_1H":
        return (
            f"SELECT INTEGRAL(power_kw) FROM {dev} "
            f"WHERE time >= {base_ts} AND time <= {base_ts + 3_600_000}"
        )
    raise ValueError(f"Unknown query benchmark: {name}")


def _query_worker(params: dict) -> Tuple[List[float], int, dict]:
    wid = params["wid"]
    c = KeepAliveClient(params["host"], params["port"], auth=params["auth"], keep_alive=True)
    lats: List[float] = []
    errs = 0
    recorder = FailureRecorder()
    per_worker = params["per_worker"]
    for i in range(per_worker):
        dev_id = (wid * per_worker + i) % params["devices"]
        sql = _build_query_sql(
            params["query_name"], params["device_prefix"], dev_id, params["base_ts"], params["window_ms"]
        ).encode("utf-8")
        status, data, ms = c.request("POST", "/api/v1/query", sql)
        if status == 200:
            lats.append(ms)
        else:
            errs += 1
            recorder.record("read", status, c.last_exc, data)
    c.close()
    return lats, errs, recorder.info()


def cmd_ingest(args: argparse.Namespace) -> dict:
    total_batches = args.clients * args.batches
    expected_rows = total_batches * args.batch_rows
    worker_args = [
        {
            "cid": c,
            "host": args.host,
            "port": args.port,
            "auth": args.auth,
            "keep_alive": not args.no_keep_alive,
            "clients": args.clients,
            "devices": args.devices,
            "batches": args.batches,
            "batch_rows": args.batch_rows,
            "fields": args.fields,
            "device_prefix": args.device_prefix,
            "base_ts": args.base_ts,
            "step_ms": args.step_ms,
        }
        for c in range(args.clients)
    ]

    pool_cls = (
        concurrent.futures.ProcessPoolExecutor
        if args.multiprocess
        else concurrent.futures.ThreadPoolExecutor
    )

    t0 = time.perf_counter()
    all_lats: List[float] = []
    total_rows = 0
    total_points = 0
    total_errors = 0
    total_rejected = 0
    fail_rec = FailureRecorder()

    with pool_cls(max_workers=args.clients) as pool:
        for lats, rows, pts, errs, rej, finfo in pool.map(_ingest_worker, worker_args):
            all_lats.extend(lats)
            total_rows += rows
            total_points += pts
            total_errors += errs
            total_rejected += rej
            fail_rec.merge_info(finfo)

    elapsed = time.perf_counter() - t0

    if args.flush_after:
        c = KeepAliveClient(args.host, args.port, auth=args.auth, keep_alive=False)
        c.request("POST", "/api/v1/admin/flush")
        c.close()

    metrics = fetch_metrics(args.host, args.port, args.auth)
    fail_info = fail_rec.info()
    result = {
        "mode": "ingest",
        "multiprocess": args.multiprocess,
        "clients": args.clients,
        "devices": args.devices,
        "batch_rows": args.batch_rows,
        "fields": args.fields,
        "total_batches": total_batches,
        "keep_alive": not args.no_keep_alive,
        "elapsed_sec": round(elapsed, 3),
        "expected_rows": expected_rows,
        "verified_written_rows": total_rows,
        "total_points": total_points,
        "errors": total_errors,
        "rejected_items": total_rejected,
        "throughput_pts_per_sec": round(total_points / max(elapsed, 1e-6), 1),
        "throughput_req_per_sec": round(len(all_lats) / max(elapsed, 1e-6), 1),
        "latency": summarize_latencies(all_lats),
        # ingest is write-only: failure_counts below is the write side (all ops
        # recorded here are op="write"); see module docstring.
        "failure_counts": fail_info["failure_counts"]["write"],
        "failures": fail_info["failures"],
        "failures_total": fail_info["failures_total"],
        "failures_truncated": fail_info["failures_truncated"],
        "metrics_after": metrics,
    }
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return result


def cmd_query(args: argparse.Namespace) -> dict:
    query_names = [
        "LAST",
        "ROLLUP_15M_96PT",
        "ROLLUP_1M",
        "ROLLUP_1H",
        "COUNTER_DELTA_15M",
        "INTEGRAL_1H",
    ]
    pool_cls = (
        concurrent.futures.ProcessPoolExecutor
        if args.multiprocess
        else concurrent.futures.ThreadPoolExecutor
    )
    summary = {
        "mode": "query",
        "multiprocess": args.multiprocess,
        "concurrency": args.concurrency,
        "iterations": args.iterations,
        "benchmarks": {},
    }

    per_worker = max(1, args.iterations // args.concurrency)
    for name in query_names:
        worker_args = [
            {
                "wid": w,
                "host": args.host,
                "port": args.port,
                "auth": args.auth,
                "devices": args.devices,
                "per_worker": per_worker,
                "query_name": name,
                "device_prefix": args.device_prefix,
                "base_ts": args.base_ts,
                "window_ms": args.window_ms,
            }
            for w in range(args.concurrency)
        ]

        t0 = time.perf_counter()
        all_lats: List[float] = []
        total_errs = 0
        fail_rec = FailureRecorder()
        with pool_cls(max_workers=args.concurrency) as pool:
            for l, e, finfo in pool.map(_query_worker, worker_args):
                all_lats.extend(l)
                total_errs += e
                fail_rec.merge_info(finfo)
        elapsed = time.perf_counter() - t0
        fail_info = fail_rec.info()
        summary["benchmarks"][name] = {
            "qps": round(len(all_lats) / max(elapsed, 1e-6), 1),
            "errors": total_errs,
            # query is read-only: failure_counts below is the read side; see
            # module docstring.
            "failure_counts": fail_info["failure_counts"]["read"],
            "failures": fail_info["failures"],
            "failures_total": fail_info["failures_total"],
            "failures_truncated": fail_info["failures_truncated"],
            "latency": summarize_latencies(all_lats),
        }

    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return summary


def _mixed_writer_worker(params: dict, out_q) -> None:
    """One mixed-mode write worker (process mode, module-level for spawn).

    Runs until its own deadline, then hands (lats, rows, pts, errs, rej,
    failure_info) back to the parent via the queue. After every batch that
    returns success, publishes the batch's right end (ts + batch_rows*step_ms)
    to the shared write frontier (monotonic non-decreasing).
    """
    client = KeepAliveClient(params["host"], params["port"], auth=params["auth"], keep_alive=True)
    recorder = FailureRecorder()
    frontier = params["frontier"]
    lats: List[float] = []
    rows = 0
    pts = 0
    errs = 0
    rej = 0
    deadline = time.monotonic() + params["duration"]
    stop = params.get("stop_event")
    seq = 0
    wid = params["wid"]
    while time.monotonic() < deadline and not (stop is not None and stop.is_set()):
        dev_id = (wid + seq * params["writers"]) % params["devices"]
        ts = params["base_ts"] + seq * params["batch_rows"] * params["step_ms"]
        payload = build_ilp_batch(
            params["device_prefix"], dev_id, ts, params["step_ms"], params["batch_rows"], params["fields"]
        )
        status, data, ms = client.request("POST", "/api/v1/write/ilp", payload)
        ok, written, rej_cnt = verify_ilp_response(status, data, params["batch_rows"])
        if ok:
            lats.append(ms)
            frontier.publish(ts + params["batch_rows"] * params["step_ms"])
        else:
            errs += 1
            rej += rej_cnt
            recorder.record("write", status, client.last_exc, data)
        rows += written
        pts += written * params["fields"]
        seq += 1
    client.close()
    out_q.put(("write", wid, (lats, rows, pts, errs, rej, recorder.info())))


def _mixed_reader_worker(params: dict, out_q) -> None:
    """One mixed-mode read worker (process mode): alternates LAST / AVG-15m and
    tracks latencies, errors and failure categories per query type. The
    aggregation window follows the write frontier in sliding mode (see module
    docstring). Hands (last_lats, agg_lats, last_errs, agg_errs, last_counts,
    agg_counts, failure_info, win_first, win_last, win_max) back via the queue."""
    client = KeepAliveClient(params["host"], params["port"], auth=params["auth"], keep_alive=True)
    recorder = FailureRecorder()
    frontier = params["frontier"]
    window_mode = params["window_mode"]
    window_ms = params["window_ms"]
    end_ts_pin = params["end_ts_pin"]
    base_ts = params["base_ts"]
    last_lats: List[float] = []
    agg_lats: List[float] = []
    last_errs = 0
    agg_errs = 0
    last_counts = {c: 0 for c in FAILURE_CATEGORIES}
    agg_counts = {c: 0 for c in FAILURE_CATEGORIES}
    win_first: Optional[int] = None
    win_last: Optional[int] = None
    win_max: Optional[int] = None
    deadline = time.monotonic() + params["duration"]
    stop = params.get("stop_event")
    i = 0
    rid = params["rid"]
    while time.monotonic() < deadline and not (stop is not None and stop.is_set()):
        dev_id = (rid + i) % params["devices"]
        is_last = i % 2 == 0
        if is_last:
            sql = f"SELECT LAST(power_kw) FROM {params['device_prefix']}.inv_{dev_id:04d}"
        else:
            end_ts = resolve_agg_window(window_mode, window_ms, end_ts_pin, frontier.current(), base_ts)
            start_ts = max(base_ts, end_ts - window_ms) if window_mode == "sliding" else base_ts
            if win_first is None:
                win_first = end_ts
            win_last = end_ts
            if win_max is None or end_ts > win_max:
                win_max = end_ts
            sql = (
                f"SELECT AVG(power_kw) FROM {params['device_prefix']}.inv_{dev_id:04d} "
                f"WHERE time >= {start_ts} AND time <= {end_ts} GROUP BY TIME(15m)"
            )
        status, data, ms = client.request("POST", "/api/v1/query", sql.encode("utf-8"))
        if status == 200:
            (last_lats if is_last else agg_lats).append(ms)
        else:
            cat = recorder.record("read", status, client.last_exc, data)
            if is_last:
                last_errs += 1
                last_counts[cat] += 1
            else:
                agg_errs += 1
                agg_counts[cat] += 1
        i += 1
    client.close()
    out_q.put(
        ("read", rid, (last_lats, agg_lats, last_errs, agg_errs, last_counts, agg_counts, recorder.info(), win_first, win_last, win_max))
    )


def _aggregate_mixed_results(
    elapsed: float,
    client_mode: str,
    writers: int,
    readers: int,
    write_results: List[tuple],
    read_results: List[tuple],
    terminated: int,
    metrics: Optional[dict],
    base_ts: int,
    window_mode: str,
    window_ms: int,
    frontier_final: int,
) -> dict:
    """Merge write/read worker results into the mixed result dict.

    Both client modes produce the same tuple shapes, so the structure below is
    identical for process and thread modes. Totals stay exact sums of the two
    read query types (count and errors); no missing-worker data is fabricated
    (terminated workers simply contribute nothing and are counted in
    `client_worker_terminated`).
    """
    fail_rec = FailureRecorder()
    write_lats: List[float] = []
    write_rows = 0
    write_pts = 0
    write_errs = 0
    write_rejected = 0
    for lats, rows, pts, errs, rej, finfo in write_results:
        write_lats.extend(lats)
        write_rows += rows
        write_pts += pts
        write_errs += errs
        write_rejected += rej
        fail_rec.merge_info(finfo)
    last_lats: List[float] = []
    agg_lats: List[float] = []
    last_errs = 0
    agg_errs = 0
    last_counts = {c: 0 for c in FAILURE_CATEGORIES}
    agg_counts = {c: 0 for c in FAILURE_CATEGORIES}
    win_firsts: List[int] = []
    win_lasts: List[int] = []
    win_maxes: List[int] = []
    for ll, al, le, ae, lc, ac, finfo, wf, wl, wm in read_results:
        last_lats.extend(ll)
        agg_lats.extend(al)
        last_errs += le
        agg_errs += ae
        for cat in FAILURE_CATEGORIES:
            last_counts[cat] += lc.get(cat, 0)
            agg_counts[cat] += ac.get(cat, 0)
        fail_rec.merge_info(finfo)
        if wf is not None:
            win_firsts.append(wf)
        if wl is not None:
            win_lasts.append(wl)
        if wm is not None:
            win_maxes.append(wm)
    all_read_lats = last_lats + agg_lats
    fail_info = fail_rec.info()

    # Write frontier: the parent's frontier object holds the merged monotonic
    # max right-end published by any successful batch (passed in as frontier_final).
    rate = (frontier_final - base_ts) / 1000.0 / max(elapsed, 1e-6) if elapsed > 0 else 0.0
    query_window: dict = {
        "mode": window_mode,
        "span_ms": window_ms,
        "end_ts_first": min(win_firsts) if win_firsts else None,
        "end_ts_last": max(win_lasts) if win_lasts else None,
        "end_ts_max": max(win_maxes) if win_maxes else None,
    }
    if window_mode == "fixed":
        query_window["exhausted_after_sec"] = round((window_ms / 1000.0) / rate, 2) if rate > 0 else None

    return {
        "mode": "mixed",
        "client_mode": client_mode,
        "writers": writers,
        "readers": readers,
        "client_worker_terminated": terminated,
        "duration_sec": round(elapsed, 3),
        "write": {
            "verified_written_rows": write_rows,
            "total_points": write_pts,
            "throughput_pts_per_sec": round(write_pts / max(elapsed, 1e-6), 1),
            "errors": write_errs,
            "rejected_items": write_rejected,
            "failure_counts": fail_info["failure_counts"]["write"],
            "latency": summarize_latencies(write_lats),
            "frontier_ts_ms": frontier_final,
            "data_time_rate_x": round(rate, 2),
        },
        "read": {
            "qps": round(len(all_read_lats) / max(elapsed, 1e-6), 1),
            "errors": last_errs + agg_errs,
            "failure_counts": fail_info["failure_counts"]["read"],
            "latency": summarize_latencies(all_read_lats),
            "query_window": query_window,
            "last": {
                "count": len(last_lats),
                "qps": round(len(last_lats) / max(elapsed, 1e-6), 1),
                "errors": last_errs,
                "failure_counts": dict(last_counts),
                "latency": summarize_latencies(last_lats),
            },
            "agg": {
                "count": len(agg_lats),
                "qps": round(len(agg_lats) / max(elapsed, 1e-6), 1),
                "errors": agg_errs,
                "failure_counts": dict(agg_counts),
                "latency": summarize_latencies(agg_lats),
            },
        },
        "failures": fail_info["failures"],
        "failures_total": fail_info["failures_total"],
        "failures_truncated": fail_info["failures_truncated"],
        "metrics_after": metrics,
    }


# Process-mode workers may legitimately need up to two 15s timeouts to finish
# their last in-flight request after the deadline before the parent terminates.
MIXED_JOIN_GRACE_SEC = 35.0


def _run_mixed_threads(args: argparse.Namespace, external_stop=None) -> tuple:
    """Legacy single-process client: writer/reader threads sharing the GIL.

    Workers accumulate locally (same tuple shapes as the process workers) and
    publish under a lock at exit. The write frontier is a lock-guarded shared
    int; aggregation queries follow it in sliding mode. `external_stop` (an
    Event with .is_set()) lets the caller stop the phase early (files-target).
    """
    stop_event = external_stop if external_stop is not None else threading.Event()
    results = {"write": [], "read": []}
    lock = threading.Lock()
    frontier = ThreadFrontier(args.base_ts)
    window_mode = args.query_window_mode
    window_ms = args.query_window_ms
    end_ts_pin = args.query_end_ts

    def writer_fn(wid: int) -> None:
        c = KeepAliveClient(args.host, args.port, auth=args.auth, keep_alive=True)
        recorder = FailureRecorder()
        lats: List[float] = []
        rows = 0
        pts = 0
        errs = 0
        rej = 0
        seq = 0
        while not stop_event.is_set():
            dev_id = (wid + seq * args.writers) % args.devices
            ts = args.base_ts + seq * args.batch_rows * args.step_ms
            payload = build_ilp_batch(
                args.device_prefix, dev_id, ts, args.step_ms, args.batch_rows, args.fields
            )
            status, data, ms = c.request("POST", "/api/v1/write/ilp", payload)
            ok, written, rej_cnt = verify_ilp_response(status, data, args.batch_rows)
            if ok:
                lats.append(ms)
                frontier.publish(ts + args.batch_rows * args.step_ms)
            else:
                errs += 1
                rej += rej_cnt
                recorder.record("write", status, c.last_exc, data)
            rows += written
            pts += written * args.fields
            seq += 1
        c.close()
        with lock:
            results["write"].append((lats, rows, pts, errs, rej, recorder.info()))

    def reader_fn(rid: int) -> None:
        c = KeepAliveClient(args.host, args.port, auth=args.auth, keep_alive=True)
        recorder = FailureRecorder()
        last_lats: List[float] = []
        agg_lats: List[float] = []
        last_errs = 0
        agg_errs = 0
        last_counts = {c_: 0 for c_ in FAILURE_CATEGORIES}
        agg_counts = {c_: 0 for c_ in FAILURE_CATEGORIES}
        win_first: Optional[int] = None
        win_last: Optional[int] = None
        win_max: Optional[int] = None
        i = 0
        while not stop_event.is_set():
            dev_id = (rid + i) % args.devices
            is_last = i % 2 == 0
            if is_last:
                sql = f"SELECT LAST(power_kw) FROM {args.device_prefix}.inv_{dev_id:04d}"
            else:
                end_ts = resolve_agg_window(window_mode, window_ms, end_ts_pin, frontier.current(), args.base_ts)
                start_ts = max(args.base_ts, end_ts - window_ms) if window_mode == "sliding" else args.base_ts
                if win_first is None:
                    win_first = end_ts
                win_last = end_ts
                if win_max is None or end_ts > win_max:
                    win_max = end_ts
                sql = (
                    f"SELECT AVG(power_kw) FROM {args.device_prefix}.inv_{dev_id:04d} "
                    f"WHERE time >= {start_ts} AND time <= {end_ts} GROUP BY TIME(15m)"
                )
            status, data, ms = c.request("POST", "/api/v1/query", sql.encode("utf-8"))
            if status == 200:
                (last_lats if is_last else agg_lats).append(ms)
            else:
                cat = recorder.record("read", status, c.last_exc, data)
                if is_last:
                    last_errs += 1
                    last_counts[cat] += 1
                else:
                    agg_errs += 1
                    agg_counts[cat] += 1
            i += 1
        c.close()
        with lock:
            results["read"].append(
                (last_lats, agg_lats, last_errs, agg_errs, last_counts, agg_counts, recorder.info(), win_first, win_last, win_max)
            )

    threads: List[threading.Thread] = []
    for w in range(args.writers):
        t = threading.Thread(target=writer_fn, args=(w,))
        t.start()
        threads.append(t)
    for r in range(args.readers):
        t = threading.Thread(target=reader_fn, args=(r,))
        t.start()
        threads.append(t)

    # Wait out the duration OR an early external stop (files-target), whichever
    # comes first; then always set the event so workers and the monitor exit.
    t_end = time.monotonic() + args.duration
    while time.monotonic() < t_end and not stop_event.is_set():
        time.sleep(0.05)
    stop_event.set()
    for t in threads:
        t.join()
    return results["write"], results["read"], 0, frontier.current()


def _run_mixed_process(args: argparse.Namespace, external_stop=None) -> tuple:
    """Process-mode client: one OS process per write/read worker (spawn-safe).

    Each worker stops at its own deadline (or when `external_stop` -- a
    multiprocessing.Event -- is set, e.g. by the files-target monitor); the
    parent joins with a timeout and terminates stragglers (counted and
    reported, not silently normalized). A collector thread drains the result
    queue concurrently with the joins so large result payloads cannot deadlock
    a worker on a full pipe buffer.
    """
    out_q = multiprocessing.Queue()
    frontier = ProcessFrontier(args.base_ts)
    procs: List[multiprocessing.Process] = []
    for wid in range(args.writers):
        params = {
            "wid": wid,
            "host": args.host,
            "port": args.port,
            "auth": args.auth,
            "writers": args.writers,
            "devices": args.devices,
            "base_ts": args.base_ts,
            "step_ms": args.step_ms,
            "batch_rows": args.batch_rows,
            "fields": args.fields,
            "device_prefix": args.device_prefix,
            "duration": args.duration,
            "frontier": frontier,
            "stop_event": external_stop,
        }
        procs.append(multiprocessing.Process(target=_mixed_writer_worker, args=(params, out_q)))
    for rid in range(args.readers):
        params = {
            "rid": rid,
            "host": args.host,
            "port": args.port,
            "auth": args.auth,
            "devices": args.devices,
            "base_ts": args.base_ts,
            "device_prefix": args.device_prefix,
            "duration": args.duration,
            "frontier": frontier,
            "window_mode": args.query_window_mode,
            "window_ms": args.query_window_ms,
            "end_ts_pin": args.query_end_ts,
            "stop_event": external_stop,
        }
        procs.append(multiprocessing.Process(target=_mixed_reader_worker, args=(params, out_q)))

    collected: List[tuple] = []
    collector_stop = threading.Event()

    def _collect() -> None:
        while not collector_stop.is_set():
            try:
                collected.append(out_q.get(timeout=0.2))
            except queue.Empty:
                continue
            except (OSError, ValueError):
                break

    collector = threading.Thread(target=_collect, daemon=True)
    collector.start()

    for p in procs:
        p.start()

    join_deadline = time.monotonic() + args.duration + MIXED_JOIN_GRACE_SEC
    terminated = 0
    for p in procs:
        p.join(timeout=max(1.0, join_deadline - time.monotonic()))
        if p.is_alive():
            p.terminate()
            p.join(timeout=3)
            terminated += 1

    collector_stop.set()
    collector.join(timeout=2)
    while True:  # final drain for anything still buffered
        try:
            collected.append(out_q.get_nowait())
        except queue.Empty:
            break
        except (OSError, ValueError):
            break
    out_q.close()

    write_results = [res for kind, _wid, res in collected if kind == "write"]
    read_results = [res for kind, _rid, res in collected if kind == "read"]
    return write_results, read_results, terminated, frontier.current()


def cmd_mixed(args: argparse.Namespace) -> dict:
    # Warm up devices so initial reads find registered schemas. Read-only
    # phases (writers == 0) or --no-warmup must not write anything.
    if args.writers > 0 and not args.no_warmup:
        warm = KeepAliveClient(args.host, args.port, auth=args.auth, keep_alive=True)
        for d in range(args.devices):
            p = build_ilp_batch(args.device_prefix, d, args.base_ts, args.step_ms, 5, args.fields)
            warm.request("POST", "/api/v1/write/ilp", p)
        warm.close()

    # E5 files-tier scenario: --files-target N stops the phase early once
    # /health reports active_files >= N. The monitor runs in this parent
    # process and flips a shared Event; workers keep their deadline as the
    # upper bound. The stop reason and observed value land in the result JSON.
    stop_event = None
    stop_info: dict = {"reason": "deadline", "active_files_at_stop": None, "target": None}
    if getattr(args, "files_target", 0) and args.files_target > 0:
        stop_info["target"] = args.files_target
        stop_event = multiprocessing.Event() if args.client_mode == "process" else threading.Event()
        monitor = threading.Thread(
            target=_files_target_monitor,
            args=(args.host, args.port, args.auth, args.files_target, stop_event, stop_info),
            daemon=True,
        )
        monitor.start()

    t0 = time.perf_counter()
    if args.client_mode == "process":
        write_results, read_results, terminated, frontier_final = _run_mixed_process(args, stop_event)
    else:
        write_results, read_results, terminated, frontier_final = _run_mixed_threads(args, stop_event)
    elapsed = time.perf_counter() - t0
    if stop_event is not None:
        stop_event.set()  # release the monitor even if it never hit the target

    metrics = fetch_metrics(args.host, args.port, args.auth)
    result = _aggregate_mixed_results(
        elapsed, args.client_mode, args.writers, args.readers,
        write_results, read_results, terminated, metrics,
        args.base_ts, args.query_window_mode, args.query_window_ms, frontier_final,
    )
    result["files_target"] = stop_info["target"]
    result["stop_reason"] = stop_info["reason"]
    result["active_files_at_stop"] = stop_info["active_files_at_stop"]
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return result


def cmd_soak_http(args: argparse.Namespace) -> dict:
    stop_event = threading.Event()
    total_rows = 0
    total_pts = 0
    total_errs = 0
    total_rejected = 0
    lock = threading.Lock()
    fail_rec = FailureRecorder()

    def writer_fn(wid: int) -> None:
        nonlocal total_rows, total_pts, total_errs, total_rejected
        c = KeepAliveClient(args.host, args.port, auth=args.auth, keep_alive=True)
        local_fail = FailureRecorder()
        seq = 0
        while not stop_event.is_set():
            dev_id = (wid + seq * args.clients) % args.devices
            ts = args.base_ts + seq * args.batch_rows * args.step_ms
            payload = build_ilp_batch(
                args.device_prefix, dev_id, ts, args.step_ms, args.batch_rows, args.fields
            )
            status, data, _ = c.request("POST", "/api/v1/write/ilp", payload)
            ok, written, rej = verify_ilp_response(status, data, args.batch_rows)
            if not ok:
                local_fail.record("write", status, c.last_exc, data)
            with lock:
                total_rows += written
                total_pts += written * args.fields
                if not ok:
                    total_errs += 1
                    total_rejected += rej
            seq += 1
        c.close()
        with lock:
            fail_rec.merge_info(local_fail.info())

    threads = [threading.Thread(target=writer_fn, args=(w,)) for w in range(args.clients)]
    t0 = time.perf_counter()
    for t in threads:
        t.start()

    samples = []
    while time.perf_counter() - t0 < args.duration:
        time.sleep(args.sample_interval)
        m = fetch_metrics(args.host, args.port, args.auth)
        with lock:
            pts_snap = total_pts
            err_snap = total_errs
            rej_snap = total_rejected
        samples.append(
            {
                "elapsed_sec": round(time.perf_counter() - t0, 1),
                "total_points": pts_snap,
                "errors": err_snap,
                "rejected_items": rej_snap,
                "heap_allocated_mb": round(m["heap_allocated_bytes"] / (1024 * 1024), 2) if m else None,
                "heap_peak_mb": round(m["heap_peak_bytes"] / (1024 * 1024), 2) if m else None,
                "pool_used_mb": round(m["total_used_bytes"] / (1024 * 1024), 2) if m else None,
                "active_files": m["active_files"] if m else None,
                "disk_mode": m["disk"]["mode"] if m else None,
                "watermark": m["watermark_level"] if m else None,
            }
        )

    stop_event.set()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - t0

    fail_info = fail_rec.info()
    result = {
        "mode": "soak-http",
        "duration_sec": round(elapsed, 2),
        "clients": args.clients,
        "devices": args.devices,
        "verified_written_rows": total_rows,
        "total_points": total_pts,
        "errors": total_errs,
        "rejected_items": total_rejected,
        # soak-http is write-only: failure_counts below is the write side; see
        # module docstring.
        "failure_counts": fail_info["failure_counts"]["write"],
        "failures": fail_info["failures"],
        "failures_total": fail_info["failures_total"],
        "failures_truncated": fail_info["failures_truncated"],
        "avg_throughput_pts_per_sec": round(total_pts / max(elapsed, 1e-6), 1),
        "samples": samples,
    }
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="RexDB HTTP/ILP Performance & Soak Benchmark Driver")
    sub = parser.add_subparsers(dest="cmd", required=True)

    def add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--host", default="127.0.0.1")
        p.add_argument("--port", type=int, default=6655)
        p.add_argument("--auth", default=None, help="Optional Basic auth as 'user:pass'")
        p.add_argument("--device-prefix", default="root.perf")
        p.add_argument("--devices", type=int, default=100)
        p.add_argument("--base-ts", type=int, default=DEFAULT_BASE_TS_MS)
        p.add_argument("--step-ms", type=int, default=5_000)
        p.add_argument("--json-out", default=None, help="Optional path to save JSON result")

    p_ing = sub.add_parser("ingest", help="Concurrent ILP batch write throughput & latency")
    add_common(p_ing)
    p_ing.add_argument("--clients", type=int, default=8)
    p_ing.add_argument("--batch-rows", type=int, default=200)
    p_ing.add_argument("--batches", type=int, default=500, help="Batches per client")
    p_ing.add_argument("--fields", type=int, default=6)
    p_ing.add_argument("--no-keep-alive", action="store_true")
    p_ing.add_argument("--flush-after", action="store_true")
    p_ing.add_argument("--multiprocess", action="store_true", help="Use multiple OS processes to bypass Python GIL")

    p_qry = sub.add_parser("query", help="Energy query latency benchmark")
    add_common(p_qry)
    p_qry.add_argument("--concurrency", type=int, default=8)
    p_qry.add_argument("--iterations", type=int, default=800)
    p_qry.add_argument("--window-ms", type=int, default=86_400_000, help="Query window (default 24h)")
    p_qry.add_argument("--multiprocess", action="store_true", help="Use multiple OS processes to bypass Python GIL")

    p_mix = sub.add_parser("mixed", help="Concurrent mixed read/write benchmark")
    add_common(p_mix)
    p_mix.add_argument("--writers", type=int, default=6)
    p_mix.add_argument("--readers", type=int, default=4)
    p_mix.add_argument("--batch-rows", type=int, default=100)
    p_mix.add_argument("--fields", type=int, default=6)
    p_mix.add_argument("--duration", type=int, default=120)
    p_mix.add_argument(
        "--client-mode",
        choices=["process", "thread"],
        default="process",
        help="Client architecture: process = one OS process per worker (spawn-safe, "
             "each worker stops at its own deadline); thread = legacy single-process "
             "GIL-shared client (kept to quantify client-side amplification)",
    )
    p_mix.add_argument(
        "--query-window-mode",
        choices=["sliding", "fixed"],
        default="sliding",
        help="Aggregation query window: sliding = right end follows the write "
             "frontier (latest confirmed data); fixed = legacy [base_ts, base_ts + "
             "--query-window-ms] (comparison only)",
    )
    p_mix.add_argument(
        "--query-window-ms",
        type=int,
        default=86_400_000,
        help="Aggregation window span in ms (default 24h = 96 x 15-minute buckets)",
    )
    p_mix.add_argument(
        "--query-end-ts",
        type=int,
        default=None,
        help="Pin the aggregation window's right end to this epoch ms (sliding mode; "
             "e.g. the write phase's write.frontier_ts_ms for a read-only phase)",
    )
    p_mix.add_argument(
        "--no-warmup",
        action="store_true",
        help="Skip device warmup writes (implied when --writers 0; read-only phases "
             "against an existing data dir must not write)",
    )
    p_mix.add_argument(
        "--files-target",
        type=int,
        default=0,
        help="Stop the phase early once GET /health reports active_files >= N "
             "(0 = run to --duration; E5 files-tier scenario, result JSON records "
             "stop_reason/active_files_at_stop)",
    )

    p_soak = sub.add_parser("soak-http", help="Sustained HTTP soak with periodic metrics sampling")
    add_common(p_soak)
    p_soak.add_argument("--clients", type=int, default=4)
    p_soak.add_argument("--batch-rows", type=int, default=100)
    p_soak.add_argument("--fields", type=int, default=6)
    p_soak.add_argument("--duration", type=int, default=180)
    p_soak.add_argument("--sample-interval", type=int, default=5)

    args = parser.parse_args()
    if args.cmd == "ingest":
        res = cmd_ingest(args)
    elif args.cmd == "query":
        res = cmd_query(args)
    elif args.cmd == "mixed":
        res = cmd_mixed(args)
    else:
        res = cmd_soak_http(args)

    if args.json_out:
        os.makedirs(os.path.dirname(os.path.abspath(args.json_out)), exist_ok=True)
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(res, f, indent=2, ensure_ascii=False)


if __name__ == "__main__":
    main()
