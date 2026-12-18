#!/usr/bin/env python3
"""
RexDB Performance & Soak Benchmark Driver (Zero External Dependencies, Python 3.8+)

Supports 4 benchmark modes over HTTP/1.1 (with Keep-Alive connection reuse):
  1. ingest    : Multi-client concurrent ILP batch ingestion throughput & latency (P50/P95/P99)
                 with strict `written_points == expected_rows` and `rejected == []` verification.
  2. query     : Energy query latency benchmark (LAST, 1m/5m/15m/1h Rollup, COUNTER_DELTA, INTEGRAL).
                 Supports `--multiprocess` to bypass Python GIL for true server-side latency/QPS.
  3. mixed     : Concurrent read/write mixed workload with strict response-body verification.
  4. soak-http : Sustained HTTP ingestion + periodic `/api/v1/metrics` sampling.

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
import os
import socket
import threading
import time
from typing import Dict, List, Optional, Tuple


# Default aligned base timestamp: 2025-12-16 00:00:00 UTC+8
DEFAULT_BASE_TS_MS = 1_765_843_200_000 - 8 * 3_600_000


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
    """Reusable HTTP/1.1 Keep-Alive client with automatic transparent reconnect."""

    def __init__(self, host: str, port: int, auth: Optional[str] = None, keep_alive: bool = True, timeout: float = 15.0):
        self.host = host
        self.port = port
        self.keep_alive = keep_alive
        self.timeout = timeout
        self.base_headers = make_auth_header(auth)
        self.base_headers["Connection"] = "keep-alive" if keep_alive else "close"
        self.conn: Optional[http.client.HTTPConnection] = None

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


# Top-level picklable worker functions for `--multiprocess` (Windows + Linux safe)
def _ingest_worker(params: dict) -> Tuple[List[float], int, int, int, int]:
    cid = params["cid"]
    client = KeepAliveClient(
        params["host"], params["port"], auth=params["auth"], keep_alive=params["keep_alive"]
    )
    lats: List[float] = []
    ok_rows = 0
    ok_pts = 0
    errs = 0
    rejected_items = 0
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
    client.close()
    return lats, ok_rows, ok_pts, errs, rejected_items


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


def _query_worker(params: dict) -> Tuple[List[float], int]:
    wid = params["wid"]
    c = KeepAliveClient(params["host"], params["port"], auth=params["auth"], keep_alive=True)
    lats: List[float] = []
    errs = 0
    per_worker = params["per_worker"]
    for i in range(per_worker):
        dev_id = (wid * per_worker + i) % params["devices"]
        sql = _build_query_sql(
            params["query_name"], params["device_prefix"], dev_id, params["base_ts"], params["window_ms"]
        ).encode("utf-8")
        status, _, ms = c.request("POST", "/api/v1/query", sql)
        if status == 200:
            lats.append(ms)
        else:
            errs += 1
    c.close()
    return lats, errs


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

    with pool_cls(max_workers=args.clients) as pool:
        for lats, rows, pts, errs, rej in pool.map(_ingest_worker, worker_args):
            all_lats.extend(lats)
            total_rows += rows
            total_points += pts
            total_errors += errs
            total_rejected += rej

    elapsed = time.perf_counter() - t0

    if args.flush_after:
        c = KeepAliveClient(args.host, args.port, auth=args.auth, keep_alive=False)
        c.request("POST", "/api/v1/admin/flush")
        c.close()

    metrics = fetch_metrics(args.host, args.port, args.auth)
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
        with pool_cls(max_workers=args.concurrency) as pool:
            for l, e in pool.map(_query_worker, worker_args):
                all_lats.extend(l)
                total_errs += e
        elapsed = time.perf_counter() - t0
        summary["benchmarks"][name] = {
            "qps": round(len(all_lats) / max(elapsed, 1e-6), 1),
            "errors": total_errs,
            "latency": summarize_latencies(all_lats),
        }

    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return summary


def cmd_mixed(args: argparse.Namespace) -> dict:
    stop_event = threading.Event()
    write_lats: List[float] = []
    read_lats: List[float] = []
    write_rows = 0
    write_pts = 0
    write_errs = 0
    write_rejected = 0
    read_errs = 0
    lock = threading.Lock()

    def writer_fn(wid: int) -> None:
        nonlocal write_rows, write_pts, write_errs, write_rejected
        c = KeepAliveClient(args.host, args.port, auth=args.auth, keep_alive=True)
        local_lats: List[float] = []
        local_rows = 0
        local_pts = 0
        local_errs = 0
        local_rej = 0
        seq = 0
        while not stop_event.is_set():
            dev_id = (wid + seq * args.writers) % args.devices
            ts = args.base_ts + seq * args.batch_rows * args.step_ms
            payload = build_ilp_batch(
                args.device_prefix, dev_id, ts, args.step_ms, args.batch_rows, args.fields
            )
            status, data, ms = c.request("POST", "/api/v1/write/ilp", payload)
            ok, written, rej = verify_ilp_response(status, data, args.batch_rows)
            if ok:
                local_lats.append(ms)
            else:
                local_errs += 1
                local_rej += rej
            local_rows += written
            local_pts += written * args.fields
            seq += 1
        c.close()
        with lock:
            write_lats.extend(local_lats)
            write_rows += local_rows
            write_pts += local_pts
            write_errs += local_errs
            write_rejected += local_rej

    def reader_fn(rid: int) -> None:
        nonlocal read_errs
        c = KeepAliveClient(args.host, args.port, auth=args.auth, keep_alive=True)
        local_lats: List[float] = []
        local_errs = 0
        i = 0
        end_ts = args.base_ts + 86_400_000
        while not stop_event.is_set():
            dev_id = (rid + i) % args.devices
            if i % 2 == 0:
                sql = f"SELECT LAST(power_kw) FROM {args.device_prefix}.inv_{dev_id:04d}"
            else:
                sql = (
                    f"SELECT AVG(power_kw) FROM {args.device_prefix}.inv_{dev_id:04d} "
                    f"WHERE time >= {args.base_ts} AND time <= {end_ts} GROUP BY TIME(15m)"
                )
            status, _, ms = c.request("POST", "/api/v1/query", sql.encode("utf-8"))
            if status == 200:
                local_lats.append(ms)
            else:
                local_errs += 1
            i += 1
        c.close()
        with lock:
            read_lats.extend(local_lats)
            read_errs += local_errs

    # Warm up devices so initial reads find registered schemas
    warm = KeepAliveClient(args.host, args.port, auth=args.auth, keep_alive=True)
    for d in range(args.devices):
        p = build_ilp_batch(args.device_prefix, d, args.base_ts, args.step_ms, 5, args.fields)
        warm.request("POST", "/api/v1/write/ilp", p)
    warm.close()

    threads: List[threading.Thread] = []
    t0 = time.perf_counter()
    for w in range(args.writers):
        t = threading.Thread(target=writer_fn, args=(w,))
        t.start()
        threads.append(t)
    for r in range(args.readers):
        t = threading.Thread(target=reader_fn, args=(r,))
        t.start()
        threads.append(t)

    time.sleep(args.duration)
    stop_event.set()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - t0

    metrics = fetch_metrics(args.host, args.port, args.auth)
    result = {
        "mode": "mixed",
        "writers": args.writers,
        "readers": args.readers,
        "duration_sec": round(elapsed, 3),
        "write": {
            "verified_written_rows": write_rows,
            "total_points": write_pts,
            "throughput_pts_per_sec": round(write_pts / max(elapsed, 1e-6), 1),
            "errors": write_errs,
            "rejected_items": write_rejected,
            "latency": summarize_latencies(write_lats),
        },
        "read": {
            "qps": round(len(read_lats) / max(elapsed, 1e-6), 1),
            "errors": read_errs,
            "latency": summarize_latencies(read_lats),
        },
        "metrics_after": metrics,
    }
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return result


def cmd_soak_http(args: argparse.Namespace) -> dict:
    stop_event = threading.Event()
    total_rows = 0
    total_pts = 0
    total_errs = 0
    total_rejected = 0
    lock = threading.Lock()

    def writer_fn(wid: int) -> None:
        nonlocal total_rows, total_pts, total_errs, total_rejected
        c = KeepAliveClient(args.host, args.port, auth=args.auth, keep_alive=True)
        seq = 0
        while not stop_event.is_set():
            dev_id = (wid + seq * args.clients) % args.devices
            ts = args.base_ts + seq * args.batch_rows * args.step_ms
            payload = build_ilp_batch(
                args.device_prefix, dev_id, ts, args.step_ms, args.batch_rows, args.fields
            )
            status, data, _ = c.request("POST", "/api/v1/write/ilp", payload)
            ok, written, rej = verify_ilp_response(status, data, args.batch_rows)
            with lock:
                total_rows += written
                total_pts += written * args.fields
                if not ok:
                    total_errs += 1
                    total_rejected += rej
            seq += 1
        c.close()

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

    result = {
        "mode": "soak-http",
        "duration_sec": round(elapsed, 2),
        "clients": args.clients,
        "devices": args.devices,
        "verified_written_rows": total_rows,
        "total_points": total_pts,
        "errors": total_errs,
        "rejected_items": total_rejected,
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
