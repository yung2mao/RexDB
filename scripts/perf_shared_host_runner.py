#!/usr/bin/env python3
"""
RexDB Shared-Host Denoised Benchmark Runner (Zero External Dependencies, Python 3.6+)

Implements 4 noise-isolation controls for fair, reproducible benchmarking on shared servers:
  1. Physical CPU pinning (`taskset -c`) for server & client on disjoint cores (+ auto-pin option)
     and optional `nice -n -5 ionice -c 2 -n 0` server priority boost.
  2. Dual-media interleaved comparison (`/dev/shm` RAM tmpfs vs real disk mount) to separate pure
     engine/HTTP latency from shared-disk fsync I/O noise, plus A/B binary comparison mode.
  3. Load-gated execution (`/proc/loadavg` check before each round) + background `vmstat 1`
     (with `/proc/stat` fallback) dirty-sample detection (`wa > 15%` or loadavg spike).
  4. Fresh data directory + fixed warmup per round + Median & IQR (Q3 - Q1) aggregation into
     both `summary.json` and `summary.md`.
"""

import argparse
import http.client
import json
import math
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from typing import Dict, List, Optional, Tuple


def read_ncpu() -> int:
    return os.cpu_count() or 1


def read_loadavg_1m() -> float:
    try:
        return os.getloadavg()[0]
    except (AttributeError, OSError):
        try:
            with open("/proc/loadavg", "r", encoding="utf-8") as f:
                return float(f.read().split()[0])
        except Exception:
            return 0.0


def read_proc_vm_mb(pid: int) -> Tuple[Optional[float], Optional[float]]:
    """Returns (VmHWM_MiB, VmRSS_MiB) from /proc/<pid>/status on Linux."""
    hwm_kb = None
    rss_kb = None
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    hwm_kb = int(line.split()[1])
                elif line.startswith("VmRSS:"):
                    rss_kb = int(line.split()[1])
    except Exception:
        return None, None
    return (
        round(hwm_kb / 1024.0, 2) if hwm_kb is not None else None,
        round(rss_kb / 1024.0, 2) if rss_kb is not None else None,
    )


def auto_select_cpus(server_count: int = 4, client_count: int = 4) -> Tuple[str, str]:
    """Samples /proc/stat for 1.5s and selects the most idle disjoint CPU lists."""
    def snap() -> Dict[int, Tuple[int, int]]:
        out: Dict[int, Tuple[int, int]] = {}
        with open("/proc/stat", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("cpu") and not line.startswith("cpu "):
                    parts = line.split()
                    cid = int(parts[0][3:])
                    vals = [int(x) for x in parts[1:9]]
                    idle = vals[3] + (vals[4] if len(vals) > 4 else 0)
                    total = sum(vals)
                    out[cid] = (idle, total)
        return out

    try:
        s1 = snap()
        time.sleep(1.5)
        s2 = snap()
        ranked = []
        for cid, (i2, t2) in s2.items():
            i1, t1 = s1.get(cid, (i2, t2))
            dt = max(1, t2 - t1)
            idle_ratio = (i2 - i1) / dt
            ranked.append((idle_ratio, cid))
        ranked.sort(key=lambda x: (-x[0], x[1]))
        ncpu = len(ranked)
        s_cnt = max(1, min(server_count, ncpu // 2))
        c_cnt = max(1, min(client_count, ncpu - s_cnt))
        s_cpus = sorted(cid for _, cid in ranked[:s_cnt])
        c_cpus = sorted(cid for _, cid in ranked[s_cnt : s_cnt + c_cnt])
        return ",".join(str(c) for c in s_cpus), ",".join(str(c) for c in c_cpus)
    except Exception:
        ncpu = read_ncpu()
        half = max(1, ncpu // 2)
        return f"0-{half - 1}", f"{half}-{max(half, ncpu - 1)}"


def percentile(vals: List[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    if len(s) == 1:
        return s[0]
    idx = (len(s) - 1) * p
    lo = int(math.floor(idx))
    hi = int(math.ceil(idx))
    if lo == hi:
        return s[lo]
    return s[lo] + (s[hi] - s[lo]) * (idx - lo)


def median_iqr(vals: List[float]) -> Dict[str, float]:
    if not vals:
        return {"n": 0, "median": 0.0, "iqr": 0.0, "min": 0.0, "max": 0.0}
    s = sorted(vals)
    med = percentile(s, 0.50)
    q1 = percentile(s, 0.25)
    q3 = percentile(s, 0.75)
    return {
        "n": len(s),
        "median": round(med, 3),
        "iqr": round(q3 - q1, 3),
        "min": round(s[0], 3),
        "max": round(s[-1], 3),
    }


class NoiseMonitor:
    """Background host noise sampler via `vmstat 1` with automatic `/proc/stat` fallback."""

    def __init__(self) -> None:
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._proc: Optional[subprocess.Popen] = None
        self.samples_wa: List[float] = []
        self.samples_r: List[int] = []
        self.source = "none"

    def start(self) -> None:
        if shutil.which("vmstat"):
            self.source = "vmstat"
            self._thread = threading.Thread(target=self._run_vmstat, daemon=True)
        else:
            self.source = "proc_stat"
            self._thread = threading.Thread(target=self._run_proc_stat, daemon=True)
        self._thread.start()

    def _run_vmstat(self) -> None:
        try:
            self._proc = subprocess.Popen(
                ["vmstat", "1"],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                universal_newlines=True,
            )
            assert self._proc.stdout is not None
            data_lines = 0
            for raw in self._proc.stdout:
                if self._stop.is_set():
                    break
                parts = raw.strip().split()
                if len(parts) < 16 or not parts[0].isdigit():
                    continue
                data_lines += 1
                # Skip the first vmstat line (cumulative average since boot)
                if data_lines == 1:
                    continue
                try:
                    r_val = int(parts[0])
                    wa_val = float(parts[15])
                    self.samples_r.append(r_val)
                    self.samples_wa.append(wa_val)
                except ValueError:
                    pass
        except Exception:
            pass

    def _run_proc_stat(self) -> None:
        def read_cpu() -> Optional[Tuple[int, int]]:
            try:
                with open("/proc/stat", "r", encoding="utf-8") as f:
                    parts = f.readline().split()
                    vals = [int(x) for x in parts[1:9]]
                    return vals[4], sum(vals)
            except Exception:
                return None

        prev = read_cpu()
        while not self._stop.is_set():
            time.sleep(1.0)
            cur = read_cpu()
            if prev and cur:
                d_wa = cur[0] - prev[0]
                d_tot = max(1, cur[1] - prev[1])
                self.samples_wa.append(round(100.0 * d_wa / d_tot, 2))
            prev = cur
            try:
                with open("/proc/loadavg", "r", encoding="utf-8") as f:
                    running = int(f.read().split()[3].split("/")[0])
                    self.samples_r.append(running)
            except Exception:
                pass

    def stop(self) -> Dict[str, object]:
        self._stop.set()
        if self._proc is not None:
            try:
                self._proc.terminate()
                self._proc.wait(timeout=2)
            except Exception:
                try:
                    self._proc.kill()
                except Exception:
                    pass
        if self._thread is not None:
            self._thread.join(timeout=3)
        return {
            "source": self.source,
            "sample_count": len(self.samples_wa),
            "wa_max_pct": round(max(self.samples_wa), 2) if self.samples_wa else 0.0,
            "wa_p95_pct": round(percentile(self.samples_wa, 0.95), 2) if self.samples_wa else 0.0,
            "wa_avg_pct": round(sum(self.samples_wa) / len(self.samples_wa), 2) if self.samples_wa else 0.0,
            "runq_max": max(self.samples_r) if self.samples_r else 0,
        }


def wait_for_load_gate(max_load_ratio: float, timeout_sec: int, poll_sec: int = 5) -> Tuple[float, bool]:
    ncpu = read_ncpu()
    threshold = ncpu * max_load_ratio
    deadline = time.time() + timeout_sec
    load1 = read_loadavg_1m()
    if load1 <= threshold:
        return round(load1, 2), True
    print(
        f"[gate] loadavg_1m={load1:.2f} > threshold={threshold:.2f} ({ncpu} CPUs * {max_load_ratio}); waiting...",
        flush=True,
    )
    while time.time() < deadline:
        time.sleep(poll_sec)
        load1 = read_loadavg_1m()
        if load1 <= threshold:
            print(f"[gate] loadavg_1m dropped to {load1:.2f} <= {threshold:.2f}; proceeding.", flush=True)
            return round(load1, 2), True
    print(
        f"[gate] timeout ({timeout_sec}s) reached at loadavg_1m={load1:.2f}; proceeding (round may be tagged dirty).",
        flush=True,
    )
    return round(load1, 2), False


def find_free_port() -> int:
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


def run_warmup(host: str, port: int, warmup_sec: int) -> None:
    if warmup_sec <= 0:
        return
    conn = http.client.HTTPConnection(host, port, timeout=5.0)
    t_end = time.time() + warmup_sec
    base_ts = 1_765_000_000_000
    seq = 0
    while time.time() < t_end:
        lines = []
        for i in range(20):
            ts = base_ts + (seq * 20 + i) * 1000
            lines.append(f"root.warmup.dev_{i % 10:02d} power_kw={100.0 + (i % 50):.2f} {ts}")
        payload = ("\n".join(lines) + "\n").encode("utf-8")
        try:
            conn.request(
                "POST",
                "/api/v1/write/ilp",
                body=payload,
                headers={"Connection": "keep-alive", "Content-Length": str(len(payload))},
            )
            resp = conn.getresponse()
            resp.read()
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            conn = http.client.HTTPConnection(host, port, timeout=5.0)
        seq += 1
        time.sleep(0.02)
    try:
        conn.close()
    except Exception:
        pass


def wrap_cmd(cmd: List[str], cpus: Optional[str], boost: bool) -> List[str]:
    prefix: List[str] = []
    if cpus and shutil.which("taskset"):
        prefix.extend(["taskset", "-c", cpus])
    if boost:
        if shutil.which("nice"):
            # Probe whether nice -n -5 is permitted for current user
            probe = subprocess.run(
                ["nice", "-n", "-5", "true"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            if probe.returncode == 0:
                prefix.extend(["nice", "-n", "-5"])
        if shutil.which("ionice"):
            probe = subprocess.run(
                ["ionice", "-c", "2", "-n", "0", "true"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            if probe.returncode == 0:
                prefix.extend(["ionice", "-c", "2", "-n", "0"])
    return prefix + cmd


def extract_key_metrics(suite: str, bench_json: dict) -> Dict[str, float]:
    if suite == "b2":
        lat = bench_json.get("latency", {})
        return {
            "throughput_pts_per_sec": float(bench_json.get("throughput_pts_per_sec", 0.0)),
            "p50_ms": float(lat.get("p50_ms", 0.0)),
            "p95_ms": float(lat.get("p95_ms", 0.0)),
            "p99_ms": float(lat.get("p99_ms", 0.0)),
            "max_ms": float(lat.get("max_ms", 0.0)),
            "errors": float(bench_json.get("errors", 0)),
            "rejected_items": float(bench_json.get("rejected_items", 0)),
        }
    w = bench_json.get("write", {})
    r = bench_json.get("read", {})
    wlat = w.get("latency", {})
    rlat = r.get("latency", {})
    return {
        "write_pts_per_sec": float(w.get("throughput_pts_per_sec", 0.0)),
        "write_p50_ms": float(wlat.get("p50_ms", 0.0)),
        "write_p95_ms": float(wlat.get("p95_ms", 0.0)),
        "write_p99_ms": float(wlat.get("p99_ms", 0.0)),
        "write_max_ms": float(wlat.get("max_ms", 0.0)),
        "read_qps": float(r.get("qps", 0.0)),
        "read_p50_ms": float(rlat.get("p50_ms", 0.0)),
        "read_p99_ms": float(rlat.get("p99_ms", 0.0)),
        "errors": float(w.get("errors", 0)) + float(r.get("errors", 0)),
        "rejected_items": float(w.get("rejected_items", 0)),
    }


def run_single_trial(
    args: argparse.Namespace,
    round_idx: int,
    label: str,
    server_bin: str,
    data_dir: str,
    extra_server_args: List[str],
    out_dir: str,
) -> dict:
    ncpu = read_ncpu()
    load_before, gate_passed = wait_for_load_gate(args.max_load_ratio, args.gate_timeout)

    if os.path.exists(data_dir):
        shutil.rmtree(data_dir, ignore_errors=True)
    os.makedirs(data_dir, exist_ok=True)

    port = find_free_port()
    compact_secs = "30" if args.suite == "b2" else "15"
    srv_cmd = [
        server_bin,
        "--data-dir",
        data_dir,
        "--bind",
        f"127.0.0.1:{port}",
        "--max-memory-mb",
        str(args.max_memory_mb),
        "--compact-interval-secs",
        compact_secs,
    ] + extra_server_args
    srv_cmd_wrapped = wrap_cmd(srv_cmd, args.server_cpus, args.boost_server)

    trial_json_path = os.path.join(out_dir, f"r{round_idx:02d}_{label}.json")
    print(f"\n=== Round {round_idx} [{label}] port={port} dir={data_dir} ===", flush=True)
    print(f"Server cmd: {' '.join(srv_cmd_wrapped)}", flush=True)

    srv_log_path = os.path.join(out_dir, f"r{round_idx:02d}_{label}_server.log")
    with open(srv_log_path, "w", encoding="utf-8") as srv_log:
        srv_proc = subprocess.Popen(srv_cmd_wrapped, stdout=srv_log, stderr=subprocess.STDOUT)

    try:
        if not wait_server_healthy("127.0.0.1", port, timeout_sec=15.0):
            raise RuntimeError(f"Server failed health check on port {port} (see {srv_log_path})")

        run_warmup("127.0.0.1", port, args.warmup_sec)

        bench_script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "perf_http_bench.py")
        if args.suite == "b2":
            bench_cmd = [
                sys.executable,
                bench_script,
                "ingest",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--clients",
                str(args.clients),
                "--devices",
                str(args.devices),
                "--batch-rows",
                str(args.batch_rows),
                "--batches",
                str(args.batches),
                "--fields",
                str(args.fields),
                "--multiprocess",
                "--flush-after",
                "--json-out",
                trial_json_path,
            ]
        else:
            bench_cmd = [
                sys.executable,
                bench_script,
                "mixed",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--writers",
                str(args.writers),
                "--readers",
                str(args.readers),
                "--devices",
                str(args.devices),
                "--batch-rows",
                "100",
                "--fields",
                str(args.fields),
                "--step-ms",
                "100",
                "--duration",
                str(args.duration),
                "--json-out",
                trial_json_path,
            ]

        bench_cmd_wrapped = wrap_cmd(bench_cmd, args.client_cpus, False)
        monitor = NoiseMonitor()
        monitor.start()
        t0 = time.time()
        res = subprocess.run(bench_cmd_wrapped, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
        elapsed = round(time.time() - t0, 2)
        noise = monitor.stop()
        load_after = round(read_loadavg_1m(), 2)
        vm_hwm_mb, vm_rss_mb = read_proc_vm_mb(srv_proc.pid)

        if res.returncode != 0 or not os.path.exists(trial_json_path):
            raise RuntimeError(
                f"Benchmark driver failed (rc={res.returncode}): {res.stderr.strip()}"
            )

        with open(trial_json_path, "r", encoding="utf-8") as f:
            bench_data = json.load(f)

        metrics = extract_key_metrics(args.suite, bench_data)
        dirty_reasons: List[str] = []
        if not gate_passed:
            dirty_reasons.append(f"gate_timeout(load1={load_before})")
        if float(noise["wa_max_pct"]) > args.max_wa:
            dirty_reasons.append(f"wa_max={noise['wa_max_pct']}%>{args.max_wa}%")
        load_delta = round(load_after - load_before, 2)
        max_delta = round(ncpu * args.max_load_delta_ratio, 2)
        if load_delta > max_delta:
            dirty_reasons.append(f"load_spike=+{load_delta}>{max_delta}")
        if metrics["errors"] > 0 or metrics["rejected_items"] > 0:
            dirty_reasons.append(
                f"integrity(errors={int(metrics['errors'])},rejected={int(metrics['rejected_items'])})"
            )

        active_files = None
        m_after = bench_data.get("metrics_after")
        if isinstance(m_after, dict):
            active_files = m_after.get("active_files")

        trial_record = {
            "round": round_idx,
            "label": label,
            "elapsed_sec": elapsed,
            "load1_before": load_before,
            "load1_after": load_after,
            "load1_delta": load_delta,
            "noise": noise,
            "vm_hwm_mb": vm_hwm_mb,
            "vm_rss_mb": vm_rss_mb,
            "active_files": active_files,
            "dirty": len(dirty_reasons) > 0,
            "dirty_reasons": dirty_reasons,
            "metrics": metrics,
            "json_file": os.path.basename(trial_json_path),
        }
        status_tag = "DIRTY" if trial_record["dirty"] else "CLEAN"
        print(
            f"Result [{status_tag}] r{round_idx:02d}/{label}: metrics={metrics} "
            f"wa_max={noise['wa_max_pct']}% load={load_before}->{load_after} VmHWM={vm_hwm_mb}MiB",
            flush=True,
        )
        return trial_record
    finally:
        try:
            srv_proc.send_signal(signal.SIGTERM)
            srv_proc.wait(timeout=5)
        except Exception:
            try:
                srv_proc.kill()
                srv_proc.wait(timeout=3)
            except Exception:
                pass
        if not args.keep_data:
            shutil.rmtree(data_dir, ignore_errors=True)


def aggregate_label(trials: List[dict], metric_keys: List[str], only_clean: bool) -> dict:
    selected = [t for t in trials if (not only_clean or not t["dirty"])]
    out: Dict[str, object] = {"sample_count": len(selected), "total_trials": len(trials)}
    for k in metric_keys:
        vals = [float(t["metrics"][k]) for t in selected]
        out[k] = median_iqr(vals)
    return out


def render_markdown(
    args: argparse.Namespace,
    labels: Tuple[str, str],
    trials: List[dict],
    summary: dict,
) -> str:
    l_a, l_b = labels
    lines: List[str] = []
    lines.append(f"# RexDB 共享服务器去噪基准测试报告（{args.suite.upper()} / {args.mode}）")
    lines.append("")
    lines.append("## 1. 实验配置与隔离参数")
    lines.append("")
    lines.append(f"- **Suite / Mode**: `{args.suite}` / `{args.mode}`（交错顺序 `{l_a} -> {l_b}` × {args.rounds} 轮）")
    lines.append(f"- **CPU 核绑定**: Server=`{args.server_cpus or 'unpinned'}`, Client=`{args.client_cpus or 'unpinned'}`（宿主机总核数 `{read_ncpu()}`）")
    lines.append(f"- **调度提权**: `boost_server={args.boost_server}`")
    lines.append(f"- **负载门控 / 脏样本阈值**: `load1 <= {args.max_load_ratio} * ncpu`, `wa_max <= {args.max_wa}%`, `load_delta <= {args.max_load_delta_ratio} * ncpu`")
    lines.append(f"- **内存预算 / 预热**: `--max-memory-mb {args.max_memory_mb}`, `warmup={args.warmup_sec}s`")
    lines.append("")

    lines.append("## 2. 逐轮明细与噪声判定")
    lines.append("")
    if args.suite == "b2":
        lines.append("| 轮次 | 组别 | 吞吐 (pts/s) | P50 (ms) | P95 (ms) | P99 (ms) | wa_max (%) | load1 (前→后) | VmHWM (MiB) | 状态 |")
        lines.append("|---:|---|---:|---:|---:|---:|---:|---|---:|---|")
        for t in trials:
            m = t["metrics"]
            st = "CLEAN" if not t["dirty"] else f"DIRTY ({'; '.join(t['dirty_reasons'])})"
            lines.append(
                f"| {t['round']} | `{t['label']}` | {m['throughput_pts_per_sec']:,.1f} | "
                f"{m['p50_ms']:.2f} | {m['p95_ms']:.2f} | {m['p99_ms']:.2f} | "
                f"{t['noise']['wa_max_pct']:.1f} | {t['load1_before']}→{t['load1_after']} | "
                f"{t['vm_hwm_mb'] if t['vm_hwm_mb'] is not None else '-'} | {st} |"
            )
    else:
        lines.append("| 轮次 | 组别 | 写吞吐 (pts/s) | 写 P99 (ms) | 读 QPS | 读 P99 (ms) | wa_max (%) | load1 (前→后) | VmHWM (MiB) | 状态 |")
        lines.append("|---:|---|---:|---:|---:|---:|---:|---|---:|---|")
        for t in trials:
            m = t["metrics"]
            st = "CLEAN" if not t["dirty"] else f"DIRTY ({'; '.join(t['dirty_reasons'])})"
            lines.append(
                f"| {t['round']} | `{t['label']}` | {m['write_pts_per_sec']:,.1f} | "
                f"{m['write_p99_ms']:.2f} | {m['read_qps']:,.1f} | {m['read_p99_ms']:.2f} | "
                f"{t['noise']['wa_max_pct']:.1f} | {t['load1_before']}→{t['load1_after']} | "
                f"{t['vm_hwm_mb'] if t['vm_hwm_mb'] is not None else '-'} | {st} |"
            )

    lines.append("")
    lines.append("## 3. CLEAN 样本中位数（Median）与四分位距（IQR）汇总")
    lines.append("")
    lines.append(f"| 指标 | `{l_a}` Median (IQR) | `{l_b}` Median (IQR) | 差值 (`{l_b} - {l_a}`) |")
    lines.append("|---|---:|---:|---:|")

    ca = summary["clean"][l_a]
    cb = summary["clean"][l_b]
    keys = (
        ["throughput_pts_per_sec", "p50_ms", "p95_ms", "p99_ms"]
        if args.suite == "b2"
        else ["write_pts_per_sec", "write_p50_ms", "write_p95_ms", "write_p99_ms", "read_qps", "read_p50_ms", "read_p99_ms"]
    )
    for k in keys:
        ma = ca[k]["median"]
        ia = ca[k]["iqr"]
        mb = cb[k]["median"]
        ib = cb[k]["iqr"]
        diff = round(mb - ma, 3)
        lines.append(f"| `{k}` | {ma:,.3f} ({ia:,.3f}) | {mb:,.3f} ({ib:,.3f}) | {diff:+,.3f} |")

    lines.append("")
    lines.append(
        f"> CLEAN 样本数：`{l_a}` = {ca['sample_count']}/{ca['total_trials']}，`{l_b}` = {cb['sample_count']}/{cb['total_trials']}。"
    )
    if args.mode == "dual-media":
        lines.append(
            "> **双介质归因解读**：`shm` 反映纯引擎 + HTTP 协议栈开销，`disk - shm` 量化共享物理盘 `fsync`/I/O 噪声贡献。"
        )
    lines.append("")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="RexDB Shared-Host Denoised Benchmark Runner")
    parser.add_argument("--suite", choices=["b2", "b4"], required=True, help="Benchmark suite (b2=ingest KA, b4=mixed RW)")
    parser.add_argument("--mode", choices=["dual-media", "ab-bins"], default="dual-media")
    parser.add_argument("--rounds", type=int, default=5, help="Interleaved rounds per arm (recommended 5..7)")
    parser.add_argument("--out-dir", required=True, help="Directory for raw JSONs, summary.json, and summary.md")

    # Binaries & directories
    parser.add_argument("--server-bin", default="./target/release/rexdb-server")
    parser.add_argument("--server-bin-a", default=None)
    parser.add_argument("--server-bin-b", default=None)
    parser.add_argument("--label-a", default="A")
    parser.add_argument("--label-b", default="B")
    parser.add_argument("--shm-dir", default="/dev/shm/rexdb_bench")
    parser.add_argument("--disk-dir", default="/tmp/rexdb_bench_disk")
    parser.add_argument("--work-dir", default="/dev/shm/rexdb_bench_ab", help="Used in ab-bins mode")
    parser.add_argument("--keep-data", action="store_true", help="Do not delete temp data dirs after each round")

    # Isolation & gating
    parser.add_argument("--server-cpus", default=None, help="e.g. '4-7'")
    parser.add_argument("--client-cpus", default=None, help="e.g. '8-11'")
    parser.add_argument("--auto-pin", action="store_true", help="Auto-detect least busy disjoint CPUs via /proc/stat")
    parser.add_argument("--boost-server", action="store_true", help="Apply nice -n -5 ionice -c 2 -n 0 if permitted")
    parser.add_argument("--max-load-ratio", type=float, default=0.25, help="Load gate: load1 <= ncpu * ratio")
    parser.add_argument("--gate-timeout", type=int, default=180, help="Max seconds to wait on load gate")
    parser.add_argument("--max-wa", type=float, default=15.0, help="Dirty threshold for vmstat max wa%%")
    parser.add_argument("--max-load-delta-ratio", type=float, default=0.5, help="Dirty threshold for load1 spike / ncpu")
    parser.add_argument("--warmup-sec", type=int, default=5, help="Fixed warmup seconds before timing")

    # Benchmark workload parameters
    parser.add_argument("--max-memory-mb", type=int, default=256)
    parser.add_argument("--clients", type=int, default=8, help="B2 ingest clients")
    parser.add_argument("--devices", type=int, default=100)
    parser.add_argument("--batch-rows", type=int, default=200, help="B2 batch rows")
    parser.add_argument("--batches", type=int, default=500, help="B2 batches per client")
    parser.add_argument("--fields", type=int, default=6)
    parser.add_argument("--writers", type=int, default=6, help="B4 mixed writers")
    parser.add_argument("--readers", type=int, default=4, help="B4 mixed readers")
    parser.add_argument("--duration", type=int, default=120, help="B4 duration seconds")

    args = parser.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)

    if args.auto_pin and not (args.server_cpus or args.client_cpus):
        args.server_cpus, args.client_cpus = auto_select_cpus()
        print(f"[auto-pin] selected server_cpus={args.server_cpus}, client_cpus={args.client_cpus}", flush=True)

    if args.mode == "dual-media":
        arms = [
            ("shm", args.server_bin, args.shm_dir, []),
            ("disk", args.server_bin, args.disk_dir, []),
        ]
    else:
        if not args.server_bin_a or not args.server_bin_b:
            raise SystemExit("ab-bins mode requires --server-bin-a and --server-bin-b")
        arms = [
            (args.label_a, args.server_bin_a, os.path.join(args.work_dir, args.label_a), []),
            (args.label_b, args.server_bin_b, os.path.join(args.work_dir, args.label_b), []),
        ]

    trials: List[dict] = []
    for r in range(1, args.rounds + 1):
        for label, sbin, ddir, extra in arms:
            rec = run_single_trial(args, r, label, sbin, ddir, extra, args.out_dir)
            trials.append(rec)

    metric_keys = list(trials[0]["metrics"].keys()) if trials else []
    l_a, l_b = arms[0][0], arms[1][0]
    trials_a = [t for t in trials if t["label"] == l_a]
    trials_b = [t for t in trials if t["label"] == l_b]

    summary = {
        "config": vars(args),
        "host_ncpu": read_ncpu(),
        "trials": trials,
        "all": {
            l_a: aggregate_label(trials_a, metric_keys, only_clean=False),
            l_b: aggregate_label(trials_b, metric_keys, only_clean=False),
        },
        "clean": {
            l_a: aggregate_label(trials_a, metric_keys, only_clean=True),
            l_b: aggregate_label(trials_b, metric_keys, only_clean=True),
        },
    }

    summary_json_path = os.path.join(args.out_dir, "summary.json")
    with open(summary_json_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    md_text = render_markdown(args, (l_a, l_b), trials, summary)
    summary_md_path = os.path.join(args.out_dir, "summary.md")
    with open(summary_md_path, "w", encoding="utf-8") as f:
        f.write(md_text)

    print("\n" + md_text, flush=True)
    print(f"Saved summary JSON -> {summary_json_path}", flush=True)
    print(f"Saved summary MD   -> {summary_md_path}", flush=True)


if __name__ == "__main__":
    main()
