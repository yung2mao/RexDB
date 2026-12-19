#!/usr/bin/env python3
"""
RexDB Shared-Host Denoised Benchmark Runner (Zero External Dependencies, Python 3.6+)

Implements 4 noise-isolation controls for fair, reproducible benchmarking on shared servers:
  1. Physical CPU pinning (`taskset -c`) for server & client on disjoint cores (+ auto-pin option,
     with `--auto-pin-server-cpus` / `--auto-pin-client-cpus` to override the 4+4 default)
     and optional `nice -n -5 ionice -c 2 -n 0` server priority boost.
  2. Dual-media interleaved comparison (`/dev/shm` RAM tmpfs vs real disk mount) to separate pure
     engine/HTTP latency from shared-disk fsync I/O noise, plus A/B binary comparison mode.
  3. Load-gated execution (`/proc/loadavg` check before each round) + background `vmstat 1`
     (with `/proc/stat` fallback) dirty-sample detection (`wa > 15%` or loadavg spike).
  4. Fresh data directory + fixed warmup per round + Median & IQR (Q3 - Q1) aggregation into
     both `summary.json` and `summary.md`.

Durability on interruption (SIGINT / Ctrl-C / SIGTERM):
  After EVERY trial the runner rewrites `summary.json` and `summary.md` atomically
  (temp file + os.replace), always tagged `"complete": true/false` with
  `trials_done` / `trials_planned`. A trial killed mid-flight keeps a partial
  record `rNN_<label>.partial.json` (round, label, started_at, phase, interrupt
  reason, plus the noise & server-CPU samples captured so far), and the final
  `summary.json` carries `"interrupted": {round, label, phase, reason,
  partial_json, last_completed, trials_done}`. Exit code: 130 on SIGINT,
  143 on SIGTERM, 1 on unexpected errors, 0 on completion.

Server-process CPU sampling (record-only; NEVER affects CLEAN/DIRTY verdicts):
  While the benchmark client runs, a sampler reads the server process once per
  second and stores raw samples + aggregates under the trial's
  `noise.server_cpu` field:
    - `proc_cpu_pct` / `proc.*_pct`: process total CPU from the utime+stime tick
      delta of `/proc/<pid>/stat`, normalized so ONE CORE == 100% (multi-threaded
      servers can exceed 100%); `proc.busy_cores_avg/max` is the same value
      divided by 100 (busy-core equivalents).
    - `cores_pct` / `cores.<N>.*_pct`: per-core busy ratio for the cores listed
      in `--server-cpus` (accepts `1,5,6,7`, `0-7`, `0-2,6`), from `/proc/stat`
      `cpu<N>` deltas; busy = user+nice+system+irq+softirq+steal (idle and iowait
      excluded), normalized by the total delta of the same 8 fields.
    - `thread_last_cpu_counts` / `thread_last_cpu_avg_share` (optional): server
      threads grouped by the CPU each last ran on (`/proc/<pid>/task/<tid>/stat`
      field 39). This is an APPROXIMATION: a snapshot of each thread's last-run
      CPU at sampling time, not per-thread utilization.
  Attribution usage (E5): server CPU near (pinned cores x 100%) => CPU saturation;
  CPU clearly NOT saturated while read latency stays high => in-engine contention.
  These numbers are for attribution only: the CLEAN/DIRTY rules (wa_max,
  load_delta, integrity errors/rejected) and their thresholds are unchanged.

active_files sampling (record-only; NEVER affects CLEAN/DIRTY):
  On the same 1-second cadence the runner polls GET /api/v1/metrics for
  `active_files` during the trial window and stores the per-second series plus
  first/last/min/max under the trial's `noise.active_files`. A failed metrics
  request only increments `noise.active_files.sample_errors`; it never fails the
  trial and never affects CLEAN/DIRTY. The bench's own `metrics_after` fetch is
  unchanged.

B4 client architecture:
  `--client-mode process|thread` (default process, matching the driver default)
  is passed through to `perf_http_bench.py mixed` and recorded in the summary
  config; per-query-type read latencies (read_last_*/read_agg_*) are extracted
  into per-round metrics and the summary tables.
"""

import argparse
import http.client
import json
import math
import os
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime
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


def parse_cpu_list(spec: str) -> List[int]:
    """Parse a CPU list like '1,5,6,7', '0-7', or '0-2,6' into a sorted unique list.

    Raises ValueError on malformed input; returns at least one CPU otherwise.
    """
    out: List[int] = []
    for part in str(spec).split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo_s, hi_s = part.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
            if lo > hi:
                raise ValueError("invalid cpu range: %r" % part)
            out.extend(range(lo, hi + 1))
        else:
            out.append(int(part))
    if not out:
        raise ValueError("empty cpu list: %r" % spec)
    return sorted(set(out))


def atomic_write_text(path: str, text: str) -> None:
    """Write text to `path` atomically (temp file + fsync + os.replace), so a crash
    mid-write never leaves a torn summary behind."""
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, path)


def get_clk_tck() -> int:
    """Kernel clock ticks per second (for /proc tick -> seconds conversion)."""
    try:
        return int(os.sysconf("SC_CLK_TCK"))
    except (AttributeError, OSError, ValueError):
        return 100


def read_pid_stat_ticks(pid: int) -> Optional[int]:
    """utime+stime clock ticks from /proc/<pid>/stat (None when unreadable).

    Field layout: after stripping `pid (comm) `, index 0 is field 3 (state), so
    utime (field 14) is parts[11] and stime (field 15) is parts[12].
    """
    try:
        with open("/proc/%d/stat" % pid, "r", encoding="utf-8") as f:
            line = f.read()
        parts = line.rsplit(") ", 1)[1].split()
        return int(parts[11]) + int(parts[12])
    except Exception:
        return None


def read_stat_core_ticks() -> Dict[int, Tuple[int, int]]:
    """Per-core (busy, total) tick sums from /proc/stat cpu<N> lines.

    busy = user+nice+system+irq+softirq+steal (idle and iowait excluded);
    total = sum of the first 8 fields (user..steal), so busy/total is the
    core's busy ratio. Returns {} when /proc/stat is unreadable.
    """
    out: Dict[int, Tuple[int, int]] = {}
    try:
        with open("/proc/stat", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("cpu") and not line.startswith("cpu "):
                    parts = line.split()
                    try:
                        cid = int(parts[0][3:])
                        vals = [int(x) for x in parts[1:9]]
                    except (ValueError, IndexError):
                        continue
                    if len(vals) < 8:
                        continue
                    busy = vals[0] + vals[1] + vals[2] + vals[5] + vals[6] + vals[7]
                    out[cid] = (busy, sum(vals))
    except Exception:
        pass
    return out


def read_pid_thread_last_cpu(pid: int) -> Dict[int, int]:
    """Count server threads by the CPU each last ran on (approximate snapshot).

    Reads processor (field 39 -> parts[36] after the comm strip) from each
    /proc/<pid>/task/<tid>/stat. Returns {} when /proc is unreadable.
    """
    counts: Dict[int, int] = {}
    task_dir = "/proc/%d/task" % pid
    try:
        tids = os.listdir(task_dir)
    except OSError:
        return counts
    for tid in tids:
        try:
            with open("%s/%s/stat" % (task_dir, tid), "r", encoding="utf-8") as f:
                line = f.read()
            parts = line.rsplit(") ", 1)[1].split()
            cpu = int(parts[36])
            counts[cpu] = counts.get(cpu, 0) + 1
        except (OSError, IndexError, ValueError):
            continue
    return counts


def read_pid_thread_stats(pid: int) -> List[Tuple[int, str, int]]:
    """Per-thread (tid, comm, utime+stime ticks) from /proc/<pid>/task.

    The kernel truncates comm to 15 chars: rexdb-wal-committer appears as
    'rexdb-wal-commit', rexdb-http-worker-N as 'rexdb-http-work'. Unnamed
    threads (main, the periodic-maintenance thread, the accept loop in the
    baseline version) all show the process name. Returns [] when unreadable.
    """
    out: List[Tuple[int, str, int]] = []
    task_dir = "/proc/%d/task" % pid
    try:
        tids = os.listdir(task_dir)
    except OSError:
        return out
    for tid in tids:
        try:
            with open("%s/%s/stat" % (task_dir, tid), "r", encoding="utf-8") as f:
                line = f.read()
            parts = line.rsplit(") ", 1)[1].split()
            ticks = int(parts[11]) + int(parts[12])
            try:
                with open("%s/%s/comm" % (task_dir, tid), "r", encoding="utf-8") as f:
                    comm = f.read().strip()
            except OSError:
                comm = ""
            out.append((int(tid), comm, ticks))
        except (OSError, IndexError, ValueError):
            continue
    return out


def read_proc_comm(pid: int) -> str:
    """Process/thread name from /proc/<pid>/comm ('' when unreadable)."""
    try:
        with open("/proc/%d/comm" % pid, "r", encoding="utf-8") as f:
            return f.read().strip()
    except OSError:
        return ""


def read_pid_tree(root_pid: int) -> List[int]:
    """Return [root_pid] + all descendant pids, by scanning /proc/*/stat ppid.

    Used to attribute CPU to the whole bench client tree (driver parent +
    per-worker child processes in process mode). Returns [root_pid] alone when
    /proc is unreadable.
    """
    ppid_of: Dict[int, int] = {}
    try:
        for entry in os.listdir("/proc"):
            if not entry.isdigit():
                continue
            try:
                with open("/proc/%s/stat" % entry, "r", encoding="utf-8") as f:
                    line = f.read()
                parts = line.rsplit(") ", 1)[1].split()
                ppid_of[int(entry)] = int(parts[1])  # field 4: ppid
            except (OSError, IndexError, ValueError):
                continue
    except OSError:
        return [root_pid]
    tree = [root_pid]
    frontier = [root_pid]
    seen = {root_pid}
    while frontier:
        current = frontier.pop()
        for pid, ppid in ppid_of.items():
            if ppid == current and pid not in seen:
                seen.add(pid)
                tree.append(pid)
                frontier.append(pid)
    return tree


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


class ServerCpuSampler:
    """Per-second server-process CPU sampler (record-only; NEVER affects CLEAN/DIRTY).

    Semantics (mirrored into summary.md by render_markdown):
      - proc_cpu_pct: server process total CPU from the utime+stime tick delta of
        /proc/<pid>/stat between samples, normalized so ONE CORE == 100%
        (multi-threaded servers can exceed 100%); proc_busy_cores = pct / 100.
      - cores_pct: per-core busy ratio for the cores listed in --server-cpus
        only, from /proc/stat cpu<N> deltas; busy = user+nice+system+irq+softirq
        +steal (idle and iowait excluded), normalized by the total delta of the
        same 8 fields; one fully-busy core over the interval == 100%.
      - thread_last_cpu_counts: server threads grouped by the CPU each LAST ran
        on (/proc/<pid>/task/<tid>/stat field 39). Approximation only: a
        snapshot of last-run CPU at sampling time, not per-thread utilization.

    Either counter source being unreadable (e.g. the server dying mid-trial)
    re-baselines the sampler instead of emitting a bogus rate over the gap.
    """

    def __init__(
        self,
        pid: int,
        cpus: List[int],
        interval_sec: float = 1.0,
        include_threads: bool = True,
        clk_tck: Optional[int] = None,
    ) -> None:
        self.pid = pid
        self.cpus = list(cpus)
        self.interval_sec = max(0.2, float(interval_sec))
        self.include_threads = include_threads
        self.clk_tck = int(clk_tck) if clk_tck else get_clk_tck()
        self.samples: List[dict] = []
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._prev_proc: Optional[int] = None
        self._prev_cores: Optional[Dict[int, Tuple[int, int]]] = None
        self._prev_now: Optional[float] = None
        self._prev_thread_ticks: Dict[int, int] = {}
        # Unnamed threads share the process comm; named threads differ.
        self.proc_name = read_proc_comm(pid)

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> dict:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=3)
        out = self.aggregate()
        out["samples"] = list(self.samples)
        return out

    def _run(self) -> None:
        while not self._stop.wait(self.interval_sec):
            self._sample_once()

    def _sample_once(self) -> None:
        now = time.monotonic()
        proc = read_pid_stat_ticks(self.pid)
        cores = read_stat_core_ticks()
        threads = read_pid_thread_last_cpu(self.pid) if self.include_threads else {}
        thread_stats = read_pid_thread_stats(self.pid) if self.include_threads else []
        if (
            self._prev_proc is not None
            and proc is not None
            and self._prev_cores is not None
            and cores
            and self._prev_now is not None
        ):
            dt = now - self._prev_now
            if dt >= 0.05:
                d_ticks = max(0, proc - self._prev_proc) / float(self.clk_tck)  # cpu-seconds
                proc_pct = round(100.0 * d_ticks / dt, 2)
                cores_pct: Dict[str, float] = {}
                for cid in self.cpus:
                    cur = cores.get(cid)
                    prev = self._prev_cores.get(cid)
                    if cur is None or prev is None:
                        continue
                    d_busy = max(0, cur[0] - prev[0])
                    d_total = max(1, cur[1] - prev[1])
                    cores_pct[str(cid)] = round(100.0 * d_busy / d_total, 2)
                sample = {
                    "ts_epoch_ms": int(time.time() * 1000),
                    "proc_cpu_pct": proc_pct,
                    "proc_busy_cores": round(proc_pct / 100.0, 3),
                    "cores_pct": cores_pct,
                }
                if self.include_threads and threads:
                    sample["thread_last_cpu_counts"] = {
                        str(k): v for k, v in sorted(threads.items())
                    }
                # Per-thread utilization from utime+stime deltas (one core = 100%).
                # New tids are baselined this tick (no rate over an unknown gap).
                if self.include_threads and thread_stats:
                    thread_rows = []
                    for tid, comm, ticks in thread_stats:
                        prev_t = self._prev_thread_ticks.get(tid)
                        if prev_t is not None and ticks >= prev_t and dt > 0:
                            pct = round(100.0 * (ticks - prev_t) / float(self.clk_tck) / dt, 2)
                            thread_rows.append(
                                {"tid": tid, "name": comm, "is_main": tid == self.pid, "pct": pct}
                            )
                    if thread_rows:
                        sample["threads"] = thread_rows
                self.samples.append(sample)
        # Re-baseline when a source was unreadable, so a gap never yields a rate.
        self._prev_proc = proc if proc is not None else None
        self._prev_cores = cores if cores else None
        self._prev_now = now
        if self.include_threads:
            self._prev_thread_ticks = {tid: ticks for tid, _comm, ticks in thread_stats}

    def aggregate(self) -> dict:
        proc_vals = [s["proc_cpu_pct"] for s in self.samples]
        out: dict = {
            "interval_sec": self.interval_sec,
            "clk_tck": self.clk_tck,
            "pinned_cpus": self.cpus,
            "sample_count": len(self.samples),
            "proc": {
                "avg_pct": round(sum(proc_vals) / len(proc_vals), 2) if proc_vals else 0.0,
                "p95_pct": round(percentile(proc_vals, 0.95), 2) if proc_vals else 0.0,
                "max_pct": round(max(proc_vals), 2) if proc_vals else 0.0,
                "busy_cores_avg": round(sum(proc_vals) / (100.0 * len(proc_vals)), 3) if proc_vals else 0.0,
                "busy_cores_max": round(max(proc_vals) / 100.0, 3) if proc_vals else 0.0,
            },
            "cores": {},
        }
        per_core: Dict[str, List[float]] = {}
        for s in self.samples:
            for cid, v in s["cores_pct"].items():
                per_core.setdefault(cid, []).append(v)
        out["cores"] = {
            cid: {
                "sample_count": len(vals),
                "avg_pct": round(sum(vals) / len(vals), 2),
                "max_pct": round(max(vals), 2),
            }
            for cid, vals in sorted(per_core.items(), key=lambda kv: int(kv[0]))
        }
        thread_shares: Dict[str, List[float]] = {}
        for s in self.samples:
            counts = s.get("thread_last_cpu_counts")
            if not counts:
                continue
            total_threads = sum(counts.values())
            if not total_threads:
                continue
            for cid in self.cpus:
                share = counts.get(str(cid), 0) / float(total_threads)
                thread_shares.setdefault(str(cid), []).append(round(share, 4))
        if thread_shares:
            out["thread_last_cpu_avg_share"] = {
                cid: round(sum(vals) / len(vals), 4) for cid, vals in thread_shares.items()
            }
            out["note"] = (
                "thread_last_cpu_* is an approximation: server threads grouped by the "
                "CPU each thread LAST ran on at sampling time (/proc/<pid>/task/<tid>/stat "
                "field 39), not per-thread utilization."
            )
        out["threads"] = self._aggregate_threads()
        return out

    def _aggregate_threads(self) -> dict:
        """Aggregate per-thread utilization samples.

        Named threads are grouped by their comm as-is (the kernel truncates comm
        to 15 chars, so rexdb-wal-committer shows as rexdb-wal-commit and
        rexdb-http-worker-N as rexdb-http-work -- all HTTP workers merge into one
        group). A thread whose comm equals the process comm is 'unnamed': in the
        baseline version the periodic-maintenance thread and the accept loop are
        unnamed, so they cannot be told apart from the main thread by name; when
        an unnamed thread shows high occupancy, correlate with whether it only
        appears around Compaction periods (inference, not measurement).
        by_name[name].avg_pct/max_pct are the group TOTAL (sum over the group's
        threads per sample, one core = 100%); count is the max concurrent
        threads seen in the group.
        """
        by_name: Dict[str, List[float]] = {}
        by_name_members: Dict[str, List[int]] = {}
        unnamed: Dict[int, List[float]] = {}
        unnamed_is_main: Dict[int, bool] = {}
        sample_count = 0
        for s in self.samples:
            rows = s.get("threads")
            if not rows:
                continue
            sample_count += 1
            group_sums: Dict[str, float] = {}
            group_counts: Dict[str, int] = {}
            for row in rows:
                name = row["name"]
                if not name or name == self.proc_name:
                    unnamed.setdefault(row["tid"], []).append(row["pct"])
                    unnamed_is_main[row["tid"]] = row["is_main"]
                else:
                    group_sums[name] = group_sums.get(name, 0.0) + row["pct"]
                    group_counts[name] = group_counts.get(name, 0) + 1
            for name, total in group_sums.items():
                by_name.setdefault(name, []).append(round(total, 2))
                by_name_members.setdefault(name, []).append(group_counts[name])
        out: dict = {"sample_count": sample_count, "by_name": {}, "unnamed": []}
        for name, vals in sorted(by_name.items()):
            out["by_name"][name] = {
                "count": max(by_name_members[name]),
                "avg_pct": round(sum(vals) / len(vals), 2),
                "max_pct": round(max(vals), 2),
            }
        for tid, vals in sorted(unnamed.items()):
            out["unnamed"].append({
                "tid": tid,
                "is_main": unnamed_is_main.get(tid, False),
                "avg_pct": round(sum(vals) / len(vals), 2),
                "max_pct": round(max(vals), 2),
            })
        out["note"] = (
            "comm 按内核 15 字符截断（rexdb-wal-committer→rexdb-wal-commit、rexdb-http-worker-N→"
            "rexdb-http-work）；unnamed = comm 等于进程名的线程——基线版本里周期 Compaction 的维护"
            "线程与 accept 循环线程没有命名，无法按名与主线程区分；某个无名线程占用高时，结合它是否"
            "只在 Compaction 周期出现来判断（这是推测，不是实测）。by_name 的 avg/max_pct 为该组"
            "线程的合计占用（一个核 = 100%），count 为组内最大并发线程数。"
        )
        return out


class ActiveFilesSampler:
    """Per-second GET /api/v1/metrics poller collecting `active_files` (record-only).

    Runs on the same 1-second cadence as ServerCpuSampler, inside the trial
    window only. A failed or non-200 metrics request only increments
    `sample_errors` -- it never fails the trial and never affects CLEAN/DIRTY.
    The per-second series is returned verbatim in `series` so raw data survives
    in the per-round record; `metrics_after` handling is untouched.
    """

    def __init__(self, host: str, port: int, interval_sec: float = 1.0) -> None:
        self.host = host
        self.port = port
        self.interval_sec = max(0.2, float(interval_sec))
        self.samples: List[dict] = []
        self.sample_errors = 0
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _fetch_active_files(self) -> Optional[int]:
        try:
            conn = http.client.HTTPConnection(self.host, self.port, timeout=2.0)
            conn.request("GET", "/api/v1/metrics")
            resp = conn.getresponse()
            data = resp.read()
            conn.close()
            if resp.status != 200:
                return None
            m = json.loads(data.decode("utf-8"))
            af = m.get("active_files")
            return int(af) if af is not None else None
        except Exception:
            return None

    def _run(self) -> None:
        while not self._stop.wait(self.interval_sec):
            self._run_once_for_test()

    def _run_once_for_test(self) -> None:
        """Single poll cycle; lets the selfcheck drive the sampler without threads."""
        af = self._fetch_active_files()
        if af is None:
            self.sample_errors += 1
        else:
            self.samples.append({"ts_epoch_ms": int(time.time() * 1000), "active_files": af})

    def stop(self) -> dict:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=3)
        out: dict = {
            "sample_count": len(self.samples),
            "sample_errors": self.sample_errors,
            "interval_sec": self.interval_sec,
        }
        if self.samples:
            vals = [s["active_files"] for s in self.samples]
            out.update({"first": vals[0], "last": vals[-1], "min": min(vals), "max": max(vals)})
        else:
            out.update({"first": None, "last": None, "min": None, "max": None})
        out["series"] = list(self.samples)
        return out


class ClientCpuSampler:
    """Per-second CPU sampler for the bench CLIENT process tree (record-only).

    The tree is the driver parent plus all descendants (in process mode that is
    one process per write/read worker), resolved each tick by scanning
    /proc/*/stat ppid. Each member's utime+stime tick delta becomes a percent
    of one core (one core = 100%); the sample's `pct` is the tree total. If the
    driver root can no longer be read (bench exited mid-window), the tick only
    increments `sample_errors` -- it never fails the trial and never affects
    CLEAN/DIRTY.
    """

    def __init__(self, root_pid: int, interval_sec: float = 1.0, clk_tck: Optional[int] = None) -> None:
        self.root_pid = root_pid
        self.interval_sec = max(0.2, float(interval_sec))
        self.clk_tck = int(clk_tck) if clk_tck else get_clk_tck()
        self.samples: List[dict] = []
        self.sample_errors = 0
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._prev_pid_ticks: Dict[int, int] = None  # type: ignore[assignment]
        self._prev_now: Optional[float] = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> dict:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=3)
        return self.aggregate()

    def _run(self) -> None:
        while not self._stop.wait(self.interval_sec):
            self._sample_once()

    def _sample_once(self) -> None:
        now = time.monotonic()
        tree = read_pid_tree(self.root_pid)
        ticks_by_pid: Dict[int, int] = {}
        for pid in tree:
            t = read_pid_stat_ticks(pid)
            if t is not None:
                ticks_by_pid[pid] = t
        root_ok = self.root_pid in ticks_by_pid
        if self._prev_pid_ticks is None or self._prev_now is None:
            # baseline tick
            self._prev_pid_ticks = ticks_by_pid
            self._prev_now = now
            if not root_ok:
                self.sample_errors += 1
            return
        dt = now - self._prev_now
        total_pct = None
        proc_count = None
        if root_ok and dt >= 0.05:
            total_pct = 0.0
            proc_count = 0
            for pid, ticks in ticks_by_pid.items():
                prev = self._prev_pid_ticks.get(pid)
                if prev is None or ticks < prev:
                    continue  # new or reset pid: baseline it, no rate over the gap
                total_pct += 100.0 * (ticks - prev) / float(self.clk_tck) / dt
                proc_count += 1
            total_pct = round(total_pct, 2)
        if not root_ok:
            self.sample_errors += 1
        if total_pct is not None:
            self.samples.append({
                "ts_epoch_ms": int(time.time() * 1000),
                "proc_count": proc_count,
                "pct": total_pct,
            })
        self._prev_pid_ticks = ticks_by_pid
        self._prev_now = now

    def aggregate(self) -> dict:
        pcts = [s["pct"] for s in self.samples]
        counts = [s["proc_count"] for s in self.samples if s.get("proc_count")]
        out: dict = {
            "interval_sec": self.interval_sec,
            "sample_count": len(self.samples),
            "sample_errors": self.sample_errors,
            "proc_count": max(counts) if counts else 0,
            "proc_count_avg": round(sum(counts) / len(counts), 2) if counts else 0.0,
            "total_pct": {
                "avg": round(sum(pcts) / len(pcts), 2) if pcts else 0.0,
                "p95": round(percentile(pcts, 0.95), 2) if pcts else 0.0,
                "max": round(max(pcts), 2) if pcts else 0.0,
            },
            "busy_cores_avg": round(sum(pcts) / (100.0 * len(pcts)), 3) if pcts else 0.0,
            "samples": list(self.samples),
        }
        return out


class Interrupted(Exception):
    """Raised from signal handlers to abort a run cleanly and durably.

    Attributes filled in as the exception unwinds: signame (str), round (int),
    label (str), phase (str), partial_file (str or None).
    """

    def __init__(self, signum: Optional[int] = None) -> None:
        super().__init__(signum)
        self.signum = signum
        self.signame = "KeyboardInterrupt"
        if signum is not None:
            try:
                self.signame = signal.Signals(signum).name
            except ValueError:
                self.signame = str(signum)
        self.round: Optional[int] = None
        self.label: Optional[str] = None
        self.phase: Optional[str] = None
        self.partial_file: Optional[str] = None


def _signal_raise_handler(signum: int, frame: object) -> None:
    raise Interrupted(signum)


def install_signal_handlers() -> None:
    """Install SIGINT/SIGTERM handlers that raise Interrupted (main thread only)."""
    if threading.current_thread() is not threading.main_thread():
        return
    for name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, name, None)
        if sig is None:
            continue
        try:
            signal.signal(sig, _signal_raise_handler)
        except (OSError, ValueError):
            pass  # e.g. not in main thread / unsupported on this platform


def terminate_gracefully(proc: subprocess.Popen, term_timeout: float = 5.0) -> None:
    """SIGTERM first, then SIGKILL; reap the process either way."""
    if proc.poll() is not None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=term_timeout)
        return
    except Exception:
        pass
    try:
        proc.kill()
        proc.wait(timeout=3)
    except Exception:
        pass


def wait_for_load_gate(max_load_ratio: float, timeout_sec: int, poll_sec: int = 5) -> Tuple[float, bool]:
    # Interruptible: a signal handler raising Interrupted breaks out of the sleeps.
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
    rlast = r.get("last", {})
    ragg = r.get("agg", {})
    llast = rlast.get("latency", {})
    lagg = ragg.get("latency", {})
    qw = r.get("query_window", {}) or {}
    return {
        "write_pts_per_sec": float(w.get("throughput_pts_per_sec", 0.0)),
        "write_p50_ms": float(wlat.get("p50_ms", 0.0)),
        "write_p95_ms": float(wlat.get("p95_ms", 0.0)),
        "write_p99_ms": float(wlat.get("p99_ms", 0.0)),
        "write_max_ms": float(wlat.get("max_ms", 0.0)),
        "read_qps": float(r.get("qps", 0.0)),
        "read_p50_ms": float(rlat.get("p50_ms", 0.0)),
        "read_p99_ms": float(rlat.get("p99_ms", 0.0)),
        # Per-query-type read stats (totals above are kept unchanged and equal
        # the sum of the two parts; 0.0 fallback keeps old JSONs parseable).
        "read_last_qps": float(rlast.get("qps", 0.0)),
        "read_last_p50_ms": float(llast.get("p50_ms", 0.0)),
        "read_last_p99_ms": float(llast.get("p99_ms", 0.0)),
        "read_agg_qps": float(ragg.get("qps", 0.0)),
        "read_agg_p50_ms": float(lagg.get("p50_ms", 0.0)),
        "read_agg_p99_ms": float(lagg.get("p99_ms", 0.0)),
        # Query-window calibration (sliding default): data-time advance rate and
        # the window's max right end observed during the round.
        "data_time_rate_x": float(w.get("data_time_rate_x", 0.0)),
        "query_window_end_ts_max": float(qw.get("end_ts_max") or 0.0),
        "errors": float(w.get("errors", 0)) + float(r.get("errors", 0)),
        "rejected_items": float(w.get("rejected_items", 0)),
    }


def _write_partial_trial_json(
    out_dir: str,
    round_idx: int,
    label: str,
    started_at: str,
    phase: str,
    exc: Exception,
    monitor: Optional[NoiseMonitor],
    cpu_sampler: Optional[ServerCpuSampler],
    af_sampler: Optional[ActiveFilesSampler],
    client_sampler: Optional["ClientCpuSampler"],
) -> str:
    """Persist what a killed trial managed to collect (rNN_<label>.partial.json)."""
    partial: dict = {
        "round": round_idx,
        "label": label,
        "partial": True,
        "started_at": started_at,
        "phase": phase,
        "interrupt_reason": exc.signame if isinstance(exc, Interrupted) else "KeyboardInterrupt",
        "noise_partial": None,
        "server_cpu_partial": None,
        "active_files_partial": None,
        "client_cpu_partial": None,
    }
    if monitor is not None:
        partial["noise_partial"] = {
            "source": monitor.source,
            "wa_samples": list(monitor.samples_wa),
            "runq_samples": list(monitor.samples_r),
        }
    if cpu_sampler is not None:
        partial["server_cpu_partial"] = {
            "interval_sec": cpu_sampler.interval_sec,
            "clk_tck": cpu_sampler.clk_tck,
            "pinned_cpus": cpu_sampler.cpus,
            "samples": list(cpu_sampler.samples),
        }
    if af_sampler is not None:
        partial["active_files_partial"] = {
            "samples": list(af_sampler.samples),
            "sample_errors": af_sampler.sample_errors,
        }
    if client_sampler is not None:
        partial["client_cpu_partial"] = {
            "samples": list(client_sampler.samples),
            "sample_errors": client_sampler.sample_errors,
        }
    partial_path = os.path.join(out_dir, "r%02d_%s.partial.json" % (round_idx, label))
    atomic_write_text(partial_path, json.dumps(partial, indent=2, ensure_ascii=False))
    print(f"[interrupt] partial trial JSON saved -> {partial_path}", flush=True)
    return partial_path


def _post_admin_compact(port: int) -> dict:
    """POST /api/v1/admin/compact once; the 200 response is synchronous and
    carries the compaction stats (input/output files, rows dropped, peak mem)."""
    t0 = time.time()
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=120.0)
    try:
        conn.request("POST", "/api/v1/admin/compact", body=b"",
                     headers={"Content-Length": "0", "Connection": "close"})
        resp = conn.getresponse()
        body = resp.read()[:500].decode("utf-8", "replace")
        status = resp.status
    finally:
        try:
            conn.close()
        except Exception:
            pass
    return {"http_status": status, "elapsed_sec": round(time.time() - t0, 3), "response": body}


def _run_read_only_phase(
    args: argparse.Namespace,
    srv_pid: int,
    port: int,
    client_mode: str,
    bench_data: dict,
    out_dir: str,
    round_idx: int,
    label: str,
) -> dict:
    """E5 B/C scenario: read-only phase (writers=0) on the SAME server and data
    dir as the write phase that just finished. Optionally compacts once first
    (C). The aggregation query window is pinned to the write phase's final
    frontier so every reader scans the same span. Fresh samplers keep the
    read-phase attribution data separate from the write-phase numbers.
    """
    frontier = (bench_data.get("write") or {}).get("frontier_ts_ms")
    compaction = None
    if args.admin_compact_before_read:
        compaction = _post_admin_compact(port)
        print(f"[compact] http={compaction['http_status']} in {compaction['elapsed_sec']}s "
              f"resp={compaction['response'][:120]}", flush=True)
    readers_ro = args.readers_ro if args.readers_ro is not None else args.readers
    read_json_path = os.path.join(out_dir, "r%02d_%s_read.json" % (round_idx, label))
    bench_script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "perf_http_bench.py")
    read_cmd = [
        sys.executable, bench_script, "mixed",
        "--host", "127.0.0.1", "--port", str(port),
        "--writers", "0", "--readers", str(readers_ro),
        "--devices", str(args.devices),
        "--batch-rows", "100", "--fields", str(args.fields), "--step-ms", "100",
        "--duration", str(args.post_write_read_sec),
        "--client-mode", client_mode,
        "--query-window-mode", "sliding",
    ]
    if frontier:
        read_cmd += ["--query-end-ts", str(int(frontier))]
    read_cmd += ["--no-warmup", "--json-out", read_json_path]

    print(f"[read-only] {args.post_write_read_sec}s readers={readers_ro} mode={client_mode} "
          f"query_end_ts={frontier} compact_before={bool(compaction)}", flush=True)
    cpu_sampler = ServerCpuSampler(srv_pid, [], interval_sec=1.0)
    af_sampler = ActiveFilesSampler("127.0.0.1", port, interval_sec=1.0)
    t0 = time.time()
    proc = subprocess.Popen(
        wrap_cmd(read_cmd, args.client_cpus, False),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
    )
    client_sampler = ClientCpuSampler(proc.pid, interval_sec=1.0)
    cpu_sampler.start()
    af_sampler.start()
    client_sampler.start()
    try:
        _out, err = proc.communicate()
    finally:
        cpu_summary = cpu_sampler.stop()
        af_summary = af_sampler.stop()
        client_summary = client_sampler.stop()
    if proc.returncode != 0 or not os.path.exists(read_json_path):
        raise RuntimeError(
            f"read-only bench failed (rc={proc.returncode}): {(err or '').strip()}"
        )
    with open(read_json_path, "r", encoding="utf-8") as f:
        read_data = json.load(f)
    m_after = read_data.get("metrics_after") if isinstance(read_data.get("metrics_after"), dict) else {}
    return {
        "elapsed_sec": round(time.time() - t0, 2),
        "readers": readers_ro,
        "client_mode": read_data.get("client_mode"),
        "metrics": extract_key_metrics("b4", read_data),
        "active_files_after": m_after.get("active_files"),
        "json_file": os.path.basename(read_json_path),
        "compaction_before": compaction,
        "noise": {"server_cpu": cpu_summary, "active_files": af_summary, "client_cpu": client_summary},
    }


def run_single_trial(
    args: argparse.Namespace,
    round_idx: int,
    label: str,
    server_bin: str,
    data_dir: str,
    extra_server_args: List[str],
    out_dir: str,
    client_mode_override: Optional[str] = None,
) -> dict:
    ncpu = read_ncpu()
    client_mode = client_mode_override or args.client_mode
    started_at = datetime.now().astimezone().isoformat(timespec="seconds")
    phase = "gate_wait"
    load_before, gate_passed = wait_for_load_gate(args.max_load_ratio, args.gate_timeout)

    srv_proc: Optional[subprocess.Popen] = None
    monitor: Optional[NoiseMonitor] = None
    cpu_sampler: Optional[ServerCpuSampler] = None
    af_sampler: Optional[ActiveFilesSampler] = None
    client_sampler: Optional[ClientCpuSampler] = None
    bench_proc: Optional[subprocess.Popen] = None
    trial_json_path = os.path.join(out_dir, "r%02d_%s.json" % (round_idx, label))
    try:
        phase = "setup"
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

        print(f"\n=== Round {round_idx} [{label}] port={port} dir={data_dir} ===", flush=True)
        print(f"Server cmd: {' '.join(srv_cmd_wrapped)}", flush=True)

        srv_log_path = os.path.join(out_dir, "r%02d_%s_server.log" % (round_idx, label))
        phase = "server_start"
        with open(srv_log_path, "w", encoding="utf-8") as srv_log:
            srv_proc = subprocess.Popen(srv_cmd_wrapped, stdout=srv_log, stderr=subprocess.STDOUT)

        if not wait_server_healthy("127.0.0.1", port, timeout_sec=15.0):
            raise RuntimeError(f"Server failed health check on port {port} (see {srv_log_path})")

        phase = "warmup"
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
                "--client-mode",
                str(client_mode),
                "--json-out",
                trial_json_path,
            ]
            if args.files_target > 0:
                bench_cmd += ["--files-target", str(args.files_target)]

        phase = "bench"
        bench_cmd_wrapped = wrap_cmd(bench_cmd, args.client_cpus, False)
        monitor = NoiseMonitor()
        monitor.start()
        if args.server_cpus:
            try:
                pinned_cpus = parse_cpu_list(args.server_cpus)
            except ValueError as exc:
                print(
                    f"[server-cpu] WARNING: cannot parse --server-cpus {args.server_cpus!r} ({exc}); "
                    "per-core sampling disabled, process-level sampling still runs",
                    flush=True,
                )
                pinned_cpus = []
        else:
            pinned_cpus = []
        cpu_sampler = ServerCpuSampler(srv_proc.pid, pinned_cpus, interval_sec=1.0)
        cpu_sampler.start()
        af_sampler = ActiveFilesSampler("127.0.0.1", port, interval_sec=1.0)
        af_sampler.start()
        t0 = time.time()
        bench_proc = subprocess.Popen(
            bench_cmd_wrapped, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True
        )
        client_sampler = ClientCpuSampler(bench_proc.pid, interval_sec=1.0)
        client_sampler.start()
        try:
            bench_out, bench_err = bench_proc.communicate()
        except (Interrupted, KeyboardInterrupt):
            terminate_gracefully(bench_proc)
            raise
        elapsed = round(time.time() - t0, 2)
        noise = monitor.stop()
        monitor = None
        cpu_summary = cpu_sampler.stop()
        cpu_sampler = None
        af_summary = af_sampler.stop()
        af_sampler = None
        client_summary = client_sampler.stop()
        client_sampler = None
        load_after = round(read_loadavg_1m(), 2)
        vm_hwm_mb, vm_rss_mb = read_proc_vm_mb(srv_proc.pid)

        if bench_proc.returncode != 0 or not os.path.exists(trial_json_path):
            raise RuntimeError(
                f"Benchmark driver failed (rc={bench_proc.returncode}): {bench_err.strip()}"
            )

        with open(trial_json_path, "r", encoding="utf-8") as f:
            bench_data = json.load(f)

        metrics = extract_key_metrics(args.suite, bench_data)
        query_window_mode = None
        qw_data = (bench_data.get("read", {}) or {}).get("query_window") or {}
        if isinstance(qw_data, dict):
            query_window_mode = qw_data.get("mode")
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

        # E5 B/C: optional read-only phase on the same server and data dir
        # (writers=0, aggregation window pinned to the write frontier; optional
        # one-shot manual compaction first). Runs only for suite b4.
        read_only: Optional[dict] = None
        if args.post_write_read_sec > 0:
            read_only = _run_read_only_phase(
                args, srv_proc.pid, port, client_mode, bench_data, out_dir, round_idx, label
            )
            print(
                f"[read-only] read_p50={read_only['metrics'].get('read_p50_ms')}ms "
                f"read_p99={read_only['metrics'].get('read_p99_ms')}ms "
                f"qps={read_only['metrics'].get('read_qps')} "
                f"errors={int(read_only['metrics'].get('errors', 0))}",
                flush=True,
            )

        noise_with_server_cpu = dict(noise)
        # Record-only attribution data; CLEAN/DIRTY rules above are unchanged.
        noise_with_server_cpu["server_cpu"] = cpu_summary
        noise_with_server_cpu["active_files"] = af_summary
        noise_with_server_cpu["client_cpu"] = client_summary

        trial_record = {
            "round": round_idx,
            "label": label,
            "elapsed_sec": elapsed,
            "client_mode": bench_data.get("client_mode"),
            "query_window_mode": query_window_mode,
            "load1_before": load_before,
            "load1_after": load_after,
            "load1_delta": load_delta,
            "noise": noise_with_server_cpu,
            "vm_hwm_mb": vm_hwm_mb,
            "vm_rss_mb": vm_rss_mb,
            "active_files": active_files,
            "dirty": len(dirty_reasons) > 0,
            "dirty_reasons": dirty_reasons,
            "metrics": metrics,
            "read_only": read_only,
            "json_file": os.path.basename(trial_json_path),
        }
        status_tag = "DIRTY" if trial_record["dirty"] else "CLEAN"
        print(
            f"Result [{status_tag}] r{round_idx:02d}/{label}: metrics={metrics} "
            f"wa_max={noise['wa_max_pct']}% load={load_before}->{load_after} VmHWM={vm_hwm_mb}MiB "
            f"srv_cpu_avg={cpu_summary['proc']['avg_pct']}% max={cpu_summary['proc']['max_pct']}%",
            flush=True,
        )
        return trial_record
    except (Interrupted, KeyboardInterrupt) as exc:
        exc.partial_file = _write_partial_trial_json(
            out_dir, round_idx, label, started_at, phase, exc, monitor, cpu_sampler, af_sampler, client_sampler
        )
        exc.round = round_idx
        exc.label = label
        exc.phase = phase
        raise
    finally:
        if monitor is not None:
            try:
                monitor.stop()
            except Exception:
                pass
        if cpu_sampler is not None:
            try:
                cpu_sampler.stop()
            except Exception:
                pass
        if af_sampler is not None:
            try:
                af_sampler.stop()
            except Exception:
                pass
        if client_sampler is not None:
            try:
                client_sampler.stop()
            except Exception:
                pass
        if srv_proc is not None:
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
    lines.append(
        f"> 试验进度：{summary.get('trials_done', len(trials))}/{summary.get('trials_planned', args.rounds * 2)} 完成。"
    )
    if summary.get("interrupted"):
        it = summary["interrupted"]
        lines.append(
            f"> **状态：已中断** 于第 {it.get('round')} 轮 `{it.get('label')}`（phase=`{it.get('phase')}`，reason=`{it.get('reason')}`，"
            f"部分结果见 `{it.get('partial_json') or '无'}`）。本文件只汇总已完成试验。"
        )
    if summary.get("error"):
        err = summary["error"]
        lines.append(
            f"> **状态：出错** 于第 {err.get('round')} 轮 `{err.get('label')}`：{err.get('error')}"
        )
    lines.append("")
    lines.append("## 1. 实验配置与隔离参数")
    lines.append("")
    lines.append(f"- **Suite / Mode**: `{args.suite}` / `{args.mode}`（交错顺序 `{l_a} -> {l_b}` × {args.rounds} 轮）")
    lines.append(f"- **CPU 核绑定**: Server=`{args.server_cpus or 'unpinned'}`, Client=`{args.client_cpus or 'unpinned'}`（宿主机总核数 `{read_ncpu()}`）")
    lines.append(f"- **客户端模式**: `client_mode={getattr(args, 'client_mode', 'process')}`（b4 mixed：process=每 worker 独立进程，thread=单进程 GIL 共享，用于量化客户端放大）")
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
        lines.append("| 轮次 | 组别 | 写吞吐 (pts/s) | 写 P99 (ms) | 读 QPS | 读 P99 (ms) | 读LAST P99 (ms) | 读AGG P99 (ms) | 窗口 | 数据时间倍率 | 窗口右端 max (ms) | wa_max (%) | load1 (前→后) | VmHWM (MiB) | 状态 |")
        lines.append("|---:|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---|---:|---|")
        for t in trials:
            m = t["metrics"]
            st = "CLEAN" if not t["dirty"] else f"DIRTY ({'; '.join(t['dirty_reasons'])})"
            lines.append(
                f"| {t['round']} | `{t['label']}` | {m['write_pts_per_sec']:,.1f} | "
                f"{m['write_p99_ms']:.2f} | {m['read_qps']:,.1f} | {m['read_p99_ms']:.2f} | "
                f"{m.get('read_last_p99_ms', 0.0):.2f} | {m.get('read_agg_p99_ms', 0.0):.2f} | "
                f"{t.get('query_window_mode') or '-'} | {m.get('data_time_rate_x', 0.0):,.1f} | "
                f"{m.get('query_window_end_ts_max', 0.0):,.0f} | "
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
        else [
            "write_pts_per_sec", "write_p50_ms", "write_p95_ms", "write_p99_ms",
            "read_qps", "read_p50_ms", "read_p99_ms",
            "read_last_qps", "read_last_p50_ms", "read_last_p99_ms",
            "read_agg_qps", "read_agg_p50_ms", "read_agg_p99_ms",
            "data_time_rate_x",
        ]
    )
    # With zero completed trials (initial/incremental placeholder summary) the
    # aggregates have no metric entries yet; render only what exists.
    keys = [k for k in keys if k in ca]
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

    lines.append("## 4. 服务端 CPU 采样口径（仅记录归因用，不参与 CLEAN/DIRTY 判定）")
    lines.append("")
    lines.append(
        "- `noise.server_cpu.proc.avg/p95/max_pct`：服务端进程总占用，由 `/proc/<pid>/stat` 的 utime+stime "
        "逐秒差分除以采样间隔得出，**一个核 = 100%**（多线程可超过 100%）；`busy_cores_avg/max` 为换算成忙碌核数的值（= pct/100）。"
    )
    lines.append(
        "- `noise.server_cpu.cores.<N>.avg/max_pct`：所绑各核（`--server-cpus`，支持 `1,5,6,7`、`0-7`、`0-2,6`）的忙碌率，"
        "由 `/proc/stat` 的 `cpu<N>` 行逐秒差分得出；busy = user+nice+system+irq+softirq+steal（**不含 idle 与 iowait**），"
        "分母为同 8 个字段的差分之和。"
    )
    lines.append(
        "- `noise.server_cpu.thread_last_cpu_avg_share`（可选）：服务端各线程按 `/proc/<pid>/task/<tid>/stat` "
        "第 39 字段（processor）**最后一次运行所在核**的近似占比——采样时刻快照，非逐线程利用率。"
    )
    lines.append(
        "- 每秒原始样本保存在 `summary.json` 各试验的 `noise.server_cpu.samples`（含 `ts_epoch_ms`）。"
        "归因口径（E5）：服务端 CPU 接近所绑核数 × 100% → CPU 饱和；CPU 明显未打满但读延迟仍高 → 引擎内竞争。"
    )
    lines.append(
        "- `noise.active_files`：试验窗口内每秒请求一次 `GET /api/v1/metrics` 取 `active_files`（与 CPU 采样同一节拍，仅记录）。"
        "字段：`sample_count` / `sample_errors`（请求失败只计数，不影响试验与 CLEAN/DIRTY）／`first` / `last` / `min` / `max`；"
        "逐秒原始序列在 `noise.active_files.series`（含 `ts_epoch_ms`）。"
    )
    lines.append(
        "- `noise.server_cpu.threads`：服务端按线程采样（每秒读 `/proc/<pid>/task/<tid>/stat` 的 utime+stime 差分 + `comm`，一个核 = 100%）。"
        "有名线程按 `comm` 归组（内核截断 15 字符：`rexdb-wal-committer`→`rexdb-wal-commit`、`rexdb-http-worker-N`→`rexdb-http-work`）；"
        "`comm` 等于进程名的线程归为 unnamed——**基线版本里周期 Compaction 的维护线程与 accept 循环线程没有命名，无法按名与主线程区分**；"
        "某个无名线程占用高时，结合它是否只在 Compaction 周期出现来判断（这是推测，不是实测）。"
        "`by_name[name].avg/max_pct` 为该组线程的合计占用，`count` 为组内最大并发线程数；`unnamed` 逐线程列出（tid、是否主线程、avg/max）。"
        "逐秒原始样本在 `noise.server_cpu.samples[*].threads`。"
    )
    lines.append(
        "- `noise.client_cpu`：压测客户端进程树（驱动父进程 + 全部子进程，进程模式下即每个写/读 worker）每秒的合计 CPU（一个核 = 100%）。"
        "字段：`proc_count`（树内最大进程数）/ `total_pct.avg/p95/max` / `busy_cores_avg` / `samples`（逐秒原始值）；"
        "根进程不可读只计 `sample_errors`。**E5 用法：服务端总占用接近所绑核数 × 100% → CPU 饱和；`rexdb-flusher` 或无名线程（维护）接近 100% → "
        "主要是刷盘或 Compaction 在占 CPU；客户端 CPU 接近其核数 × 100% 说明客户端自己成了瓶颈，读延迟数字不可信。**"
        "以上采样均只记录，不参与 CLEAN/DIRTY 判定。"
    )
    thread_trials = [t for t in trials if isinstance(t.get("noise", {}).get("server_cpu", {}).get("threads"), dict)]
    if thread_trials:
        lines.append("")
        lines.append("| 轮次 | 组别 | 线程样本数 | 有名组 avg/max (%) | unnamed 线程 avg/max (%) |")
        lines.append("|---:|---|---:|---|---|")
        for t in thread_trials:
            th = t["noise"]["server_cpu"]["threads"]
            named = "; ".join(
                "%s:%g/%g(x%d)" % (name, v["avg_pct"], v["max_pct"], v["count"])
                for name, v in th.get("by_name", {}).items()
            ) or "-"
            unnamed = "; ".join(
                "%s%s:%g/%g" % (row["tid"], "(main)" if row["is_main"] else "", row["avg_pct"], row["max_pct"])
                for row in th.get("unnamed", [])
            ) or "-"
            lines.append(f"| {t['round']} | `{t['label']}` | {th.get('sample_count', 0)} | {named} | {unnamed} |")
    af_trials = [t for t in trials if isinstance(t.get("noise", {}).get("active_files"), dict)]
    if af_trials:
        lines.append("")
        lines.append("| 轮次 | 组别 | af 样本数 | af 采样错误 | af min/max | af first/last |")
        lines.append("|---:|---|---:|---:|---|---|")
        for t in af_trials:
            af = t["noise"]["active_files"]
            lines.append(
                f"| {t['round']} | `{t['label']}` | {af['sample_count']} | {af['sample_errors']} | "
                f"{af['min']}/{af['max']} | {af['first']}/{af['last']} |"
            )
    cpu_trials = [t for t in trials if isinstance(t.get("noise", {}).get("server_cpu"), dict)]
    if cpu_trials:
        lines.append("")
        lines.append("| 轮次 | 组别 | 样本数 | 进程 avg (%) | 进程 p95 (%) | 进程 max (%) | 忙碌核 avg/max | 各核 avg/max (%) |")
        lines.append("|---:|---|---:|---:|---:|---:|---|---|")
        for t in cpu_trials:
            sc = t["noise"]["server_cpu"]
            p = sc["proc"]
            cores_txt = (
                "; ".join("%s:%g/%g" % (cid, v["avg_pct"], v["max_pct"]) for cid, v in sc.get("cores", {}).items())
                or "-"
            )
            lines.append(
                f"| {t['round']} | `{t['label']}` | {sc['sample_count']} | {p['avg_pct']} | "
                f"{p['p95_pct']} | {p['max_pct']} | {p['busy_cores_avg']}/{p['busy_cores_max']} | {cores_txt} |"
            )
    lines.append("")
    return "\n".join(lines)


def write_summary(
    args: argparse.Namespace,
    labels: Tuple[str, str],
    trials: List[dict],
    out_dir: str,
    complete: bool,
    interrupted: Optional[dict] = None,
    error: Optional[dict] = None,
) -> Tuple[str, str, str]:
    """Build and atomically rewrite summary.json + summary.md (incremental durability)."""
    l_a, l_b = labels
    metric_keys = list(trials[0]["metrics"].keys()) if trials else []
    trials_a = [t for t in trials if t["label"] == l_a]
    trials_b = [t for t in trials if t["label"] == l_b]
    summary: dict = {
        "config": vars(args),
        "host_ncpu": read_ncpu(),
        "complete": complete,
        "trials_done": len(trials),
        "trials_planned": getattr(args, "_trials_planned", None) or args.rounds * 2,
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
    if interrupted is not None:
        summary["interrupted"] = interrupted
    if error is not None:
        summary["error"] = error

    summary_json_path = os.path.join(out_dir, "summary.json")
    atomic_write_text(summary_json_path, json.dumps(summary, indent=2, ensure_ascii=False))
    md_text = render_markdown(args, labels, trials, summary)
    summary_md_path = os.path.join(out_dir, "summary.md")
    atomic_write_text(summary_md_path, md_text)
    return summary_json_path, summary_md_path, md_text


def run_all_trials(
    args: argparse.Namespace, arms: List[tuple]
) -> Tuple[List[dict], Optional[dict], Optional[dict], str]:
    """Run the interleaved schedule with incremental summary persistence.

    Returns (trials, interrupted_info, error_info, last_md_text). On SIGINT/SIGTERM
    the run stops cleanly, keeps the interrupted trial's partial JSON, writes a
    final summary with an `interrupted` marker, and the caller exits non-zero.
    """
    # --arms may filter to a single arm (E5 groups B/C run process-mode only):
    # the summary writers unpack exactly two labels, so repeat the one label
    # (its column pair and diff then describe the same arm -- cosmetic only).
    if len(arms) == 2:
        labels = (arms[0][0], arms[1][0])
    else:
        labels = (arms[0][0], arms[0][0])
        args._trials_planned = len(arms) * args.rounds
    schedule = [(r, arm) for r in range(1, args.rounds + 1) for arm in arms]
    trials: List[dict] = []
    interrupted_info: Optional[dict] = None
    error_info: Optional[dict] = None
    md_text = ""
    install_signal_handlers()
    # Placeholder summary before the first trial: an interrupt during trial 1
    # (the old failure mode of the r2 archive) still leaves a valid summary.json.
    _, _, md_text = write_summary(args, labels, trials, args.out_dir, complete=False)
    try:
        for round_idx, (label, sbin, ddir, extra, cm_override) in schedule:
            rec = run_single_trial(args, round_idx, label, sbin, ddir, extra, args.out_dir,
                                   client_mode_override=cm_override)
            trials.append(rec)
            _, _, md_text = write_summary(args, labels, trials, args.out_dir, complete=False)
    except (Interrupted, KeyboardInterrupt) as exc:
        last_completed = {"round": trials[-1]["round"], "label": trials[-1]["label"]} if trials else None
        reason = exc.signame if isinstance(exc, Interrupted) else "KeyboardInterrupt"
        if getattr(exc, "round", None) is not None:
            # Interrupted inside a trial: its partial JSON was already written.
            interrupted_info = {
                "round": exc.round,
                "label": exc.label,
                "phase": exc.phase,
                "reason": reason,
                "partial_json": exc.partial_file,
                "last_completed": last_completed,
                "trials_done": len(trials),
            }
        else:
            # Interrupted between trials: point at the trial that never started.
            if len(trials) < len(schedule):
                nxt_round, nxt_arm = schedule[len(trials)]
                interrupted_info = {
                    "round": nxt_round,
                    "label": nxt_arm[0],
                    "phase": "between_trials",
                    "reason": reason,
                    "partial_json": None,
                    "last_completed": last_completed,
                    "trials_done": len(trials),
                }
            else:
                interrupted_info = {
                    "round": None,
                    "label": None,
                    "phase": "after_last_trial",
                    "reason": reason,
                    "partial_json": None,
                    "last_completed": last_completed,
                    "trials_done": len(trials),
                }
        print(
            f"[interrupt] stopping after {len(trials)} completed trial(s); "
            f"interrupted round={interrupted_info['round']} label={interrupted_info['label']} "
            f"phase={interrupted_info['phase']} reason={interrupted_info['reason']}",
            flush=True,
        )
        _, _, md_text = write_summary(
            args, labels, trials, args.out_dir, complete=False, interrupted=interrupted_info
        )
    except Exception as exc:
        failed = schedule[len(trials)] if len(trials) < len(schedule) else (None, (None, None, None, None))
        error_info = {
            "round": failed[0],
            "label": failed[1][0],
            "error": "%s: %s" % (type(exc).__name__, exc),
        }
        print(f"[error] trial failed: {error_info['error']}; summary updated with error marker.", flush=True)
        _, _, md_text = write_summary(
            args, labels, trials, args.out_dir, complete=False, error=error_info
        )
        raise
    else:
        _, _, md_text = write_summary(args, labels, trials, args.out_dir, complete=True)
        print("\n[done] all trials complete.", flush=True)
    return trials, interrupted_info, error_info, md_text


def main() -> int:
    parser = argparse.ArgumentParser(description="RexDB Shared-Host Denoised Benchmark Runner")


def main() -> None:
    parser = argparse.ArgumentParser(description="RexDB Shared-Host Denoised Benchmark Runner")
    parser.add_argument("--suite", choices=["b2", "b4"], required=True, help="Benchmark suite (b2=ingest KA, b4=mixed RW)")
    parser.add_argument("--mode", choices=["dual-media", "ab-bins", "shm-only"], default="dual-media",
                        help="dual-media = /dev/shm vs real disk; ab-bins = two server "
                             "binaries; shm-only = single memory-disk dir, thread-mode vs "
                             "process-mode client comparison (suite b4 only, E5 group A)")
    parser.add_argument("--arms", default=None,
                        help="Comma-separated arm-label substrings to keep (default: all arms). "
                             "E.g. '--arms shm-process' runs only the process-mode arm of shm-only "
                             "mode (E5 groups B/C, which compare write concurrency / file tiers in "
                             "process mode and do not need the thread arm).")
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
    parser.add_argument("--server-extra-args", default="",
                        help="Extra server CLI args appended verbatim to every server start "
                             "(shlex-split; e.g. '--compact-interval-secs 0' for E5 group C)")
    parser.add_argument("--files-target", type=int, default=0,
                        help="b4: stop the write phase once /health active_files >= N "
                             "(0 = run the full --duration; E5 group C files tier)")
    parser.add_argument("--post-write-read-sec", type=int, default=0,
                        help="b4: after the write phase, run a read-only phase (writers=0) "
                             "of N seconds on the SAME server and data dir, window pinned "
                             "to the write frontier (E5 groups B/C; 0 = disabled)")
    parser.add_argument("--readers-ro", type=int, default=None,
                        help="Reader count for the read-only phase (default: same as --readers)")
    parser.add_argument("--admin-compact-before-read", action="store_true",
                        help="b4: POST /api/v1/admin/compact once before the read-only phase "
                             "(E5 group C; requires --post-write-read-sec > 0)")

    # Isolation & gating
    parser.add_argument("--server-cpus", default=None, help="Server pinning CPU list for taskset, e.g. '0-7', '1,5,6,7', '0-2,6'")
    parser.add_argument("--client-cpus", default=None, help="Client pinning CPU list for taskset, e.g. '8-11'")
    parser.add_argument("--auto-pin", action="store_true", help="Auto-detect least busy disjoint CPUs via /proc/stat")
    parser.add_argument("--auto-pin-server-cpus", type=int, default=4, help="Server core count used by --auto-pin selection (default 4)")
    parser.add_argument("--auto-pin-client-cpus", type=int, default=4, help="Client core count used by --auto-pin selection (default 4)")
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
    parser.add_argument(
        "--client-mode",
        choices=["process", "thread"],
        default="process",
        help="B4 mixed client architecture passed to perf_http_bench.py "
             "(default process, matching the driver's own default)",
    )

    args = parser.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)

    if args.mode == "shm-only" and args.suite != "b4":
        raise SystemExit("--mode shm-only compares client architectures and applies to --suite b4 only")
    if args.post_write_read_sec > 0 and args.suite != "b4":
        raise SystemExit("--post-write-read-sec applies to --suite b4 only")
    if args.admin_compact_before_read and args.post_write_read_sec <= 0:
        raise SystemExit("--admin-compact-before-read requires --post-write-read-sec > 0")

    if args.auto_pin and not (args.server_cpus or args.client_cpus):
        args.server_cpus, args.client_cpus = auto_select_cpus(
            args.auto_pin_server_cpus, args.auto_pin_client_cpus
        )
        print(f"[auto-pin] selected server_cpus={args.server_cpus}, client_cpus={args.client_cpus}", flush=True)

    base_extra = shlex.split(args.server_extra_args) if args.server_extra_args else []
    if args.mode == "dual-media":
        arms = [
            ("shm", args.server_bin, args.shm_dir, list(base_extra), None),
            ("disk", args.server_bin, args.disk_dir, list(base_extra), None),
        ]
    elif args.mode == "ab-bins":
        if not args.server_bin_a or not args.server_bin_b:
            raise SystemExit("ab-bins mode requires --server-bin-a and --server-bin-b")
        arms = [
            (args.label_a, args.server_bin_a, os.path.join(args.work_dir, args.label_a), list(base_extra), None),
            (args.label_b, args.server_bin_b, os.path.join(args.work_dir, args.label_b), list(base_extra), None),
        ]
    else:  # shm-only: same memory-disk dir for both arms (each round rebuilds it);
        # the compared variable is the client architecture (thread vs process).
        arms = [
            ("shm-thread", args.server_bin, args.shm_dir, list(base_extra), "thread"),
            ("shm-process", args.server_bin, args.shm_dir, list(base_extra), "process"),
        ]

    if args.arms:
        wanted = [s.strip() for s in args.arms.split(",") if s.strip()]
        arms = [a for a in arms if any(w in a[0] for w in wanted)]
        if not arms:
            raise SystemExit(f"--arms {args.arms!r} matched no arm labels")
        print(f"[arms] filtered to: {[a[0] for a in arms]}", flush=True)

    trials, interrupted, error, md_text = run_all_trials(args, arms)

    print("\n" + md_text, flush=True)
    print(f"Saved summary JSON -> {os.path.join(args.out_dir, 'summary.json')}", flush=True)
    print(f"Saved summary MD   -> {os.path.join(args.out_dir, 'summary.md')}", flush=True)

    if interrupted is not None:
        reason = interrupted.get("reason", "")
        if reason in ("SIGINT", "KeyboardInterrupt"):
            return 130
        if reason == "SIGTERM":
            return 143
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
