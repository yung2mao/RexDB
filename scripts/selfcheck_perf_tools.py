#!/usr/bin/env python3
"""
Self-check for the S1-hardened perf tooling (runner CPU sampling & durability,
bench failure recording). Runs on Windows too: /proc readers are replaced with
fake in-memory text, subprocesses are not spawned, no server is needed.

Usage: python scripts/selfcheck_perf_tools.py
Exit code 0 = all checks passed; 1 = at least one check failed.

Checks:
  1. parse_cpu_list: '1,5,6,7' / '0-7' / '0-2,6' / malformed inputs.
  2. ServerCpuSampler math on fake /proc/<pid>/stat + /proc/stat snapshots
     (process %, busy-core conversion, per-core busy %, thread last-CPU counts,
     re-baseline after an unreadable sample).
  3. FailureRecorder + classify_failure (bench): categories, 100-record cap,
     failures_total / failures_truncated, per-op counts == errors invariant,
     multiprocess-style merge.
  4. Runner summary durability with monkeypatched trials: incremental
     summary.json rewrites, `complete: false`, simulated Ctrl-C (Interrupted)
     -> partial JSON + `interrupted` marker; a full run ends `complete: true`.
"""

import json
import os
import shutil
import socket
import sys
import tempfile
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import perf_shared_host_runner as runner  # noqa: E402
import perf_http_bench as bench  # noqa: E402

FAILURES = []


def check(name: str, cond: bool, detail: str = "") -> None:
    if cond:
        print("PASS  %s" % name)
    else:
        print("FAIL  %s  %s" % (name, detail))
        FAILURES.append(name)


# --- 1. parse_cpu_list -------------------------------------------------------
def check_parse_cpu_list() -> None:
    check("cpu_list '1,5,6,7'", runner.parse_cpu_list("1,5,6,7") == [1, 5, 6, 7])
    check("cpu_list '0-7'", runner.parse_cpu_list("0-7") == list(range(8)))
    check("cpu_list '0-2,6'", runner.parse_cpu_list("0-2,6") == [0, 1, 2, 6])
    check("cpu_list spaces", runner.parse_cpu_list(" 1, 5 ,6,7 ") == [1, 5, 6, 7])
    check("cpu_list dedup", runner.parse_cpu_list("3,3,1") == [1, 3])
    try:
        runner.parse_cpu_list("7-3")
        check("cpu_list reversed-range raises", False)
    except ValueError:
        check("cpu_list reversed-range raises", True)
    try:
        runner.parse_cpu_list(" , ,")
        check("cpu_list empty raises", False)
    except ValueError:
        check("cpu_list empty raises", True)


# --- 2. ServerCpuSampler on fake /proc text ----------------------------------
FAKE_PID_STAT_T1 = (
    "12345 (rexdb server) S 1 1 1 0 -1 4194560 100 0 0 0 "
    "1000 500 0 0 12 3 0 0 0 0\n"
)
# utime+stime delta of 25 ticks between samples (1000+500 -> 1012+513)
FAKE_PID_STAT_T2 = (
    "12345 (rexdb server) S 1 1 1 0 -1 4194560 100 0 0 0 "
    "1012 513 0 0 12 3 0 0 0 0\n"
)


def make_fake_core_stat(step_busy: int, step_total: int, first: bool):
    """Two /proc/stat snapshots; each pinned core gains step_busy busy ticks of
    step_total total ticks per interval."""
    def core_block(base: int) -> str:
        lines = []
        for cid in range(4):
            busy = base + cid * 10
            idle = (base * 2 + cid * 5)  # idle + iowait filler
            # user nice system idle iowait irq softirq steal
            lines.append(
                "cpu%d %d %d %d %d %d %d %d %d %d %d"
                % (
                    cid,
                    busy - 20,
                    10,
                    10,
                    idle,
                    5,
                    busy - 20,  # irq
                    0,          # softirq (kept small)
                    0,          # steal
                    0,
                    0,
                )
            )
        return "\n".join(lines) + "\n"

    def _read_stat_core_ticks() -> dict:
        # busy = user+nice+system+irq+softirq+steal
        # We construct so that busy sums are deterministic:
        #   user=busy-20, nice=10, system=10, irq=busy-20, softirq=0, steal=0
        #   -> busy_sum = 2*busy - 20 + 20 = 2*busy ... (depends on base)
        raise NotImplementedError  # replaced below

    return _read_stat_core_ticks  # unused; see build_reader below


def build_fake_readers(t_index: int):
    """Return reader functions producing snapshot t_index (1 or 2).

    Core accounting (per core): user = U, nice = N, system = S, irq = I,
    softirq = F, steal = T; idle = D, iowait = W.
    busy = U+N+S+I+F+T ; total = busy + D + W.
    Snapshot 2 adds per core: U+=30, N+=0, S+=10, I+=0, F+=10, T+=0 (busy += 50)
    and D += 30, W += 20 (total += 100) -> busy ratio = 50/100 = 50%.
    """
    def cpu_block(t: int) -> str:
        lines = ["cpu  0 0 0 0 0 0 0 0 0 0"]
        for cid in range(6):
            u = 1000 + cid * 100 + (30 if t == 2 else 0)
            n = 50
            s = 200 + (10 if t == 2 else 0)
            d = 5000 + cid * 7 + (30 if t == 2 else 0)
            w = 100 + (20 if t == 2 else 0)
            irq = 300
            sfq = 400 + (10 if t == 2 else 0)
            stl = 0
            lines.append(
                "cpu%d %d %d %d %d %d %d %d %d 0 0" % (cid, u, n, s, d, w, irq, sfq, stl)
            )
        return "\n".join(lines) + "\n"

    def read_stat_core_ticks():
        text = cpu_block(t_index)
        out = {}
        for line in text.splitlines():
            if line.startswith("cpu") and not line.startswith("cpu "):
                parts = line.split()
                cid = int(parts[0][3:])
                vals = [int(x) for x in parts[1:9]]
                busy = vals[0] + vals[1] + vals[2] + vals[5] + vals[6] + vals[7]
                out[cid] = (busy, sum(vals))
        return out

    def read_pid_stat_ticks(pid):
        return (1500 if t_index == 1 else 1525)  # utime+stime, delta = 25 ticks

    def read_pid_thread_last_cpu(pid):
        return {0: 3, 2: 1} if t_index == 2 else {0: 2, 2: 2}

    return read_stat_core_ticks, read_pid_stat_ticks, read_pid_thread_last_cpu


class FakeTime:
    """Stands in for the `time` module inside the runner (monotonic/time only)."""

    def __init__(self, start: float) -> None:
        self.now = start

    def monotonic(self) -> float:
        return self.now

    def time(self) -> float:
        return 1_766_000_000.0 + self.now

    def advance(self, dt: float) -> None:
        self.now += dt


def check_sampler() -> None:
    saved = (
        runner.read_stat_core_ticks,
        runner.read_pid_stat_ticks,
        runner.read_pid_thread_last_cpu,
        runner.time,
    )
    fake_time = FakeTime(1000.0)
    try:
        # Snapshot 1 -> establishes the baseline (no samples emitted yet).
        r1 = build_fake_readers(1)
        runner.read_stat_core_ticks, runner.read_pid_stat_ticks = r1[0], r1[1]
        runner.read_pid_thread_last_cpu = r1[2]
        runner.time = fake_time
        sampler = runner.ServerCpuSampler(12345, [1, 2, 5], clk_tck=100)
        sampler._sample_once()
        check("sampler baseline emits no sample", len(sampler.samples) == 0)

        # Snapshot 2, 1.0s later: proc +25 ticks / clk_tck 100 / dt 1s -> 25%.
        r2 = build_fake_readers(2)
        runner.read_stat_core_ticks, runner.read_pid_stat_ticks = r2[0], r2[1]
        runner.read_pid_thread_last_cpu = r2[2]
        fake_time.advance(1.0)
        sampler._sample_once()
        check("sampler emits 1 sample", len(sampler.samples) == 1)
        s = sampler.samples[0]
        check("sampler proc_cpu_pct == 25.0", s["proc_cpu_pct"] == 25.0, str(s))
        check("sampler proc_busy_cores == 0.25", s["proc_busy_cores"] == 0.25)
        # per-core busy: snapshot delta busy=+50 of total=+100 -> 50% for pinned cores
        check("sampler cores_pct pinned 50%", s["cores_pct"] == {"1": 50.0, "2": 50.0, "5": 50.0}, str(s["cores_pct"]))
        check(
            "sampler thread counts present",
            s.get("thread_last_cpu_counts") == {"0": 3, "2": 1},
            str(s.get("thread_last_cpu_counts")),
        )

        # Unreadable /proc/<pid>/stat -> re-baseline, no bogus rate over the gap.
        runner.read_pid_stat_ticks = lambda pid: None
        fake_time.advance(1.0)
        sampler._sample_once()
        n_after_gap = len(sampler.samples)
        check("sampler gap emits no sample", n_after_gap == 1)
        # Next readable snapshot: the FIRST read after a gap only re-baselines
        # (no rate over an unknown gap); the second one emits 0% (same ticks).
        r3 = build_fake_readers(2)
        runner.read_stat_core_ticks, runner.read_pid_stat_ticks = r3[0], r3[1]
        runner.read_pid_thread_last_cpu = r3[2]
        fake_time.advance(1.0)
        sampler._sample_once()  # re-baseline, no sample
        fake_time.advance(1.0)
        sampler._sample_once()  # emits 0%
        check(
            "sampler resumes after gap at 0% (re-baselined)",
            len(sampler.samples) == 2 and sampler.samples[1]["proc_cpu_pct"] == 0.0,
            str(sampler.samples[-1] if len(sampler.samples) > 1 else None),
        )

        agg = sampler.stop()
        check("sampler aggregate sample_count", agg["sample_count"] == 2)
        check(
            "sampler aggregate proc avg 12.5",
            agg["proc"]["avg_pct"] == 12.5,
            str(agg["proc"]),
        )
        check(
            "sampler aggregate proc p95/max",
            agg["proc"]["max_pct"] == 25.0 and agg["proc"]["p95_pct"] == 23.75,
            str(agg["proc"]),
        )
        check(
            "sampler aggregate busy_cores max 0.25",
            agg["proc"]["busy_cores_max"] == 0.25,
            str(agg["proc"]),
        )
        check(
            "sampler aggregate cores avg/max",
            agg["cores"]["1"]["avg_pct"] == 25.0 and agg["cores"]["1"]["max_pct"] == 50.0,
            str(agg["cores"]),
        )
        check(
            "sampler thread share note",
            agg.get("thread_last_cpu_avg_share", {}).get("1") is not None
            and "approximation" in agg.get("note", ""),
            str(agg.get("thread_last_cpu_avg_share")),
        )
        check(
            "sampler stop() includes raw samples",
            isinstance(agg.get("samples"), list) and len(agg["samples"]) == 2,
        )
    finally:
        (
            runner.read_stat_core_ticks,
            runner.read_pid_stat_ticks,
            runner.read_pid_thread_last_cpu,
            runner.time,
        ) = saved


# --- 3. bench failure recording ----------------------------------------------
def check_failure_recording() -> None:
    check("classify socket.timeout", bench.classify_failure(0, socket.timeout("timed out")) == "timeout")
    check("classify TimeoutError", bench.classify_failure(0, TimeoutError()) == "timeout")
    check(
        "classify ConnectionResetError",
        bench.classify_failure(0, ConnectionResetError("reset")) == "conn_reset",
    )
    check(
        "classify RemoteDisconnected",
        bench.classify_failure(0, bench.http.client.RemoteDisconnected("rd")) == "conn_reset",
    )
    check(
        "classify ConnectionRefusedError",
        bench.classify_failure(0, ConnectionRefusedError("refused")) == "conn_refused",
    )
    check("classify http 404", bench.classify_failure(404, None) == "http_4xx")
    check("classify http 503", bench.classify_failure(503, None) == "http_5xx")
    check("classify verify-mismatch (200)", bench.classify_failure(200, None) == "other")

    rec = bench.make_failure_record("write", 503, None, b'{"error":"overloaded"}\n')
    check("record fields", rec["op"] == "write" and rec["http_status"] == 503 and rec["exception"] is None)
    check("record detail sanitized", rec["detail"] == '{"error":"overloaded"}', rec["detail"])
    check("record ts is epoch ms", isinstance(rec["ts_epoch_ms"], int) and rec["ts_epoch_ms"] > 1_500_000_000_000)
    body_with_ctl = b'A' + b"\x00\x01\x02" + b'B' * 300
    rec2 = bench.make_failure_record("read", 0, ConnectionResetError("boom"), body_with_ctl)
    check("record body <=200 chars", len(rec2["detail"]) <= 200, str(len(rec2["detail"])))
    check("record control chars stripped", "\x00" not in rec2["detail"] and "\x01" not in rec2["detail"])
    check("record exception name", rec2["exception"] == "ConnectionResetError" and rec2["http_status"] is None)

    # Cap / truncation / invariant
    fr = bench.FailureRecorder()
    for i in range(150):
        fr.record("write", 503, None, b"x")
    for i in range(3):
        fr.record("read", 0, ConnectionRefusedError("no"), b"")
    info = fr.info()
    check("cap: failures == 100", len(info["failures"]) == 100)
    check("cap: failures_total == 153", info["failures_total"] == 153)
    check("cap: truncated flag", info["failures_truncated"] is True)
    wc = info["failure_counts"]["write"]
    rc = info["failure_counts"]["read"]
    check("counts: all categories present", set(wc) == set(bench.FAILURE_CATEGORIES) and set(rc) == set(bench.FAILURE_CATEGORIES))
    check("counts: write sum == 150 == write errors", sum(wc.values()) == 150 and wc["http_5xx"] == 150)
    check("counts: read sum == 3 == read errors", sum(rc.values()) == 3 and rc["conn_refused"] == 3)

    # Merge (multiprocess parent-side): fold the same worker info in twice.
    fr2 = bench.FailureRecorder()
    fr2.merge_info(info)
    fr2.merge_info(info)
    m = fr2.info()
    check("merge: totals add", m["failures_total"] == 306, str(m["failures_total"]))
    check("merge: cap respected", len(m["failures"]) == 100)
    check("merge: counts add", m["failure_counts"]["write"]["http_5xx"] == 300, str(m["failure_counts"]["write"]))

    # Empty case: fields still present, zeros included
    fr3 = bench.FailureRecorder()
    e = fr3.info()
    check(
        "empty: failures [] + zeros + not truncated",
        e["failures"] == []
        and e["failures_total"] == 0
        and e["failures_truncated"] is False
        and e["failure_counts"]["write"] == {c: 0 for c in bench.FAILURE_CATEGORIES},
        str(e),
    )


# --- 4. runner summary durability (simulated trials + Ctrl-C) ----------------
def make_fake_args(out_dir: str) -> types.SimpleNamespace:
    return types.SimpleNamespace(
        suite="b4",
        mode="dual-media",
        rounds=2,
        out_dir=out_dir,
        server_cpus="1,5,6,7",
        client_cpus="0,2,3,4",
        boost_server=False,
        max_load_ratio=0.25,
        gate_timeout=180,
        max_wa=15.0,
        max_load_delta_ratio=0.9,
        warmup_sec=5,
        max_memory_mb=256,
        clients=8,
        devices=100,
        batch_rows=200,
        batches=500,
        fields=6,
        writers=6,
        readers=4,
        duration=10,
        keep_data=False,
        server_bin="./target/release/rexdb-server",
        server_bin_a=None,
        server_bin_b=None,
        label_a="A",
        label_b="B",
        shm_dir="/dev/shm/rexdb_bench",
        disk_dir="/tmp/rexdb_bench_disk",
        work_dir="/dev/shm/rexdb_bench_ab",
        auto_pin=False,
        auto_pin_server_cpus=4,
        auto_pin_client_cpus=4,
    )


def fake_trial(round_idx: int, label: str, cpu: bool = True) -> dict:
    metrics = {
        "write_pts_per_sec": 990000.0 + round_idx,
        "write_p50_ms": 2.9,
        "write_p95_ms": 6.6,
        "write_p99_ms": 9.2,
        "write_max_ms": 35.0,
        "read_qps": 1450.0,
        "read_p50_ms": 1.9,
        "read_p99_ms": 17.3,
        "errors": 0.0,
        "rejected_items": 0.0,
    }
    noise = {"source": "proc_stat", "sample_count": 10, "wa_max_pct": 0.0, "wa_p95_pct": 0.0, "wa_avg_pct": 0.0, "runq_max": 2}
    if cpu:
        noise["server_cpu"] = {
            "interval_sec": 1.0,
            "clk_tck": 100,
            "pinned_cpus": [1, 5, 6, 7],
            "sample_count": 2,
            "proc": {"avg_pct": 400.0, "p95_pct": 410.0, "max_pct": 420.0, "busy_cores_avg": 4.0, "busy_cores_max": 4.2},
            "cores": {"1": {"sample_count": 2, "avg_pct": 99.0, "max_pct": 100.0}},
            "samples": [{"ts_epoch_ms": 1, "proc_cpu_pct": 400.0, "proc_busy_cores": 4.0, "cores_pct": {"1": 99.0}}],
        }
    return {
        "round": round_idx,
        "label": label,
        "elapsed_sec": 10.0,
        "load1_before": 1.0,
        "load1_after": 5.0,
        "load1_delta": 4.0,
        "noise": noise,
        "vm_hwm_mb": 100.0,
        "vm_rss_mb": 80.0,
        "active_files": 20,
        "dirty": False,
        "dirty_reasons": [],
        "metrics": metrics,
        "json_file": "r%02d_%s.json" % (round_idx, label),
    }


def check_runner_summary_durability() -> None:
    out_dir = tempfile.mkdtemp(prefix="selfcheck_runner_")
    saved_run_single = runner.run_single_trial
    try:
        args = make_fake_args(out_dir)

        # Case A: interrupted during the 3rd trial (simulated Ctrl-C).
        calls = {"n": 0}

        def interrupted_trial(args_ns, round_idx, label, sbin, ddir, extra, out_dir_arg):
            calls["n"] += 1
            if calls["n"] == 3:
                # Simulate what run_single_trial's except-branch does:
                partial_path = os.path.join(out_dir_arg, "r%02d_%s.partial.json" % (round_idx, label))
                runner.atomic_write_text(
                    partial_path,
                    json.dumps(
                        {
                            "round": round_idx,
                            "label": label,
                            "partial": True,
                            "started_at": "2026-12-18T14:00:00+08:00",
                            "phase": "bench",
                            "interrupt_reason": "SIGINT",
                            "noise_partial": {"source": "proc_stat", "wa_samples": [0.0], "runq_samples": [2]},
                            "server_cpu_partial": {"pinned_cpus": [1, 5, 6, 7], "samples": []},
                        }
                    ),
                )
                exc = runner.Interrupted(2)  # SIGINT
                exc.round = round_idx
                exc.label = label
                exc.phase = "bench"
                exc.partial_file = partial_path
                raise exc
            return fake_trial(round_idx, label)

        runner.run_single_trial = interrupted_trial
        arms = [("shm", "sbin", "ddir1", []), ("disk", "sbin", "ddir2", [])]
        trials, interrupted_info, error_info, md_text = runner.run_all_trials(args, arms)

        check("interrupted: 2 trials kept", len(trials) == 2)
        check("interrupted: info points at r2/shm", interrupted_info is not None and interrupted_info["round"] == 2 and interrupted_info["label"] == "shm", str(interrupted_info))
        check("interrupted: reason SIGINT + phase bench", interrupted_info["reason"] == "SIGINT" and interrupted_info["phase"] == "bench")
        check("interrupted: partial file recorded", interrupted_info["partial_json"] is not None and os.path.exists(interrupted_info["partial_json"]))
        check("interrupted: last_completed is r1/disk", interrupted_info["last_completed"] == {"round": 1, "label": "disk"}, str(interrupted_info["last_completed"]))

        summary_path = os.path.join(out_dir, "summary.json")
        with open(summary_path, "r", encoding="utf-8") as f:
            s = json.load(f)
        check("summary: complete=false after interrupt", s["complete"] is False)
        check("summary: trials_done/planned", s["trials_done"] == 2 and s["trials_planned"] == 4)
        check("summary: interrupted marker present", isinstance(s.get("interrupted"), dict) and s["interrupted"]["round"] == 2)
        check("summary: no .tmp leftovers", not os.path.exists(summary_path + ".tmp"))
        with open(os.path.join(out_dir, "summary.md"), "r", encoding="utf-8") as f:
            md = f.read()
        check("summary.md: interrupted status line", "已中断" in md and "SIGINT" in md)
        check("summary.md: CPU 口径 section", "服务端 CPU 采样口径" in md and "一个核 = 100%" in md)
        check("summary.md: CPU per-trial table", "| `shm` |" in md and "400.0" in md)
        with open(interrupted_info["partial_json"], "r", encoding="utf-8") as f:
            p = json.load(f)
        check(
            "partial json: required fields",
            p["round"] == 2 and p["label"] == "shm" and p["started_at"].startswith("2026-12-18")
            and p["interrupt_reason"] == "SIGINT" and "noise_partial" in p and "server_cpu_partial" in p,
            str(p)[:200],
        )

        # Case B: full run completes -> complete=true, no interrupted marker.
        runner.run_single_trial = lambda args_ns, r, label, sbin, ddir, extra, out_dir_arg: fake_trial(r, label)
        trials2, interrupted2, error2, _ = runner.run_all_trials(args, arms)
        with open(summary_path, "r", encoding="utf-8") as f:
            s2 = json.load(f)
        check("complete: 4 trials", len(trials2) == 4 and s2["complete"] is True)
        check("complete: no interrupted marker", s2.get("interrupted") is None)
        check("complete: clean aggregate present", s2["clean"]["shm"]["sample_count"] == 2)
    finally:
        runner.run_single_trial = saved_run_single
        shutil.rmtree(out_dir, ignore_errors=True)


# --- 5. runner active_files sampler (stubbed metrics fetch) ------------------
def check_active_files_sampler() -> None:
    sampler = runner.ActiveFilesSampler("127.0.0.1", 6655)
    seq = {"n": 0}

    def fake_fetch_ok():
        seq["n"] += 1
        return [12, 15, 15, 20, 18, 9][min(seq["n"] - 1, 5)]

    def fake_fetch_fail():
        return None

    saved = runner.ActiveFilesSampler._fetch_active_files
    try:
        runner.ActiveFilesSampler._fetch_active_files = lambda self: fake_fetch_ok()
        for _ in range(6):
            sampler._run_once_for_test()
        check("af: 6 samples collected", len(sampler.samples) == 6, str(len(sampler.samples)))
        s = sampler.stop()
        check("af: first/last", s["first"] == 12 and s["last"] == 9, str(s))
        check("af: min/max", s["min"] == 9 and s["max"] == 20, str(s))
        check("af: sample_count 6, errors 0", s["sample_count"] == 6 and s["sample_errors"] == 0)
        check(
            "af: series kept verbatim",
            isinstance(s["series"], list) and len(s["series"]) == 6
            and set(s["series"][0].keys()) == {"ts_epoch_ms", "active_files"},
            str(s["series"][:1]),
        )
        sampler2 = runner.ActiveFilesSampler("127.0.0.1", 6655)
        runner.ActiveFilesSampler._fetch_active_files = lambda self: fake_fetch_fail()
        for _ in range(3):
            sampler2._run_once_for_test()
        s2 = sampler2.stop()
        check("af: failures only count sample_errors", s2["sample_errors"] == 3 and s2["sample_count"] == 0, str(s2))
        check(
            "af: empty sampler nulls",
            s2["first"] is None and s2["last"] is None and s2["min"] is None and s2["max"] is None,
            str(s2),
        )
    finally:
        runner.ActiveFilesSampler._fetch_active_files = saved


# --- 6. bench mixed aggregation invariants (synthetic worker results) --------
def check_mixed_aggregation() -> None:
    zeros = {c: 0 for c in bench.FAILURE_CATEGORIES}

    def fail_info(total, w_n, r_n, cat):
        counts = {
            "write": {c: 0 for c in bench.FAILURE_CATEGORIES},
            "read": {c: 0 for c in bench.FAILURE_CATEGORIES},
        }
        counts["write"][cat] = w_n
        counts["read"][cat] = r_n
        return {
            "failures": [
                {"ts_epoch_ms": 1, "op": "write", "category": cat, "http_status": None,
                 "exception": None, "detail": ""}
            ] * min(total, 0),
            "failures_total": total,
            "failures_truncated": False,
            "failure_counts": counts,
        }

    write_results = [
        ([1.0, 2.0], 100, 600, 0, 0, fail_info(0, 0, 0, "timeout")),
        ([3.0], 50, 300, 2, 0, fail_info(2, 2, 0, "conn_refused")),
    ]
    read_results = [
        ([0.5, 0.6], [5.0, 6.0, 7.0], 1, 0,
         dict(zeros, timeout=1), dict(zeros), fail_info(1, 0, 1, "timeout"),
         bench.DEFAULT_BASE_TS_MS + 200_000, bench.DEFAULT_BASE_TS_MS + 200_000, bench.DEFAULT_BASE_TS_MS + 200_000),
        ([0.7], [8.0], 0, 3,
         dict(zeros), dict(zeros, conn_reset=3), fail_info(3, 0, 3, "conn_reset"),
         bench.DEFAULT_BASE_TS_MS + 200_000, bench.DEFAULT_BASE_TS_MS + 200_000, bench.DEFAULT_BASE_TS_MS + 200_000),
    ]
    result = bench._aggregate_mixed_results(
        10.0, "process", 2, 2, write_results, read_results, 1, {"active_files": 7},
        bench.DEFAULT_BASE_TS_MS, "sliding", 86_400_000, bench.DEFAULT_BASE_TS_MS + 300_000,
    )
    rd = result["read"]
    check("mixed: client_mode passthrough", result["client_mode"] == "process")
    check("mixed: terminated passthrough", result["client_worker_terminated"] == 1)
    check(
        "mixed: frontier/rate fields",
        result["write"]["frontier_ts_ms"] == bench.DEFAULT_BASE_TS_MS + 300_000
        and result["write"]["data_time_rate_x"] == 30.0
        and result["read"]["query_window"]["mode"] == "sliding"
        and result["read"]["query_window"]["span_ms"] == 86_400_000
        and result["read"]["query_window"]["end_ts_first"] == bench.DEFAULT_BASE_TS_MS + 200_000
        and result["read"]["query_window"]["end_ts_max"] == bench.DEFAULT_BASE_TS_MS + 200_000
        and "exhausted_after_sec" not in result["read"]["query_window"],
        str(result["write"]["frontier_ts_ms"]) + "/" + str(result["read"]["query_window"]),
    )
    check("mixed: read total count == last+agg", rd["latency"]["count"] == rd["last"]["count"] + rd["agg"]["count"])
    check("mixed: read total errors == last+agg", rd["errors"] == rd["last"]["errors"] + rd["agg"]["errors"])
    check("mixed: last/agg errors", rd["last"]["errors"] == 1 and rd["agg"]["errors"] == 3)
    check(
        "mixed: per-type counts sum == per-type errors",
        sum(rd["last"]["failure_counts"].values()) == rd["last"]["errors"]
        and sum(rd["agg"]["failure_counts"].values()) == rd["agg"]["errors"],
    )
    check(
        "mixed: read failure_counts == per-type merged",
        rd["failure_counts"]["timeout"] == 1 and rd["failure_counts"]["conn_reset"] == 3
        and sum(rd["failure_counts"].values()) == rd["errors"],
        str(rd["failure_counts"]),
    )
    check("mixed: write errors/rejected", result["write"]["errors"] == 2 and result["write"]["rejected_items"] == 0)
    check(
        "mixed: write failure_counts sum == errors",
        sum(result["write"]["failure_counts"].values()) == result["write"]["errors"],
    )
    check("mixed: last/agg qps fields", rd["last"]["qps"] == 0.3 and rd["agg"]["qps"] == 0.4, str((rd["last"]["qps"], rd["agg"]["qps"])))
    check("mixed: metrics_after passthrough", result["metrics_after"] == {"active_files": 7})
    check(
        "mixed: per-type latency fields complete",
        set(rd["last"].keys()) == {"count", "qps", "errors", "failure_counts", "latency"}
        and set(rd["agg"].keys()) == {"count", "qps", "errors", "failure_counts", "latency"},
        str(sorted(rd["last"].keys())),
    )


# --- 7. server per-thread sampling (fake /proc thread stats) ------------------
def check_thread_sampling() -> None:
    saved = (runner.read_pid_thread_stats, runner.read_proc_comm, runner.read_pid_stat_ticks,
             runner.read_stat_core_ticks, runner.time)
    fake_time = FakeTime(2000.0)
    try:
        # Two snapshots: t=1 baseline, t=2 deltas per thread.
        thread_snapshots = {
            1: [(100, "rexdb-server", 1000), (200, "rexdb-flusher", 2000),
                (301, "rexdb-http-work", 3000), (302, "rexdb-http-work", 3000)],
            2: [(100, "rexdb-server", 1010), (200, "rexdb-flusher", 2040),
                (301, "rexdb-http-work", 3060), (302, "rexdb-http-work", 3030)],
        }
        state = {"t": 1}

        def fake_thread_stats(pid):
            return thread_snapshots[state["t"]]

        def fake_proc_comm(pid):
            return "rexdb-server"

        def fake_pid_ticks(pid):
            return 5000

        def fake_cores():
            return {1: (100, 200)}

        runner.read_pid_thread_stats = fake_thread_stats
        runner.read_proc_comm = fake_proc_comm
        runner.read_pid_stat_ticks = fake_pid_ticks
        runner.read_stat_core_ticks = fake_cores
        runner.time = fake_time
        sampler = runner.ServerCpuSampler(100, [1], clk_tck=100)  # tid 100 = main thread
        check("threads: proc_name from comm", sampler.proc_name == "rexdb-server")
        sampler._sample_once()  # baseline
        state["t"] = 2
        fake_time.advance(1.0)
        sampler._sample_once()  # emits per-thread rates: main 10%, flusher 40%, http 60+30
        s = sampler.samples[0]
        rows = {r["tid"]: r for r in s["threads"]}
        check("threads: per-tid pcts in sample", rows[200]["pct"] == 40.0 and rows[301]["pct"] == 60.0 and rows[302]["pct"] == 30.0 and rows[100]["pct"] == 10.0, str(s["threads"]))
        check("threads: is_main flag", rows[100]["is_main"] is True and rows[200]["is_main"] is False)
        agg = sampler.stop()["threads"]
        check(
            "threads: by_name group totals",
            agg["by_name"]["rexdb-flusher"] == {"count": 1, "avg_pct": 40.0, "max_pct": 40.0}
            and agg["by_name"]["rexdb-http-work"] == {"count": 2, "avg_pct": 90.0, "max_pct": 90.0},
            str(agg["by_name"]),
        )
        check(
            "threads: unnamed listed individually",
            agg["unnamed"] == [{"tid": 100, "is_main": True, "avg_pct": 10.0, "max_pct": 10.0}],
            str(agg["unnamed"]),
        )
        check("threads: sample_count", agg["sample_count"] == 1)
        check("threads: note mentions 15-char truncation + unnamed caveat", "15 字符截断" in agg["note"] and "推测" in agg["note"])
    finally:
        (runner.read_pid_thread_stats, runner.read_proc_comm, runner.read_pid_stat_ticks,
         runner.read_stat_core_ticks, runner.time) = saved


# --- 8. client process-tree CPU sampling (fake /proc) -------------------------
def check_client_cpu_sampler() -> None:
    saved = (runner.read_pid_tree, runner.read_pid_stat_ticks, runner.time)
    fake_time = FakeTime(3000.0)
    try:
        trees = {1: [1000, 1001, 1002], 2: [1000, 1001, 1002], 3: [1000]}
        ticks = {
            1: {1000: 1000, 1001: 2000, 1002: 2000},
            2: {1000: 1020, 1001: 2080, 1002: 2030},  # root +20, child +80, child +30
            3: None,  # everything unreadable (bench exited)
        }
        state = {"t": 1}

        def fake_tree(root):
            return trees[state["t"]]

        def fake_ticks(pid):
            snap = ticks[state["t"]]
            return None if snap is None else snap.get(pid)

        runner.read_pid_tree = fake_tree
        runner.read_pid_stat_ticks = fake_ticks
        runner.time = fake_time
        sampler = runner.ClientCpuSampler(1000, clk_tck=100)
        sampler._sample_once()  # baseline
        state["t"] = 2
        fake_time.advance(1.0)
        sampler._sample_once()  # total = 20 + 80 + 30 = 130% (busy_cores 1.3)
        check(
            "client: tree total pct",
            sampler.samples[0]["pct"] == 130.0 and sampler.samples[0]["proc_count"] == 3,
            str(sampler.samples),
        )
        state["t"] = 3
        fake_time.advance(1.0)
        sampler._sample_once()  # all unreadable -> sample_errors only
        agg = sampler.stop()
        check("client: root-gone tick only counts sample_errors", agg["sample_errors"] == 1 and agg["sample_count"] == 1, str((agg["sample_errors"], agg["sample_count"])))
        check(
            "client: aggregate fields",
            agg["total_pct"]["avg"] == 130.0 and agg["total_pct"]["max"] == 130.0
            and agg["busy_cores_avg"] == 1.3 and agg["proc_count"] == 3
            and len(agg["samples"]) == 1,
            str(agg),
        )
    finally:
        (runner.read_pid_tree, runner.read_pid_stat_ticks, runner.time) = saved


def main() -> int:
    print("== selfcheck_perf_tools ==")
    print("python:", sys.version.split()[0], "platform:", sys.platform)
    check_parse_cpu_list()
    check_sampler()
    check_failure_recording()
    check_runner_summary_durability()
    check_active_files_sampler()
    check_mixed_aggregation()
    check_thread_sampling()
    check_client_cpu_sampler()
    print("== done: %d check groups, %d failure(s) ==" % (8, len(FAILURES)))
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())
