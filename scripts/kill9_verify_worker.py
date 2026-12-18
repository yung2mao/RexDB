#!/usr/bin/env python3
"""Standalone verification worker for scripts/kill9_recovery_check.py.

Runs as its own OS process (plain `sys.executable` subprocess, no
multiprocessing machinery anywhere in its ancestry) so the verification
burst never originates from the orchestrating process. This fixes the
Windows phenomenon documented in kill9_recovery_check.py: connect() calls
from the multiprocessing-owning process were refused (WinError 10061) while
the identical burst from an independent python process succeeded; the
verify phase now always runs in such an independent process.

Contract:
  python scripts/kill9_verify_worker.py --params <params.json> --out <out.json>

  params.json: {
    "host": str, "port": int, "device_prefix": str, "batch_rows": int,
    "step_ms": int, "verify_concurrency": int,
    "confirmed": [batch record, ...],       # fsync-confirmed JSONL lines
    "inflight": [descriptor, ...]           # in-flight at kill time
  }
  out.json: { "verification": {...same shape as before...}, "reasons": [...] }

Exit codes: 0 = verification pass completed (verdict may still be FAIL);
1 = usage/setup error inside the worker. Transport-level errors per query
are recorded per batch and counted as unverified_batches -- never relaxed.

Query semantics used here (verified live against the server):
  - RexDB rollups only expose COUNT/SUM/MIN/MAX via GROUP BY TIME(...) curves;
    per-batch checks use one GROUP BY TIME(1m) curve over the batch window:
    count = sum(point.count), sum = sum(avg*count) over non-filled points.
  - SELECT LAST(col) ignores WHERE clauses (returns the device-wide last
    point), so LAST is only used for the per-device end-of-series check.
  - GROUP BY TIME granularities supported by the engine: 1m/5m/15m/1h.
"""

import argparse
import http.client
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import List, Optional, Tuple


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


def verify(params: dict) -> dict:
    """Per-batch + per-device + LAST verification over HTTP."""
    host = params["host"]
    port = int(params["port"])
    device_prefix = params["device_prefix"]
    batch_rows = int(params["batch_rows"])
    step_ms = int(params["step_ms"])
    confirmed: List[dict] = params["confirmed"]
    inflight: List[dict] = params["inflight"]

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
        dev_path = "%s.inv_%04d" % (device_prefix, rec["device_id"])
        sql = (
            "SELECT COUNT(power_kw) FROM %s WHERE time >= %d AND time <= %d GROUP BY TIME(1m)"
            % (dev_path, rec["first_ts"], rec["last_ts"])
        )
        try:
            points = query_curve(host, port, sql)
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

    with ThreadPoolExecutor(max_workers=int(params.get("verify_concurrency", 8))) as pool:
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
        dev_path = "%s.inv_%04d" % (device_prefix, dev_id)
        points = query_curve(host, port,
                             "SELECT COUNT(power_kw) FROM %s WHERE time >= %d AND time <= %d GROUP BY TIME(1m)"
                             % (dev_path, range_first, range_last))
        count, _total, _mn, _mx = curve_totals(points)
        queries += 1
        in_flight_dev = inflight_by_device.get(dev_id, [])
        extra = count - confirmed_rows
        extra_allowed = len(in_flight_dev) * batch_rows
        last_ts_expected = recs[-1]["last_ts"]
        last_val_expected = expected_value(dev_id, batch_rows - 1)
        last_ts, last_val = query_last(host, port, dev_path, "power_kw")
        queries += 1
        last_match = "MISMATCH"
        last_explained_by = None
        if last_ts is not None and last_val is not None and last_ts == last_ts_expected \
                and abs(last_val - last_val_expected) <= 1e-9:
            last_match = "exact"
        else:
            for desc in in_flight_dev:
                its_last_ts = desc["first_ts"] + (desc["rows"] - 1) * step_ms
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
            "%d confirmed batch(es) could not be verified (verification query transport error); "
            "data unproven, verdict FAIL" % unverified_batches
        )

    verification = {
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
        "worker_pid": None,  # filled by the parent (it knows the child pid)
        "count_semantics_note": (
            "RexDB rollups only expose COUNT/SUM/MIN/MAX via GROUP BY TIME(...) curves; "
            "per-batch checks use one GROUP BY TIME(1m) curve over the batch window: "
            "count = sum(point.count), sum = sum(avg*count) over non-filled points "
            "(fill policy defaults to NONE). Duplicate timestamps are deduplicated by "
            "the engine (BTreeMap insert), so the warmup rows sharing timestamps with "
            "batch 0 cannot inflate counts. SELECT LAST ignores WHERE; it is used only "
            "for the per-device end-of-series check. This phase runs in an independent "
            "OS process (scripts/kill9_verify_worker.py) so the verification burst never "
            "originates from the multiprocessing-owning orchestrator."
        ),
    }
    return {"verification": verification, "reasons": reasons}


def main() -> int:
    parser = argparse.ArgumentParser(description="kill9 recovery check: isolated verify worker")
    parser.add_argument("--params", required=True, help="Path to the params JSON file")
    parser.add_argument("--out", required=True, help="Path for the result JSON file")
    args = parser.parse_args()
    try:
        with open(args.params, "r", encoding="utf-8") as f:
            params = json.load(f)
    except (OSError, ValueError) as exc:
        print("ERROR: cannot read params: %s" % exc, file=sys.stderr)
        return 1
    try:
        result = verify(params)
    except Exception as exc:
        # A crash inside the worker must surface to the parent as worker failure,
        # not as a silent partial verification.
        print("ERROR: verify() raised: %s: %s" % (type(exc).__name__, exc), file=sys.stderr)
        return 1
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2, ensure_ascii=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
