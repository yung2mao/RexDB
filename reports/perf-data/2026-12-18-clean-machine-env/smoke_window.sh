#!/usr/bin/env bash
# Batch-3 Part 1 self-test: sliding vs fixed query window (mixed, process mode).
set -u
REPO="C:/Users/taixian/orca/workspaces/RexDB/clean-machine-harness"
SMOKE="$LOCALAPPDATA/Temp/rexdb_b3_window"
OUT="$REPO/reports/perf-data/2026-12-18-clean-machine-env/b3-smoke"
mkdir -p "$SMOKE" "$OUT"
cd "$REPO"
rm -rf "$SMOKE/data1" "$SMOKE/data2"

./target/release/rexdb-server.exe --data-dir "$SMOKE/data1" --bind 127.0.0.1:6655 \
  --max-memory-mb 256 --compact-interval-secs 15 > "$SMOKE/server1.log" 2>&1 &
sleep 3
echo "sliding: health=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:6655/health)"
python scripts/perf_http_bench.py mixed --host 127.0.0.1 --port 6655 \
  --writers 6 --readers 4 --devices 100 --batch-rows 100 --fields 6 --step-ms 100 \
  --duration 30 --client-mode process --query-window-mode sliding \
  --json-out "$OUT/mixed_sliding_30s.json" > "$OUT/mixed_sliding_30s.stdout" 2>&1
echo "sliding rc=$?"
taskkill //F //IM rexdb-server.exe > /dev/null 2>&1
sleep 1

./target/release/rexdb-server.exe --data-dir "$SMOKE/data2" --bind 127.0.0.1:6655 \
  --max-memory-mb 256 --compact-interval-secs 15 > "$SMOKE/server2.log" 2>&1 &
sleep 3
echo "fixed: health=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:6655/health)"
python scripts/perf_http_bench.py mixed --host 127.0.0.1 --port 6655 \
  --writers 6 --readers 4 --devices 100 --batch-rows 100 --fields 6 --step-ms 100 \
  --duration 30 --client-mode process --query-window-mode fixed \
  --json-out "$OUT/mixed_fixed_30s.json" > "$OUT/mixed_fixed_30s.stdout" 2>&1
echo "fixed rc=$?"
taskkill //F //IM rexdb-server.exe > /dev/null 2>&1
sleep 1
(tasklist | grep -i rexdb || echo "no rexdb processes left")
rm -rf "$SMOKE"
echo done
