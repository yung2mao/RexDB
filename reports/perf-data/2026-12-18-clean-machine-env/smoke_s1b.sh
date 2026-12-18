#!/usr/bin/env bash
# Batch-2 acceptance smoke: process-mode (default) vs thread-mode mixed runs,
# identical load, on the merged branch head's release binary.
set -u
REPO="C:/Users/taixian/orca/workspaces/RexDB/clean-machine-harness"
SMOKE="$LOCALAPPDATA/Temp/rexdb_s1b_smoke"
OUT="$REPO/reports/perf-data/2026-12-18-clean-machine-env/s1b-smoke"
mkdir -p "$SMOKE" "$OUT"
cd "$REPO"

rm -rf "$SMOKE/data_p" "$SMOKE/data_t"

# --- process mode (default) ---
./target/release/rexdb-server.exe --data-dir "$SMOKE/data_p" --bind 127.0.0.1:6655 \
  --max-memory-mb 256 --compact-interval-secs 15 > "$SMOKE/server_p.log" 2>&1 &
SRV=$!
sleep 3
echo "health=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:6655/health) (process run)"
python scripts/perf_http_bench.py mixed --host 127.0.0.1 --port 6655 \
  --writers 6 --readers 4 --devices 100 --batch-rows 100 --fields 6 --step-ms 100 \
  --duration 20 --json-out "$OUT/mixed_process_20s.json" > "$OUT/mixed_process_20s.stdout" 2>&1
echo "process rc=$?"
taskkill //F //IM rexdb-server.exe > /dev/null 2>&1
sleep 1

# --- thread mode (same load) ---
./target/release/rexdb-server.exe --data-dir "$SMOKE/data_t" --bind 127.0.0.1:6655 \
  --max-memory-mb 256 --compact-interval-secs 15 > "$SMOKE/server_t.log" 2>&1 &
sleep 3
echo "health=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:6655/health) (thread run)"
python scripts/perf_http_bench.py mixed --host 127.0.0.1 --port 6655 \
  --writers 6 --readers 4 --devices 100 --batch-rows 100 --fields 6 --step-ms 100 \
  --duration 20 --client-mode thread --json-out "$OUT/mixed_thread_20s.json" > "$OUT/mixed_thread_20s.stdout" 2>&1
echo "thread rc=$?"
taskkill //F //IM rexdb-server.exe > /dev/null 2>&1
sleep 1
(tasklist | grep -i rexdb || echo "no rexdb processes left")
rm -rf "$SMOKE"
echo "smoke done; results in $OUT"
