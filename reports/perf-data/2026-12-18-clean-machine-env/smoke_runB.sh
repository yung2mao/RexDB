#!/usr/bin/env bash
# Smoke run B: start server, start mixed bench, kill server mid-run.
set -u
REPO="C:/Users/taixian/orca/workspaces/RexDB/clean-machine-harness"
SMOKE="$LOCALAPPDATA/Temp/rexdb_s1_smoke"
cd "$REPO"

./target/release/rexdb-server.exe --data-dir "$SMOKE/data2b" --bind 127.0.0.1:6655 --max-memory-mb 256 --compact-interval-secs 15 > "$SMOKE/server2b.log" 2>&1 &
SRV_PID=$!
sleep 3
HEALTH=$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:6655/health)
echo "health=$HEALTH server_pid=$SRV_PID"

python scripts/perf_http_bench.py mixed --host 127.0.0.1 --port 6655 \
  --writers 2 --readers 2 --devices 20 --batch-rows 50 --fields 6 --step-ms 100 \
  --duration 15 --json-out "$SMOKE/run2.json" > "$SMOKE/run2.stdout" 2>&1 &
BENCH_PID=$!
echo "bench_pid=$BENCH_PID; sleeping 6s then killing server"
sleep 6
taskkill //F //IM rexdb-server.exe > /dev/null 2>&1
echo "server killed; waiting for bench to finish"
wait $BENCH_PID
echo "bench exit=$?"
