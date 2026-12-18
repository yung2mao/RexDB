#!/usr/bin/env bash
# Runs RexDB B6 edge low-memory HTTP soak inside a cgroup-constrained Docker container
# on a physical Linux host (e.g. .200), replacing low-IPC virtualized Alpine VMs.
#
# Usage:
#   bash scripts/run_docker_edge_soak.sh \
#     --cpus 2 --mem 512m --max-memory-mb 64 --duration 180 \
#     --out-dir reports/perf-data/2026-12-18-host200-docker-b6

set -euo pipefail

CPUS="2"
MEM="512m"
MAX_MEM_MB="64"
DURATION="180"
PORT="16655"
IMAGE_TAG="rexdb:edge-bench"
OUT_DIR="reports/perf-data/docker-edge-soak"
SKIP_BUILD="0"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --cpus) CPUS="$2"; shift 2 ;;
    --mem) MEM="$2"; shift 2 ;;
    --max-memory-mb) MAX_MEM_MB="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --image) IMAGE_TAG="$2"; shift 2 ;;
    --out-dir) OUT_DIR="$2"; shift 2 ;;
    --skip-build) SKIP_BUILD="1"; shift 1 ;;
    *) echo "Unknown arg: $1" >&2; exit 1 ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
mkdir -p "${OUT_DIR}"

if [[ "${SKIP_BUILD}" != "1" ]]; then
  echo "==> Building static musl Docker image ${IMAGE_TAG}"
  docker build -f "${REPO_ROOT}/deploy/Dockerfile" -t "${IMAGE_TAG}" "${REPO_ROOT}"
fi

CONTAINER_NAME="rexdb_edge_soak_${PORT}"
docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true

echo "==> Starting ${CONTAINER_NAME} (--cpus=${CPUS} --memory=${MEM} --memory-swap=${MEM}, engine --max-memory-mb=${MAX_MEM_MB})"
docker run -d --rm \
  --name "${CONTAINER_NAME}" \
  --cpus="${CPUS}" \
  --memory="${MEM}" \
  --memory-swap="${MEM}" \
  -p "127.0.0.1:${PORT}:6655" \
  "${IMAGE_TAG}" \
  --data-dir /var/lib/rexdb \
  --bind 0.0.0.0:6655 \
  --max-memory-mb "${MAX_MEM_MB}" \
  --compact-interval-secs 20

cleanup() {
  docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Wait for /health
for _ in $(seq 1 50); do
  if python3 -c "import http.client; c=http.client.HTTPConnection('127.0.0.1', ${PORT}, timeout=1); c.request('GET','/health'); r=c.getresponse(); exit(0 if r.status==200 else 1)" 2>/dev/null; then
    break
  fi
  sleep 0.2
done

# Background docker stats sampler
STATS_LOG="${OUT_DIR}/docker_stats.csv"
echo "timestamp,cpu_perc,mem_usage,mem_perc" > "${STATS_LOG}"
(
  while docker ps -q -f "name=^${CONTAINER_NAME}$" | grep -q .; do
    ts="$(date +%Y-%m-%dT%H:%M:%S)"
    line="$(docker stats --no-stream --format '{{.CPUPerc}},{{.MemUsage}},{{.MemPerc}}' "${CONTAINER_NAME}" 2>/dev/null || true)"
    if [[ -n "${line}" ]]; then
      echo "${ts},${line}" >> "${STATS_LOG}"
    fi
    sleep 5
  done
) &
STATS_PID=$!

echo "==> Running B6 soak-http for ${DURATION}s against 127.0.0.1:${PORT}"
python3 "${REPO_ROOT}/scripts/perf_http_bench.py" soak-http \
  --host 127.0.0.1 \
  --port "${PORT}" \
  --clients 4 \
  --devices 50 \
  --batch-rows 100 \
  --fields 6 \
  --duration "${DURATION}" \
  --sample-interval 5 \
  --json-out "${OUT_DIR}/b6_docker_soak.json"

kill "${STATS_PID}" 2>/dev/null || true
wait "${STATS_PID}" 2>/dev/null || true

OOM_KILLED="$(docker inspect -f '{{.State.OOMKilled}}' "${CONTAINER_NAME}" 2>/dev/null || echo 'unknown')"
echo "==> Container OOMKilled=${OOM_KILLED}"
echo "==> Saved soak JSON -> ${OUT_DIR}/b6_docker_soak.json"
echo "==> Saved docker stats -> ${STATS_LOG}"
