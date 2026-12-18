#!/usr/bin/env bash
# Static Linux musl build script for rexdb-server.
# Supports x86_64-unknown-linux-musl and aarch64-unknown-linux-musl.
#
# Usage:
#   ./deploy/build-linux-musl.sh                              # defaults to x86_64-unknown-linux-musl
#   ./deploy/build-linux-musl.sh x86_64-unknown-linux-musl
#   ./deploy/build-linux-musl.sh aarch64-unknown-linux-musl
#   ./deploy/build-linux-musl.sh all                          # builds both x86_64 and aarch64
#
# Optional environment variables:
#   OUT_DIR=dist/musl          Output directory for binaries and .sha256 files
#   STRIP_BIN=1                Set to 0 to skip stripping debug symbols

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
OUT_DIR="${OUT_DIR:-${REPO_ROOT}/dist/musl}"
STRIP_BIN="${STRIP_BIN:-1}"
REQ_TARGET="${1:-x86_64-unknown-linux-musl}"

case "${REQ_TARGET}" in
  x86_64-unknown-linux-musl|aarch64-unknown-linux-musl)
    TARGETS=("${REQ_TARGET}")
    ;;
  all)
    TARGETS=("x86_64-unknown-linux-musl" "aarch64-unknown-linux-musl")
    ;;
  *)
    echo "Unsupported target '${REQ_TARGET}'." >&2
    echo "Expected: x86_64-unknown-linux-musl | aarch64-unknown-linux-musl | all" >&2
    exit 1
    ;;
esac

mkdir -p "${OUT_DIR}"
OUT_DIR="$(cd "${OUT_DIR}" && pwd)"

sha256_file() {
  local file="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    (cd "$(dirname "${file}")" && sha256sum "$(basename "${file}")" > "$(basename "${file}").sha256")
  elif command -v shasum >/dev/null 2>&1; then
    (cd "$(dirname "${file}")" && shasum -a 256 "$(basename "${file}")" > "$(basename "${file}").sha256")
  else
    echo "Warning: neither sha256sum nor shasum found; skipping checksum for ${file}" >&2
  fi
}

cd "${REPO_ROOT}"

for target in "${TARGETS[@]}"; do
  echo "==> Building rexdb-server for ${target}"
  if command -v rustup >/dev/null 2>&1; then
    rustup target add "${target}" >/dev/null 2>&1 || true
  fi

  # When cross-compiling aarch64 on x86_64 Linux, use aarch64-linux-musl-gcc if installed
  if [[ "${target}" == "aarch64-unknown-linux-musl" ]] && [[ "$(uname -m)" != "aarch64" ]]; then
    if [[ -z "${CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER:-}" ]]; then
      if command -v aarch64-linux-musl-gcc >/dev/null 2>&1; then
        export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER="aarch64-linux-musl-gcc"
      elif command -v aarch64-linux-gnu-gcc >/dev/null 2>&1; then
        export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER="aarch64-linux-gnu-gcc"
      fi
    fi
  fi

  cargo build --release --locked --target "${target}" -p rexdb-server

  src_bin="${REPO_ROOT}/target/${target}/release/rexdb-server"
  dst_bin="${OUT_DIR}/rexdb-server-${target}"
  cp "${src_bin}" "${dst_bin}"

  if [[ "${STRIP_BIN}" == "1" ]]; then
    if [[ "${target}" == "aarch64-unknown-linux-musl" ]] && command -v aarch64-linux-musl-strip >/dev/null 2>&1; then
      aarch64-linux-musl-strip "${dst_bin}" || true
    elif [[ "${target}" == "aarch64-unknown-linux-musl" ]] && command -v aarch64-linux-gnu-strip >/dev/null 2>&1; then
      aarch64-linux-gnu-strip "${dst_bin}" || true
    elif command -v strip >/dev/null 2>&1 && [[ "$(uname -m)" == "${target%%-*}" ]]; then
      strip "${dst_bin}" || true
    fi
  fi

  chmod +x "${dst_bin}"
  sha256_file "${dst_bin}"
  ls -lh "${dst_bin}" "${dst_bin}.sha256" 2>/dev/null || ls -lh "${dst_bin}"
done

echo "==> Done. Artifacts written to ${OUT_DIR}"
