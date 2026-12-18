#!/usr/bin/env bash
# Read-only environment survey driver for the RexDB clean test machine (2026-12-18).
# Usage (from repo worktree root, Git Bash): bash reports/perf-data/2026-12-18-clean-machine-env/run_survey.sh
# Every command is read-only: no installs, no file writes on the remote, no service changes.
# Connection info comes from scripts/remote_exec.py defaults (tmp/test-service.txt, git-ignored).
set -u
OUT_DIR="$(cd "$(dirname "$0")" && pwd)"
PY=python

run_item() {
  local name="$1"; shift
  local rtimeout="$1"; shift
  local ltimeout="$1"; shift
  local cmd="$*"
  echo "== item: $name"
  {
    echo "# survey item: $name"
    echo "# remote command: $cmd"
    echo "# captured: $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
    echo "# ---"
  } > "$OUT_DIR/$name.txt"
  # No remote `timeout sh -c` wrapper: nested quoting breaks. Every slow remote
  # command self-limits (curl --max-time 15); the local --timeout is the hard stop.
  $PY scripts/remote_exec.py run --timeout "$ltimeout" "$cmd" >> "$OUT_DIR/$name.txt" 2>&1
  echo "   exit=$? (saved $name.txt)"
}

run_item 01_cpu            20 40 "nproc; echo ---LSCPU---; lscpu; echo ---CPUINFO-MODEL-COUNT---; grep -m1 model.name /proc/cpuinfo; grep -c ^processor /proc/cpuinfo"
run_item 02_memory         10 25 "free -h; echo ---MEMINFO-KEY---; egrep '^(MemTotal|MemAvailable|SwapTotal|SwapFree|HugePages_Total|Hugepagesize)' /proc/meminfo"
run_item 03_disk           20 40 "lsblk -d -o NAME,SIZE,ROTA,TYPE,MODEL; echo ---LSBLK-FULL---; lsblk -o NAME,SIZE,TYPE,FSTYPE,MOUNTPOINT; echo ---DF-HT---; df -hT; echo ---ROTATIONAL---; grep -H . /sys/block/*/queue/rotational"
run_item 04_mounts         15 30 "findmnt -o TARGET,SOURCE,FSTYPE,OPTIONS; echo ---PROCMOUNTS---; cat /proc/mounts"
run_item 05_shm            10 25 "df -h /dev/shm; echo ---MOUNT-OPTS---; grep ' /dev/shm ' /proc/mounts"
run_item 06_load           15 30 "uptime; echo ---PROC-LOADAVG---; cat /proc/loadavg; echo ---TOP---; top -bn1 | head -25; echo ---PS-TOPCPU---; ps aux --sort=-%cpu | head -15"
run_item 07_os_kernel      10 25 "cat /etc/os-release; echo ---UNAME---; uname -a; echo ---PROC-VERSION---; cat /proc/version"
run_item 08_docker         30 60 "docker --version; echo ---IS-ACTIVE---; systemctl is-active docker; echo ---DOCKER-INFO---; docker info | head -60; echo ---DOCKER-PS---; docker ps"
run_item 09_rust           30 60 "cargo --version; rustc --version; rustup --version; echo ---INSTALLED-TARGETS---; rustup target list --installed; echo ---CARGO-BIN---; ls ~/.cargo/bin; echo ---TOOLCHAINS---; ls ~/.rustup/toolchains; echo ---CARGO-CONFIG---; cat ~/.cargo/config.toml; cat ~/.cargo/config"
run_item 10_python         15 30 "python3 --version; which python3; pip3 --version; echo ---PY3-CHECKS---; python3 -c 'import ssl,sys; print(ssl.OPENSSL_VERSION); print(sys.version)'"
run_item 11_net_crates     90 150 "for u in https://crates.io/ https://index.crates.io/config.json https://static.crates.io/; do echo == \$u; curl -s -o /dev/null --max-time 15 -w 'http=%{http_code}\n' \$u; echo curl_rc=\$?; done"
run_item 12_net_docker     90 150 "echo == registry-1.docker.io/v2/; curl -s -o /dev/null --max-time 15 -w 'http=%{http_code}\n' https://registry-1.docker.io/v2/; echo curl_rc=\$?; echo == auth.docker.io; curl -s --max-time 15 -o /dev/null -w 'http=%{http_code}\n' 'https://auth.docker.io/token?service=registry.docker.io&scope=repository:library/alpine:pull'; echo curl_rc=\$?"
run_item 13_net_rustup     90 150 "echo == sh.rustup.rs; curl -s -o /dev/null --max-time 15 -w 'http=%{http_code}\n' https://sh.rustup.rs; echo curl_rc=\$?; echo == static.rust-lang.org; curl -s -o /dev/null --max-time 15 -w 'http=%{http_code}\n' https://static.rust-lang.org/dist/channel-rust-stable.toml.sha256; echo curl_rc=\$?"
run_item 14_proxy_pip      15 30 "env | grep -i proxy; echo proxy_grep_rc=\$?; echo ---PIP-CONFIG---; pip3 config list; echo ---DOCKER-REGISTRY-MIRRORS---; docker info 2>/dev/null | grep -A5 -i mirror"
run_item 15_tools          15 30 "for t in taskset vmstat mpstat git tar curl gzip sha256sum systemd-analyze timeout; do printf '%s: ' \$t; which \$t || echo MISSING; done"
run_item 16_limits_sys     15 30 "echo n=\$(ulimit -n); echo u=\$(ulimit -u); echo ---THP---; cat /sys/kernel/mm/transparent_hugepage/enabled; echo ---TMP---; df -h /tmp; echo ---FILE-MAX---; cat /proc/sys/fs/file-max; echo ---ID---; id; echo ---UPTIME---; cat /proc/uptime; echo ---TIME---; timedatectl || date; echo ---SELINUX---; getenforce"
echo "== survey done; outputs in $OUT_DIR"
