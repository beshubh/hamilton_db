#!/usr/bin/env bash
# Builds and runs hamilton-server on the server machine. See README.md.
#
#   ./server.sh setup          install build tools, perf, fio; build release
#   ./server.sh disk           measure fdatasync latency where the data lives
#   ./server.sh start          start a fresh database (deletes the old one)
#   ./server.sh stop
#   ./server.sh monitor        record log syncs, CPU and disk per second
#   ./server.sh profile [SECS] record a CPU profile with samply (default 30 s)
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=${REPO:-$(cd "$HERE/.." && pwd)}
DATA_DIR=${DATA_DIR:-/mnt/hamilton}
PORT=${PORT:-6942}
# 4 KiB frames; default a quarter of RAM.
POOL_SIZE=${POOL_SIZE:-$(($(awk '/MemTotal/ {print $2}' /proc/meminfo) / 4 / 4))}

BIN=$REPO/target/release/hamilton-server
DB=$DATA_DIR/bench.db
PIDFILE=$DATA_DIR/server.pid
# Each start gets a results folder; monitor and profile write to the latest.
OUTFILE=$DATA_DIR/results-dir
OUT=${OUT:-$(cat "$OUTFILE" 2>/dev/null || echo "$HERE/server-results/setup")}

die() { echo "server.sh: $*" >&2; exit 1; }
log() { echo "[$(date -u +%H:%M:%S)] $*" >&2; }

pid() { [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null && cat "$PIDFILE"; }

cmd_setup() {
    sudo apt-get update
    sudo apt-get install -y build-essential pkg-config git fio sysstat \
        linux-tools-common "linux-tools-$(uname -r)"
    command -v cargo >/dev/null || {
        curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
        # shellcheck disable=SC1091
        . "$HOME/.cargo/env"
    }
    command -v samply >/dev/null || cargo install --locked samply
    # perf and samply read the server's counters and stacks.
    sudo sysctl -w kernel.perf_event_paranoid=1 kernel.kptr_restrict=0
    (cd "$REPO" && cargo build --release -p hamilton-server)
    log "built $BIN at $(git -C "$REPO" rev-parse --short HEAD)"
}

cmd_disk() {
    mkdir -p "$OUT" "$DATA_DIR/fio"
    log "fdatasync latency of one 8 KiB write at a time in $DATA_DIR (60 s)"
    fio --name=commit --directory="$DATA_DIR/fio" --rw=write --bs=8k --size=1g \
        --fdatasync=1 --ioengine=sync --runtime=60 --time_based \
        --output="$OUT/fio-fdatasync.txt"
    rm -rf "$DATA_DIR/fio"
    grep -A12 'sync (usec)\|sync (nsec)\|sync (msec)' "$OUT/fio-fdatasync.txt" | head -14
    log "saved $OUT/fio-fdatasync.txt"
}

cmd_start() {
    [ -x "$BIN" ] || die "no $BIN; run ./server.sh setup"
    cmd_stop
    OUT=$HERE/server-results/$(date -u +%Y%m%dT%H%M%SZ)
    mkdir -p "$DATA_DIR" "$OUT"
    echo "$OUT" > "$OUTFILE"
    # A fresh start needs every file gone: a stale .meta breaks opening.
    rm -f "$DB" "$DATA_DIR/bench.meta" "$DATA_DIR"/bench.log.*
    {
        echo "commit: $(git -C "$REPO" rev-parse HEAD)"
        echo "pool_size: $POOL_SIZE frames ($((POOL_SIZE * 4 / 1024 / 1024)) GiB)"
        echo "data_dir: $DATA_DIR on $(df -h --output=source,fstype "$DATA_DIR" | tail -1)"
        echo "server: $(uname -a), $(nproc) cpus, $(free -g | awk '/Mem:/ {print $2}') GiB RAM"
        lscpu | grep -E 'Model name|^CPU\(s\)|Thread|NUMA node\(s\)'
    } > "$OUT/server-env.txt"
    HAMILTON_LOG=${HAMILTON_LOG:-info} nohup "$BIN" --host 0.0.0.0 --port "$PORT" \
        --pool-size "$POOL_SIZE" "$DB" > "$OUT/server.log" 2>&1 &
    echo $! > "$PIDFILE"
    sleep 1
    pid >/dev/null || { cat "$OUT/server.log"; die "server did not start"; }
    log "hamilton-server $(cat "$PIDFILE") on 0.0.0.0:$PORT, pool $POOL_SIZE frames, log in $OUT/server.log"
}

cmd_stop() {
    local p
    p=$(pid) || return 0
    kill -INT "$p"
    for _ in $(seq 60); do kill -0 "$p" 2>/dev/null || break; sleep 1; done
    kill -0 "$p" 2>/dev/null && die "server $p did not stop"
    rm -f "$PIDFILE"
    log "stopped $p"
}

cmd_monitor() {
    local p
    p=$(pid) || die "server is not running"
    mkdir -p "$OUT"
    log "recording into $OUT until Ctrl-C"
    iostat -dxmty 1 > "$OUT/iostat.txt" &
    mpstat -P ALL 1 > "$OUT/mpstat.txt" &
    pidstat -u -r -p "$p" 1 > "$OUT/pidstat.txt" &
    trap 'kill $(jobs -p) 2>/dev/null; log "saved $OUT"' EXIT
    # Every log sync is an fdatasync, but so are data-file syncs at
    # checkpoints, so commits/sync from this is a lower bound.
    local start
    start=$(date +%s)
    sudo perf stat -e 'syscalls:sys_enter_fdatasync' -p "$p" -I 1000 -x, 2>&1 >/dev/null |
        awk -F, -v s="$start" '$1 ~ /^ *[0-9.]+$/ { printf "%d,%s\n", s + $1, $2; fflush() }' \
            > "$OUT/fdatasync.csv"
}

cmd_profile() {
    local p secs=${1:-30}
    p=$(pid) || die "server is not running"
    mkdir -p "$OUT"
    log "profiling $p for $secs s"
    samply record --save-only -o "$OUT/profile-$(date -u +%H%M%S).json.gz" -p "$p" -d "$secs"
    log "open with: samply load $OUT/profile-*.json.gz"
}

case ${1:-} in
    setup) cmd_setup ;;
    disk) cmd_disk ;;
    start) cmd_start ;;
    stop) cmd_stop ;;
    monitor) cmd_monitor ;;
    profile) shift; cmd_profile "$@" ;;
    *) sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
