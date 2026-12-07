#!/usr/bin/env bash
# Runs the OLTP benchmark suite against a hamilton-server (or Postgres) from
# the client machine. See README.md.
#
#   ./client.sh setup          install go-ycsb, pgbench and psql (Ubuntu)
#   ./client.sh check          connect and print what will run
#   ./client.sh load           create and fill usertable and accounts
#   ./client.sh run [SUITE..]  run suites (default: all of $SUITES)
#   ./client.sh all            load, then run every suite
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)

HOST=${HOST:-}
PORT=${PORT:-6942}
DB=${DB:-ycsb}
PGUSER=${PGUSER:-$(id -un)}
PGPASSWORD=${PGPASSWORD:-}
export PGUSER PGPASSWORD

RECORDS=${RECORDS:-10000000}
LOAD_THREADS=${LOAD_THREADS:-64}
THREADS=${THREADS:-"1 8 32 64 128 256"}
DURATION=${DURATION:-120}
WARMUP=${WARMUP:-30}
SUITES=${SUITES:-"read_only read_heavy write_heavy update_only insert_only conflict"}
ACCOUNTS=${ACCOUNTS:-1000000}
HOT=${HOT:-"10 100 1000 10000 1000000"}
CONFLICT_CLIENTS=${CONFLICT_CLIENTS:-"64"}
MAX_TRIES=${MAX_TRIES:-10}
LABEL=${LABEL:-hamilton}
YCSB=${YCSB:-$HOME/go-ycsb/go-ycsb}
OUT=${OUT:-$HERE/results/$(date -u +%Y%m%dT%H%M%SZ)-$LABEL}

die() { echo "client.sh: $*" >&2; exit 1; }
log() { echo "[$(date -u +%H:%M:%S)] $*" >&2; }

pg_bin() {
    # Debian puts pgbench outside PATH; take the newest one.
    local b
    b=$(command -v "$1" 2>/dev/null || ls -d /usr/lib/postgresql/*/bin/"$1" 2>/dev/null | sort -V | tail -1)
    [ -n "$b" ] || die "$1 not found; run ./client.sh setup"
    echo "$b"
}

psql_() { "$(pg_bin psql)" -h "$HOST" -p "$PORT" -d "$DB" -v ON_ERROR_STOP=1 -X "$@"; }

ycsb_conn() {
    echo "-p pg.host=$HOST -p pg.port=$PORT -p pg.db=$DB -p pg.sslmode=disable -p pg.user=$PGUSER"
    [ -z "$PGPASSWORD" ] || echo " -p pg.password=$PGPASSWORD"
}

nproc_() { nproc 2>/dev/null || sysctl -n hw.ncpu; }

min() { [ "$1" -lt "$2" ] && echo "$1" || echo "$2"; }

record() { # kind suite threads param start end file
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$@" >> "$OUT/manifest.tsv"
}

# go-ycsb has no time limit, but on SIGINT it stops and prints the summary.
# A second SIGINT makes it exit without one, so send exactly one ourselves:
# some `timeout` builds (uutils) signal twice and SIGKILL right after.
ycsb() { # secs outfile ycsb-args...
    local secs=$1 file=$2 pid watchdog rc=0
    shift 2
    # shellcheck disable=SC2046
    "$YCSB" "$@" $(ycsb_conn) -p outputstyle=json > "$file" 2>&1 &
    pid=$!
    ( sleep "$secs"; kill -INT "$pid"; sleep 60; kill -KILL "$pid" ) 2> /dev/null &
    watchdog=$!
    wait "$pid" || rc=$?
    kill "$watchdog" 2> /dev/null || true
    [ "$rc" -eq 0 ] || { tail -5 "$file" >&2; die "go-ycsb failed (exit $rc), see $file"; }
}

cmd_setup() {
    sudo apt-get update
    sudo apt-get install -y git golang-go postgresql-client python3
    if [ ! -x "$YCSB" ]; then
        git clone --depth 1 https://github.com/pingcap/go-ycsb "$(dirname "$YCSB")"
        # `go install` fails on go-ycsb's replace directives; build in place.
        (cd "$(dirname "$YCSB")" && go build -o "$YCSB" ./cmd/go-ycsb)
    fi
    local v
    v=$("$(pg_bin pgbench)" --version | grep -oE '[0-9]+' | head -1)
    [ "$v" -ge 15 ] || die "pgbench $v has no --max-tries; install postgresql-client-16 or newer from apt.postgresql.org"
    log "ready: $YCSB, $(pg_bin pgbench) ($v)"
}

cmd_check() {
    [ -n "$HOST" ] || die "set HOST to the server's private IP"
    [ -x "$YCSB" ] || die "no go-ycsb at $YCSB; run ./client.sh setup"
    psql_ -Atc "SELECT 1" > /dev/null || die "cannot reach $HOST:$PORT"
    log "connected to $HOST:$PORT, database $DB"
    for t in usertable accounts; do
        printf '  %-10s ' "$t"
        psql_ -Atc "SELECT count(*) FROM $t" 2> /dev/null || echo "missing"
    done
    cat >&2 <<EOF
  suites    $SUITES
  threads   $THREADS ($DURATION s each, $WARMUP s warmup per suite)
  conflict  hot=$HOT, clients=$CONFLICT_CLIENTS, max tries $MAX_TRIES
  records   $RECORDS (load with $LOAD_THREADS threads), accounts $ACCOUNTS
  results   $OUT
EOF
}

start_out() {
    mkdir -p "$OUT"
    [ -f "$OUT/env.txt" ] || {
        echo "label=$LABEL host=$HOST port=$PORT records=$RECORDS accounts=$ACCOUNTS"
        echo "threads=$THREADS duration=$DURATION warmup=$WARMUP hot=$HOT conflict_clients=$CONFLICT_CLIENTS max_tries=$MAX_TRIES"
        echo "client: $(uname -a), $(nproc_) cpus"
        echo "started: $(date -u +%FT%TZ)"
    } > "$OUT/env.txt"
}

cmd_load() {
    cmd_check
    start_out
    log "loading $RECORDS rows into usertable"
    psql_ -qc "DROP TABLE IF EXISTS usertable"
    local start
    start=$(date +%s)
    # A load stops when it has inserted every row; the timeout is a backstop.
    ycsb 86400 "$OUT/load.txt" load postgresql -P "$HERE/workloads/insert_only" \
        -p recordcount="$RECORDS" -p threadcount="$LOAD_THREADS"
    record ycsb load "$LOAD_THREADS" - "$start" "$(date +%s)" load.txt

    log "loading $ACCOUNTS rows into accounts"
    psql_ -qc "DROP TABLE IF EXISTS accounts"
    psql_ -qc "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)"
    python3 - "$ACCOUNTS" <<'EOF' | psql_ -q
import sys
n = int(sys.argv[1])
for s in range(1, n + 1, 1000):
    rows = ",".join(f"({i},0)" for i in range(s, min(s + 1000, n + 1)))
    print(f"INSERT INTO accounts VALUES {rows};")
EOF
}

ycsb_suite() {
    local w=$1 t start file extra=() n=0
    [ -f "$HERE/workloads/$w" ] || die "no workload $w"
    log "$w: warmup $WARMUP s"
    insert_range() { # each insert_only run inserts from its own starting key
        n=$((n + 1))
        extra=(-p recordcount=$((RECORDS + n * 1000000000)))
    }
    [ "$w" = insert_only ] && insert_range || extra=(-p recordcount="$RECORDS")
    ycsb "$WARMUP" "$OUT/$w-warmup.txt" run postgresql -P "$HERE/workloads/$w" \
        "${extra[@]}" -p threadcount="${THREADS##* }"
    for t in $THREADS; do
        [ "$w" = insert_only ] && insert_range
        file="ycsb-$w-t$t.txt"
        log "$w: $t threads, $DURATION s"
        start=$(date +%s)
        ycsb "$DURATION" "$OUT/$file" run postgresql -P "$HERE/workloads/$w" \
            "${extra[@]}" -p threadcount="$t"
        record ycsb "$w" "$t" - "$start" "$(date +%s)" "$file"
    done
}

pgbench_() { # secs hot clients outfile
    local c=$3
    "$(pg_bin pgbench)" -h "$HOST" -p "$PORT" -n -M prepared -f "$HERE/transfer.sql" \
        -D hot="$2" -c "$c" -j "$(min "$c" "$(nproc_)")" -T "$1" \
        --max-tries="$MAX_TRIES" --failures-detailed -P 10 "$DB" > "$4" 2>&1 ||
        { tail -5 "$4" >&2; die "pgbench failed, see $4"; }
}

conflict_suite() {
    local hot c start file sum
    log "conflict: warmup $WARMUP s"
    pgbench_ "$WARMUP" "$ACCOUNTS" "${CONFLICT_CLIENTS##* }" "$OUT/conflict-warmup.txt"
    for hot in $HOT; do
        [ "$hot" -le "$ACCOUNTS" ] || { log "skipping hot=$hot > ACCOUNTS"; continue; }
        for c in $CONFLICT_CLIENTS; do
            file="conflict-hot$hot-c$c.txt"
            log "conflict: hot=$hot, $c clients, $DURATION s"
            start=$(date +%s)
            pgbench_ "$DURATION" "$hot" "$c" "$OUT/$file"
            record pgbench conflict "$c" "$hot" "$start" "$(date +%s)" "$file"
            sum=$(psql_ -Atc "SELECT sum(balance) FROM accounts")
            echo "invariant: sum(balance) = $sum" >> "$OUT/$file"
            [ "$sum" = 0 ] || log "WARNING: sum(balance) = $sum, not 0: a transfer was half applied"
        done
    done
}

cmd_run() {
    cmd_check
    start_out
    local s
    for s in ${*:-$SUITES}; do
        case $s in
            conflict) conflict_suite ;;
            *) ycsb_suite "$s" ;;
        esac
    done
    echo "finished: $(date -u +%FT%TZ)" >> "$OUT/env.txt"
    python3 "$HERE/summarize.py" "$OUT"
    if command -v uv > /dev/null; then uv run -q "$HERE/plot.py" "$OUT" || true; fi
}

case ${1:-} in
    setup) cmd_setup ;;
    check) cmd_check ;;
    load) cmd_load ;;
    run) shift; cmd_run "$@" ;;
    all) cmd_load; cmd_run ;;
    *) sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
