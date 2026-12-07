#!/usr/bin/env bash
# Sets up and tears down rented benchmark VMs from your laptop, over SSH.
# You create and delete the Ubuntu VMs in the provider's console; this script
# does everything in between.
#
#   ./machine.sh up server=root@IP client=root@IP [REF]
#                        bootstrap one or both (REF: branch/commit, default main)
#   ./machine.sh ls      machines, their Rex hosts and server state
#   ./machine.sh ssh server|client [CMD..]
#   ./machine.sh pull    copy results from both machines to benchmarks/
#   ./machine.sh down    pull, then forget the machines (Rex hosts, known_hosts)
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
BENCH=$(cd "$HERE/.." && pwd)
STATE=${HAMILTON_BENCH_STATE:-$HOME/.config/hamilton-bench}
REPO_URL=${REPO_URL:-https://github.com/beshubh/hamilton_db.git}
SSH_OPTS=(-o StrictHostKeyChecking=accept-new -o ServerAliveInterval=30 -o ConnectTimeout=10)

die() { echo "machine.sh: $*" >&2; exit 1; }
log() { echo "[$(date -u +%H:%M:%S)] $*" >&2; }

addr() { # role -> user@ip, from the state file
    [ -f "$STATE/$1" ] && cat "$STATE/$1" || die "no $1 machine; run ./machine.sh up $1=root@IP"
}
on() { local a; a=$(addr "$1"); shift; ssh "${SSH_OPTS[@]}" "$a" "$@"; }
rex_() { command -v rex > /dev/null && rex "$@"; }

register() { # role user@ip
    local label=hb-$1 url=ssh://$2
    rex_ hosts remove "$label" > /dev/null 2>&1 || true
    if rex_ hosts add "$label" "$url" > /dev/null; then
        log "$1: Rex host $label -> $url (if the app doesn't list it, Add Remote Host with that URL)"
    else
        log "$1: rex CLI not found; in the Rex app, Add Remote Host: $url"
    fi
}

bootstrap() { # role user@ip ref
    local role=$1 a=$2 ref=$3 rc
    ssh "${SSH_OPTS[@]}" -o BatchMode=yes "$a" true || die "$role: cannot ssh to $a"
    scp -q "${SSH_OPTS[@]}" "$HERE/bootstrap.sh" "$a:bootstrap.sh"
    # Detached, so a dropped SSH connection doesn't kill a 10-minute build.
    ssh "${SSH_OPTS[@]}" "$a" "rm -f bootstrap.rc; setsid nohup bash -c \
        'bash bootstrap.sh $role $REPO_URL $ref; echo \$? > bootstrap.rc' > bootstrap.log 2>&1 < /dev/null &"
    ssh "${SSH_OPTS[@]}" "$a" 'until [ -f bootstrap.rc ]; do sleep 2; done & w=$!
        tail -n +1 -f --pid=$w bootstrap.log'
    rc=$(ssh "${SSH_OPTS[@]}" "$a" cat bootstrap.rc)
    [ "$rc" = 0 ] || die "$role: bootstrap failed ($rc); see bootstrap.log on $a"
    echo "$a" > "$STATE/$role"
    register "$role" "$a"
}

# The client reaches the server over the private network when there is one.
link() {
    local s priv pub host
    s=$(addr server)
    pub=${s#*@}
    priv=$(on server "hostname -I | awk '{print \$1}'")
    if [ "$priv" != "$pub" ] && on client "timeout 3 bash -c '</dev/tcp/$priv/22'" 2> /dev/null; then
        host=$priv
    else
        host=$pub
        log "client can't reach the server's private IP $priv; using public $pub (slower, and open TCP 6942)"
    fi
    # /etc/environment reaches every SSH and Rex shell, interactive or not.
    on client "sed -i '/^HOST=/d' /etc/environment; echo 'HOST=$host' >> /etc/environment"
    log "client: HOST=$host"
}

cmd_up() {
    local ref=main arg pids=() role a
    mkdir -p "$STATE"
    for arg in "$@"; do
        case $arg in
            server=* | client=*) ;;
            *=*) die "unknown role in $arg" ;;
            *) ref=$arg ;;
        esac
    done
    git -C "$BENCH" fetch -q origin "$ref" 2> /dev/null &&
        [ "$(git -C "$BENCH" rev-parse HEAD)" = "$(git -C "$BENCH" rev-parse FETCH_HEAD)" ] ||
        log "note: the VMs build origin/$ref, not your local HEAD; push first to measure local commits"
    for arg in "$@"; do
        case $arg in server=* | client=*) ;; *) continue ;; esac
        role=${arg%%=*} a=${arg#*=}
        [[ $a == *@* ]] || a=root@$a
        mkdir -p "$STATE/logs"
        log "$role: bootstrapping $a at $ref, log in $STATE/logs/$role.log"
        (bootstrap "$role" "$a" "$ref" 2>&1 | tee "$STATE/logs/$role.log" | sed -u "s/^/[$role] /"; exit "${PIPESTATUS[0]}") &
        pids+=($!)
    done
    [ ${#pids[@]} -gt 0 ] || die "usage: ./machine.sh up server=root@IP client=root@IP [REF]"
    local failed=0 p
    for p in "${pids[@]}"; do wait "$p" || failed=1; done
    [ "$failed" = 0 ] || die "a bootstrap failed; rerun up for that role (it's idempotent)"
    [ -f "$STATE/server" ] && [ -f "$STATE/client" ] && link
    cmd_ls
}

cmd_ls() {
    local role a
    for role in server client; do
        [ -f "$STATE/$role" ] || { printf '%-7s -\n' "$role"; continue; }
        a=$(cat "$STATE/$role")
        printf '%-7s %-24s rex host hb-%s  ' "$role" "$a" "$role"
        if [ "$role" = server ]; then
            on server 'p=$(cat /mnt/hamilton/server.pid 2>/dev/null) && kill -0 $p 2>/dev/null && echo "hamilton-server running ($p)" || echo "hamilton-server stopped"' 2> /dev/null || echo unreachable
        else
            on client 'grep -o "^HOST=.*" /etc/environment || echo "HOST unset"' 2> /dev/null || echo unreachable
        fi
    done
}

cmd_pull() {
    local a
    if [ -f "$STATE/client" ]; then
        a=$(addr client)
        mkdir -p "$BENCH/results"
        rsync -az -e "ssh ${SSH_OPTS[*]}" "$a:hamilton_db/benchmarks/results/" "$BENCH/results/" || log "client: no results"
        log "client results -> $BENCH/results/"
    fi
    if [ -f "$STATE/server" ]; then
        a=$(addr server)
        mkdir -p "$BENCH/server-results"
        rsync -az -e "ssh ${SSH_OPTS[*]}" "$a:hamilton_db/benchmarks/server-results/" "$BENCH/server-results/" || log "server: no results"
        log "server results -> $BENCH/server-results/"
    fi
}

cmd_down() {
    local role a
    cmd_pull
    for role in server client; do
        [ -f "$STATE/$role" ] || continue
        a=$(cat "$STATE/$role")
        rex_ hosts remove "hb-$role" > /dev/null 2>&1 || true
        ssh-keygen -R "${a#*@}" > /dev/null 2>&1 || true
        rm -f "$STATE/$role"
        log "$role: forgot $a. Delete the VM in your provider's console to stop billing."
    done
}

case ${1:-} in
    up) shift; cmd_up "$@" ;;
    ls) cmd_ls ;;
    ssh) shift; r=${1:-}; shift || true; [ -n "$r" ] || die "ssh server|client"; a=$(addr "$r"); exec ssh -t "${SSH_OPTS[@]}" "$a" "$@" ;;
    pull) cmd_pull ;;
    down) cmd_down ;;
    *) sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
