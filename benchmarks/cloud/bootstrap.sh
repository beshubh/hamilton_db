#!/usr/bin/env bash
# Runs on a fresh Ubuntu VM as root; machine.sh copies it there. Installs Rex,
# Claude Code and the benchmark tools for one role, and is safe to rerun.
#
#   bootstrap.sh server|client REPO_URL REF
set -euo pipefail

ROLE=$1 REPO_URL=$2 REF=$3
REPO=$HOME/hamilton_db
export DEBIAN_FRONTEND=noninteractive

log() { echo "[$(date -u +%H:%M:%S)] bootstrap: $*"; }

log "base packages"
apt-get update -q
apt-get install -yq git curl ca-certificates rsync tmux htop

if ! command -v rex >/dev/null; then
    log "rex"
    curl -fsSL https://pkgs.superlogical.com/rex/install.sh | sh
fi
# Keeps the Rex server, and the tabs running benchmarks, alive across SSH
# disconnects and reboots.
loginctl enable-linger "$(id -un)"
# Over SSH, Rex starts its server on demand anyway, so this is not fatal.
rex server install || log "warning: rex server install failed"

if [ ! -x "$HOME/.local/bin/claude" ]; then
    log "claude code"
    curl -fsSL https://claude.ai/install.sh | bash
fi
grep -q '.local/bin' "$HOME/.bashrc" || echo 'export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"' >> "$HOME/.bashrc"

log "repo at $REF"
[ -d "$REPO/.git" ] || git clone "$REPO_URL" "$REPO"
git -C "$REPO" fetch -q origin
git -C "$REPO" checkout -q --detach "origin/$REF" 2>/dev/null || git -C "$REPO" checkout -q --detach "$REF"

mount_nvme() {
    mountpoint -q /mnt/hamilton && return
    mkdir -p /mnt/hamilton
    # A local NVMe disk (instance store) with no partitions, filesystem or mount.
    local d
    for d in $(lsblk -dnpo NAME,TYPE | awk '$2 == "disk" && $1 ~ /nvme/ {print $1}'); do
        [ "$(lsblk -npo NAME "$d" | wc -l)" -eq 1 ] || continue
        [ -z "$(blkid -o value -s TYPE "$d" 2>/dev/null)" ] || continue
        log "formatting $d for /mnt/hamilton"
        mkfs.ext4 -qF "$d"
        mount -o noatime "$d" /mnt/hamilton
        return
    done
    log "no spare NVMe disk; data goes on the root disk"
}

case $ROLE in
    server)
        mount_nvme
        "$REPO/benchmarks/server.sh" setup
        ;;
    client)
        "$REPO/benchmarks/client.sh" setup
        ;;
    *) echo "unknown role $ROLE" >&2; exit 1 ;;
esac
log "done: $ROLE ready at $(git -C "$REPO" rev-parse --short HEAD)"
