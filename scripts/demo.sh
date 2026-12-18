#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
binary=${KVRAFT_BIN:-"$root/bin/kvraft"}
if [[ -z "${KVRAFT_BIN:-}" && ! -x "$binary" ]]; then
    binary="$root/target/release/kvraft"
fi
if [[ ! -x "$binary" ]]; then
    echo "Build with cargo build --release --locked, or set KVRAFT_BIN to the extracted binary." >&2
    exit 1
fi

# The harness uses temporary data and automatically assigned loopback ports.
export KVRAFT_WAL_BACKEND=${KVRAFT_WAL_BACKEND:-blocking}
export PYTHONDONTWRITEBYTECODE=1
exec python3 -u "$root/scripts/partition-check.py" --binary "$binary" \
    --mixed-failover --seconds 20 --rounds 1 --workers 4 --rate 80 \
    --value-bytes 4096 --snapshot-every 64 "$@"
