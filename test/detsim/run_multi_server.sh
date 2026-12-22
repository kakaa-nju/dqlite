#!/usr/bin/env bash
# Host-side smoke test for the fixed three-server DetSim Raft prototype.
# It checks: static leader replication, follower NOT_LEADER, and explicit
# leader transfer with client rediscovery/reconnect.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
BUILD=${BUILD:-$ROOT/build-detsim}
NODE="$BUILD/dqlite-detsim-node"
CLIENT="$BUILD/dqlite-detsim-client"
PORT=${PORT:-9440}
TMP=$(mktemp -d)
PIDS=()
cleanup() {
    for pid in "${PIDS[@]:-}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    rm -rf "$TMP"
}
trap cleanup EXIT

if [[ ! -x "$NODE" || ! -x "$CLIENT" ]]; then
    echo "missing $NODE or $CLIENT; build with Makefile.detsim first" >&2
    exit 2
fi

PEERS="1@127.0.0.1:${PORT},2@127.0.0.2:${PORT},3@127.0.0.3:${PORT}"
for id in 1 2 3; do
    mkdir -p "$TMP/node$id"
    "$NODE" "$id" "127.0.0.${id}:${PORT}" "$TMP/node$id" "$PEERS" \
        >"$TMP/node$id.log" 2>&1 &
    PIDS+=("$!")
done
sleep 1

if ! timeout 15 "$CLIENT" "127.0.0.1:${PORT}" simple >"$TMP/simple.out" 2>&1; then
    cat "$TMP/simple.out" >&2
    exit 1
fi
grep -q 'DQLITE_DETSIM_OK' "$TMP/simple.out"
echo "PASS three-server simple replication"

set +e
timeout 10 "$CLIENT" "127.0.0.2:${PORT}" simple >"$TMP/follower.out" 2>&1
follower_rc=$?
set -e
if [[ $follower_rc -eq 0 ]] || ! grep -q 'not leader' "$TMP/follower.out"; then
    echo "follower did not reject SQL as NOT_LEADER" >&2
    cat "$TMP/follower.out" >&2
    exit 1
fi
echo "PASS follower returns NOT_LEADER"

if ! timeout 20 "$CLIENT" "127.0.0.1:${PORT}" transfer 2 >"$TMP/transfer.out" 2>&1; then
    cat "$TMP/transfer.out" >&2
    exit 1
fi
grep -q 'FAILOVER_OK leader_id=2' "$TMP/transfer.out"
echo "PASS leader transfer + rediscovery/reconnect"
echo "ALL MULTI-SERVER SMOKE CASES PASSED"
