#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
NODE="$ROOT/build-detsim-raft/dqlite-detsim-node-raft"
CLIENT="$ROOT/build-detsim-raft/dqlite-detsim-client"
TRACER="/tmp/detsim-phase12-bins/np4/tracer"

if [[ ! -x "$NODE" || ! -x "$CLIENT" ]]; then
    echo "binaries missing; building via Makefile.detsim-raft..." >&2
    make -C "$ROOT" -f Makefile.detsim-raft -j"$(nproc)"
fi

if [[ -z "${SQLITE_CFLAGS:-}" || -z "${SQLITE_LIBS:-}" ]]; then
    if [[ -f /tmp/sqlite-dev/usr/include/sqlite3.h && -f /tmp/sqlite-dev/usr/lib/x86_64-linux-gnu/libsqlite3.a ]]; then
        SQLITE_CFLAGS=${SQLITE_CFLAGS:--I/tmp/sqlite-dev/usr/include}
        SQLITE_LIBS=${SQLITE_LIBS:-"/tmp/sqlite-dev/usr/lib/x86_64-linux-gnu/libsqlite3.a -lm -ldl -lpthread"}
    else
        SQLITE_CFLAGS=${SQLITE_CFLAGS:-$(pkg-config --cflags sqlite3)}
        SQLITE_LIBS=${SQLITE_LIBS:-"$(pkg-config --libs sqlite3) -lm -ldl -lpthread"}
    fi
fi
UV_LIBS="${UV_LIBS:-$(pkg-config --variable=libdir libuv)/libuv.a -lpthread -ldl -lrt}"

mkdir -p /tmp/dqlite-phase3-runs
WORK="$(mktemp -d /tmp/dqlite-phase3-runs/real-raft-smoke.XXXXXX)"
PIDS=()

cleanup() {
    for pid in "${PIDS[@]:-}"; do
        if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
            kill -9 "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
    rm -rf "$WORK"
}
trap cleanup EXIT

start_node() {
    local bin="$1" id="$2" addr="$3" dir="$4" peers="$5" extra="${6:-}"
    # shellcheck disable=SC2086
    "$bin" "$id" "$addr" "$dir" "$peers" $extra >"$dir/node.out" 2>"$dir/node.err" &
    local pid=$!
    PIDS+=("$pid")
    echo "$pid"
}

find_leader_id() {
    local d1="$1" d2="$2" d3="$3"
    python3 - "$d1/node.err" "$d2/node.err" "$d3/node.err" <<'PY'
import sys, re
best = (0, 1)
for idx, path in enumerate(sys.argv[1:], 1):
    try:
        with open(path, "r", errors="replace") as f:
            for ln, line in enumerate(f, 1):
                if "become leader" in line or "-> leader" in line or "convertToLeader" in line:
                    m = re.search(r"term[: ]+(\d+)", line)
                    t = int(m.group(1)) if m else ln
                    if (t, ln) > (best[0], 0):
                        best = (t, idx)
    except FileNotFoundError:
        pass
print(best[1])
PY
}

echo "=== Test 1: 3-node dynamic election, durability, tx_conflict, SIGKILL leader failover & restart ==="
PORT_BASE=19100
P1="127.0.0.1:$PORT_BASE"
P2="127.0.0.1:$((PORT_BASE + 1))"
P3="127.0.0.1:$((PORT_BASE + 2))"
PEERS="1@$P1,2@$P2,3@$P3"
D1="$WORK/c1-n1"; D2="$WORK/c1-n2"; D3="$WORK/c1-n3"
mkdir -p "$D1" "$D2" "$D3"

PID1="$(start_node "$NODE" 1 "$P1" "$D1" "$PEERS" "--election-ms 300 --heartbeat-ms 100")"
PID2="$(start_node "$NODE" 2 "$P2" "$D2" "$PEERS" "--election-ms 300 --heartbeat-ms 100")"
PID3="$(start_node "$NODE" 3 "$P3" "$D3" "$PEERS" "--election-ms 300 --heartbeat-ms 100")"

sleep 1.0

timeout 15 "$CLIENT" "$P1" durability 6 --peers "$PEERS"
timeout 15 "$CLIENT" "$P1" tx_conflict --peers "$PEERS"

for d in "$D1" "$D2" "$D3"; do
    test -s "$d/raft_meta"
    test -s "$d/raft_log"
done

LEADER_ID="$(find_leader_id "$D1" "$D2" "$D3")"
echo "Detected leader node: $LEADER_ID"
case "$LEADER_ID" in
    1) kill -9 "$PID1"; wait "$PID1" 2>/dev/null || true; sleep 1.0; PID1="$(start_node "$NODE" 1 "$P1" "$D1" "$PEERS" "--election-ms 300 --heartbeat-ms 100")" ;;
    2) kill -9 "$PID2"; wait "$PID2" 2>/dev/null || true; sleep 1.0; PID2="$(start_node "$NODE" 2 "$P2" "$D2" "$PEERS" "--election-ms 300 --heartbeat-ms 100")" ;;
    3) kill -9 "$PID3"; wait "$PID3" 2>/dev/null || true; sleep 1.0; PID3="$(start_node "$NODE" 3 "$P3" "$D3" "$PEERS" "--election-ms 300 --heartbeat-ms 100")" ;;
esac

sleep 1.0

timeout 15 "$CLIENT" "$P2" durability 8 --peers "$PEERS"
timeout 15 "$CLIENT" "$P3" tx_conflict --peers "$PEERS"

kill -9 "$PID1" "$PID2" "$PID3" 2>/dev/null || true
wait "$PID1" "$PID2" "$PID3" 2>/dev/null || true
echo "Test 1 PASSED"

echo "=== Test 2: Real Raft snapshot + log compaction + restart (threshold=3, trailing=1) ==="
# Note: Phase-1's #ifdef DQLITE_DETSIM shadow-SHM shim in src/vfs.c omits
# vfsPublishShm(f) after sqlite3_wal_checkpoint_v2(SQLITE_CHECKPOINT_TRUNCATE)
# in vfsCheckpoint(), which triggers src/vfs.c:1236 on post-checkpoint writes.
# Because src/vfs.c is left unmodified here, link a temporary host-only real-VFS
# binary to verify detsim_raft_io snapshot_put/compaction/reload end-to-end.
NODE_REAL="$WORK/dqlite-detsim-node-raft-realvfs"
# shellcheck disable=SC2086
cc -D_GNU_SOURCE -DDQLITE_VERSION_BUILD_TAG='"detsim-raft"' -DRAFT_API= \
    -I"$ROOT/include" -I"$ROOT/src" -I"$ROOT/src/detsim" $SQLITE_CFLAGS \
    -O1 -g3 -gdwarf-4 -std=gnu11 -fno-omit-frame-pointer -pthread \
    -c "$ROOT/src/vfs.c" -o "$WORK/vfs_real.o"
# shellcheck disable=SC2086
cc -pthread -static -o "$NODE_REAL" \
    "$ROOT/build-detsim-raft/src/detsim/detsim_node_raft_main.o" \
    "$WORK/vfs_real.o" \
    "$ROOT/build-detsim-raft/libdqlite-detsim-raft.a" \
    $SQLITE_LIBS $UV_LIBS 2>/dev/null

PORT_BASE2=19200
Q1="127.0.0.1:$PORT_BASE2"
Q2="127.0.0.1:$((PORT_BASE2 + 1))"
Q3="127.0.0.1:$((PORT_BASE2 + 2))"
PEERS2="1@$Q1,2@$Q2,3@$Q3"
E1="$WORK/c2-n1"; E2="$WORK/c2-n2"; E3="$WORK/c2-n3"
mkdir -p "$E1" "$E2" "$E3"

QID1="$(start_node "$NODE_REAL" 1 "$Q1" "$E1" "$PEERS2" "--election-ms 300 --heartbeat-ms 100 --snapshot-threshold 3 --snapshot-trailing 1")"
QID2="$(start_node "$NODE_REAL" 2 "$Q2" "$E2" "$PEERS2" "--election-ms 300 --heartbeat-ms 100 --snapshot-threshold 3 --snapshot-trailing 1")"
QID3="$(start_node "$NODE_REAL" 3 "$Q3" "$E3" "$PEERS2" "--election-ms 300 --heartbeat-ms 100 --snapshot-threshold 3 --snapshot-trailing 1")"

sleep 1.0

timeout 15 "$CLIENT" "$Q1" snap_stress 10 --peers "$PEERS2"
sleep 0.5

SNAP_COUNT=0
for d in "$E1" "$E2" "$E3"; do
    if [[ -s "$d/raft_snap" ]]; then
        SNAP_COUNT=$((SNAP_COUNT + 1))
        echo "Snapshot present in $d ($(stat -c%s "$d/raft_snap") bytes)"
    fi
done
if [[ "$SNAP_COUNT" -lt 1 ]]; then
    echo "FAIL: no raft_snap file was created under snapshot-threshold=3!" >&2
    exit 1
fi

kill -9 "$QID1" "$QID2" "$QID3" 2>/dev/null || true
wait "$QID1" "$QID2" "$QID3" 2>/dev/null || true
sleep 0.3

QID1="$(start_node "$NODE_REAL" 1 "$Q1" "$E1" "$PEERS2" "--election-ms 300 --heartbeat-ms 100 --snapshot-threshold 3 --snapshot-trailing 1")"
QID2="$(start_node "$NODE_REAL" 2 "$Q2" "$E2" "$PEERS2" "--election-ms 300 --heartbeat-ms 100 --snapshot-threshold 3 --snapshot-trailing 1")"
QID3="$(start_node "$NODE_REAL" 3 "$Q3" "$E3" "$PEERS2" "--election-ms 300 --heartbeat-ms 100 --snapshot-threshold 3 --snapshot-trailing 1")"
sleep 1.0

timeout 15 "$CLIENT" "$Q1" snap_stress 12 --peers "$PEERS2"
kill -9 "$QID1" "$QID2" "$QID3" 2>/dev/null || true
wait "$QID1" "$QID2" "$QID3" 2>/dev/null || true
echo "Test 2 PASSED (snap_files=$SNAP_COUNT)"

if [[ -x "$TRACER" ]]; then
    echo "=== Test 3: DetSim np4 smoke (startup + VFS persistence + crash 0 powerloss + reload) ==="
    DS="$WORK/detsim-np4"
    mkdir -p "$DS"
    DPEERS="1@127.0.0.1:9101,2@127.0.0.2:9101,3@127.0.0.3:9101"
    cat >"$DS/config.json" <<EOF
{
  "Loglevel": 1,
  "Nodes": 4,
  "Tracee": [
    ["$NODE", "1", "127.0.0.1:9101", "/data/n1", "$DPEERS", "--election-ms", "300", "--heartbeat-ms", "100"],
    ["$NODE", "2", "127.0.0.2:9101", "/data/n2", "$DPEERS", "--election-ms", "300", "--heartbeat-ms", "100"],
    ["$NODE", "3", "127.0.0.3:9101", "/data/n3", "$DPEERS", "--election-ms", "300", "--heartbeat-ms", "100"],
    ["$CLIENT", "127.0.0.1:9101", "durability", "2", "--peers", "$DPEERS"]
  ],
  "Addr": ["127.0.0.1", "127.0.0.2", "127.0.0.3", "127.0.0.4"],
  "WorkingDir": "$DS",
  "Checkpoint": ["write", "connect", "openat"],
  "RuntimeProfile": {
    "fixed_layout": true,
    "startup_syscalls": [10, 10, 10, 10]
  }
}
EOF
    {
        for _ in $(seq 1 15); do
            for n in 0 1 2; do
                printf 'sw %d\n' "$n"
                for _ in $(seq 1 60); do printf 'si\n'; done
            done
        done
        printf 'crash 0 powerloss\n'
        for _ in $(seq 1 6); do
            for n in 0 1 2; do
                printf 'sw %d\n' "$n"
                for _ in $(seq 1 40); do printf 'si\n'; done
            done
        done
        printf 'q\n'
    } >"$DS/batch.txt"
    (cd "$DS" && timeout 45 "$TRACER" -n -b "$DS/batch.txt" -c "$DS/config.json") >"$DS/run.log" 2>&1
    grep -aq "bootstrapped id=1" "$DS/run.log"
    grep -aq "bootstrapped id=2" "$DS/run.log"
    grep -aq "bootstrapped id=3" "$DS/run.log"
    grep -aq "getrandom(" "$DS/run.log"
    grep -aq "reloading persisted state id=1" "$DS/run.log"
    if grep -aq "DetSim state/execution error\|exited with status" "$DS/run.log"; then
        echo "FAIL: DetSim reported error or tracee exit" >&2
        tail -n 30 "$DS/run.log" >&2
        exit 1
    fi
    echo "Test 3 PASSED"
fi

echo "ALL_REAL_RAFT_SMOKE_TESTS_PASSED"
