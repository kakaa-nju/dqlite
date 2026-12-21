#!/usr/bin/env bash
# Validate the four DetSim adaptation cases against the real dqlite wire
# protocol: prepared statements, fragmented row streams, two concurrent
# clients, and snapshot restore followed by more transactions.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
DETSIM_ROOT=${DETSIM_ROOT:-$(cd "$ROOT/../../DetSim-agent/DetSim" && pwd)}
BUILD=${BUILD:-$ROOT/build-detsim}
DETSIM_TIMEOUT=${DETSIM_TIMEOUT:-180}

if [[ -z "${SQLITE_CFLAGS:-}" || -z "${SQLITE_LIBS:-}" ]]; then
    if [[ -f /tmp/sqlite-dev/usr/include/sqlite3.h && -f /tmp/sqlite-dev/usr/lib/x86_64-linux-gnu/libsqlite3.a ]]; then
        SQLITE_CFLAGS=${SQLITE_CFLAGS:--I/tmp/sqlite-dev/usr/include}
        SQLITE_LIBS=${SQLITE_LIBS:-"/tmp/sqlite-dev/usr/lib/x86_64-linux-gnu/libsqlite3.a -lm -ldl -lpthread"}
    else
        SQLITE_CFLAGS=${SQLITE_CFLAGS:-$(pkg-config --cflags sqlite3)}
        SQLITE_LIBS=${SQLITE_LIBS:-"$(pkg-config --libs sqlite3) -lm -ldl -lpthread"}
    fi
fi
make -C "$ROOT" -f Makefile.detsim BUILD="$BUILD" \
    SQLITE_CFLAGS="$SQLITE_CFLAGS" SQLITE_LIBS="$SQLITE_LIBS" all >/dev/null

TMP=$(mktemp -d)
cleanup() {
    rm -rf "$TMP"
    if [[ ${DETSIM_BUILD:-0} == 1 ]]; then
        # Leave the conventional root tracer in the NP=2 configuration used by
        # the single-client probe.
        make -C "$DETSIM_ROOT" NP=2 -j"$(nproc)" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT
NODE="$BUILD/dqlite-detsim-node"
CLIENT="$BUILD/dqlite-detsim-client"

if [[ ${DETSIM_BUILD:-0} == 1 ]]; then
    make -C "$DETSIM_ROOT" NP=2 -j"$(nproc)" >/dev/null
    cp "$DETSIM_ROOT/tracer" "$TMP/tracer_np2"
    make -C "$DETSIM_ROOT" NP=3 -j"$(nproc)" >/dev/null
    cp "$DETSIM_ROOT/tracer" "$TMP/tracer_np3"
else
    if [[ -z "${TRACER_NP2:-}" || -z "${TRACER_NP3:-}" ]]; then
        echo "Set TRACER_NP2 and TRACER_NP3, or set DETSIM_BUILD=1 to build both." >&2
        exit 2
    fi
    cp "$TRACER_NP2" "$TMP/tracer_np2"
    cp "$TRACER_NP3" "$TMP/tracer_np3"
fi

write_config() {
    local path=$1 case_name=$2 port=$3
    python3 - "$path" "$case_name" "$port" "$NODE" "$CLIENT" <<'PY'
import json, sys
path, case, port, node, client = sys.argv[1:]
addr = f"127.0.0.1:{port}"
tracees = [[node, "1", addr, "/tmp/dqlite-node-data"]]
if case == "multi":
    tracees += [[client, addr, "multi", "A"], [client, addr, "multi", "B"]]
else:
    tracees += [[client, addr, case]]
n = len(tracees)
config = {
    "Loglevel": 1,
    "Nodes": n,
    "Tracee": tracees,
    "Addr": ["127.0.0.1"] + [f"127.0.0.{i + 2}" for i in range(1, n)],
    "WorkingDir": "/tmp",
    "RuntimeProfile": {
        "fixed_layout": True,
        "startup_syscalls": [10] * n,
    },
}
json.dump(config, open(path, "w"), indent=2)
PY
}

write_batch() {
    local path=$1 np=$2 rounds=$3 extra=${4:-}
    python3 - "$path" "$np" "$rounds" "$extra" <<'PY'
import sys
path, np, rounds, extra = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
with open(path, "w") as f:
    for _ in range(rounds):
        for node in range(np):
            f.write(f"sw {node}\n")
            for _ in range(100):
                f.write("si\n")
    if extra:
        f.write(extra)
    f.write("q\n")
PY
}

assert_no_state_error() {
    local log=$1
    if grep -aq 'DetSim state/execution error' "$log"; then
        grep -an 'DetSim state/execution error' "$log" >&2
        return 1
    fi
}

run_case() {
    local case_name=$1 np=$2 port=$3
    local tracer="$TMP/tracer_np$np"
    local dir="$TMP/case-$case_name"
    mkdir -p "$dir"
    write_config "$dir/config.json" "$case_name" "$port"
    local rc=0
    case "$case_name" in
        prepared|stream)
            write_batch "$dir/batch.txt" "$np" 20
            (cd "$dir" && timeout "$DETSIM_TIMEOUT" "$tracer" -n \
                -b "$dir/batch.txt" -c "$dir/config.json" > "$dir/run.log" 2>&1) || rc=$?
            ;;
        multi)
            write_batch "$dir/batch.txt" "$np" 30
            (cd "$dir" && timeout "$DETSIM_TIMEOUT" "$tracer" -n \
                -b "$dir/batch.txt" -c "$dir/config.json" > "$dir/run.log" 2>&1) || rc=$?
            ;;
        snapshot)
            write_batch "$dir/batch1.txt" "$np" 20 $'info current\n'
            (cd "$dir" && timeout "$DETSIM_TIMEOUT" "$tracer" -n \
                -b "$dir/batch1.txt" -c "$dir/config.json" > "$dir/part1.log" 2>&1) || rc=$?
            if [[ $rc -eq 0 ]]; then
                local hash
                hash=$(grep -aoE '^[0-9a-f]{16} => [0-9a-f]{16}' "$dir/part1.log" | tail -1 | awk '{print $3}')
                if [[ -z "$hash" ]]; then
                    echo "snapshot: could not find current state hash" >&2
                    return 1
                fi
                write_batch "$dir/batch2.txt" "$np" 30
                {
                    printf 'load --adopt %s\nsw 1\nsi timeout\n' "$hash"
                    cat "$dir/batch2.txt"
                } > "$dir/batch2.with-load.txt"
                mv "$dir/batch2.with-load.txt" "$dir/batch2.txt"
                (cd "$dir" && timeout "$DETSIM_TIMEOUT" "$tracer" -n \
                    -b "$dir/batch2.txt" -c "$dir/config.json" > "$dir/part2.log" 2>&1) || rc=$?
            fi
            ;;
    esac
    if [[ $rc -ne 0 ]]; then
        echo "CASE $case_name FAILED (tracer rc=$rc)" >&2
        tail -40 "$dir"/*.log >&2 || true
        return 1
    fi
    local log="$dir/run.log"
    [[ "$case_name" == snapshot ]] && log="$dir/part1.log"
    assert_no_state_error "$log"
    case "$case_name" in
        prepared)
            grep -aq 'PREPARED_OK' "$dir/run.log"
            echo "PASS prepared"
            ;;
        stream)
            assert_no_state_error "$dir/run.log"
            local batches rows
            batches=$(grep -aoE 'STREAM_BATCHES=[0-9]+' "$dir/run.log" | tail -1 | cut -d= -f2)
            rows=$(grep -aoE 'STREAM_ROWS=[0-9]+' "$dir/run.log" | tail -1 | cut -d= -f2)
            [[ -n "$batches" && "$batches" -gt 1 && "$rows" == 300 ]]
            grep -aq 'STREAM_OK' "$dir/run.log"
            echo "PASS stream (batches=$batches rows=$rows)"
            ;;
        multi)
            grep -aq 'MULTI_A_OK count=6 sum=21' "$dir/run.log"
            grep -aq 'MULTI_B_OK count=6 sum=21' "$dir/run.log"
            echo "PASS multi (A and B each see count=6 sum=21)"
            ;;
        snapshot)
            assert_no_state_error "$dir/part2.log"
            grep -aq 'SNAP_PHASE1_OK' "$dir/part1.log"
            grep -aq 'Loaded state ' "$dir/part2.log"
            if grep -aq 'SNAP_PHASE1_OK' "$dir/part2.log"; then
                echo "snapshot: phase 1 unexpectedly reran after load" >&2
                return 1
            fi
            grep -aq 'SNAP_PHASE2_OK' "$dir/part2.log"
            echo "PASS snapshot (restore + insert/read: SNAP_PHASE2_OK)"
            ;;
    esac
}

run_case prepared 2 9112
run_case stream 2 9113
run_case multi 3 9114
run_case snapshot 2 9115
echo "ALL DQLITE DETSIM CASES PASSED"
