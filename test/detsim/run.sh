#!/usr/bin/env bash
# Build and run the single-threaded dqlite mock node + blocking client under
# DetSim. Requires an NP=2 DetSim tracer and static SQLite/libuv.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
DETSIM_ROOT=${DETSIM_ROOT:-$(cd "$ROOT/../../DetSim-agent/DetSim" && pwd)}
TRACER=${TRACER:-$DETSIM_ROOT/tracer}
BUILD=${BUILD:-$ROOT/build-detsim}
DETSIM_TIMEOUT=${DETSIM_TIMEOUT:-120}

if [[ -z "${SQLITE_CFLAGS:-}" || -z "${SQLITE_LIBS:-}" ]]; then
    if [[ -f /tmp/sqlite-dev/usr/include/sqlite3.h && -f /tmp/sqlite-dev/usr/lib/x86_64-linux-gnu/libsqlite3.a ]]; then
        SQLITE_CFLAGS=${SQLITE_CFLAGS:--I/tmp/sqlite-dev/usr/include}
        SQLITE_LIBS=${SQLITE_LIBS:-"/tmp/sqlite-dev/usr/lib/x86_64-linux-gnu/libsqlite3.a -lm -ldl -lpthread"}
    else
        SQLITE_CFLAGS=${SQLITE_CFLAGS:-$(pkg-config --cflags sqlite3)}
        SQLITE_LIBS=${SQLITE_LIBS:-"$(pkg-config --libs sqlite3) -lm -ldl -lpthread"}
    fi
fi

if [[ ${DETSIM_BUILD:-0} == 1 ]]; then
    make -C "$DETSIM_ROOT" NP=2 -j"$(nproc)"
fi
if [[ ! -x "$TRACER" ]]; then
    echo "DetSim tracer not found: $TRACER (build with: make -C '$DETSIM_ROOT' NP=2)" >&2
    exit 2
fi

make -C "$ROOT" -f Makefile.detsim BUILD="$BUILD" \
    SQLITE_CFLAGS="$SQLITE_CFLAGS" SQLITE_LIBS="$SQLITE_LIBS" all

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
NODE="$BUILD/dqlite-detsim-node"
CLIENT="$BUILD/dqlite-detsim-client"

cat >"$TMP/config.json" <<EOF
{
  "Loglevel": 1,
  "Nodes": 2,
  "Tracee": [
    ["$NODE", "1", "127.0.0.1:9101", "$TMP/node-data"],
    ["$CLIENT", "127.0.0.1:9101"]
  ],
  "Addr": ["127.0.0.1", "127.0.0.2"],
  "WorkingDir": "$TMP",
  "Checkpoint": ["write", "connect", "openat"],
  "RuntimeProfile": {
    "fixed_layout": true,
    "startup_syscalls": [10, 10]
  }
}
EOF

# startup_syscall 10 (mprotect) is the first common boundary before libuv or
# the client creates any file descriptors in these fully static binaries.
# Advance the server first so its listener is bound, then alternate actors so
# request writes wake the peer's pending epoll/read.
{
    for _ in $(seq 1 20); do
        printf 'sw 0\n'
        for _ in $(seq 1 100); do printf 'si\n'; done
        printf 'sw 1\n'
        for _ in $(seq 1 100); do printf 'si\n'; done
    done
    printf 'q\n'
} >"$TMP/batch.txt"

set +e
(cd "$TMP" && timeout "$DETSIM_TIMEOUT" "$TRACER" -n -b "$TMP/batch.txt" -c "$TMP/config.json") \
    >"$TMP/run.log" 2>&1
rc=$?
set -e
if [[ $rc -ne 0 ]]; then
    echo "DetSim exited with $rc; log tail:" >&2
    tail -40 "$TMP/run.log" >&2
    exit $rc
fi
if ! grep -q 'DQLITE_DETSIM_OK' "$TMP/run.log"; then
    echo "dqlite client did not report success; log tail:" >&2
    tail -80 "$TMP/run.log" >&2
    exit 1
fi
if grep -q 'DetSim state/execution error' "$TMP/run.log"; then
    grep -n 'DetSim state/execution error' "$TMP/run.log" >&2
    exit 1
fi
echo "dqlite DetSim mock test passed:"
grep -a 'row [12] hello\|row [12] world\|DQLITE_DETSIM_OK' "$TMP/run.log" | tail -5
