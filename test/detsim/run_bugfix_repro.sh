#!/usr/bin/env bash
# Differential DetSim reproduction of two historical dqlite fixes:
#   ebf81b0  preserve SQLITE_NULL type for NULL values
#   486a415  reject writes that return rows before running them
# Fixed binaries pass; a worktree with only that fix reverted fails with the
# historical symptom.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
DETSIM_ROOT=${DETSIM_ROOT:-$(cd "$ROOT/../../DetSim-agent/DetSim" && pwd)}
TRACER=${TRACER:-$DETSIM_ROOT/tracer}
BUILD=${BUILD:-$ROOT/build-detsim}
BASE=${BASE:-38079ee}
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
if [[ ! -x "$TRACER" ]]; then
    echo "NP=2 DetSim tracer not found: $TRACER" >&2
    exit 2
fi
make -C "$ROOT" -f Makefile.detsim BUILD="$BUILD" \
    SQLITE_CFLAGS="$SQLITE_CFLAGS" SQLITE_LIBS="$SQLITE_LIBS" all >/dev/null

TMP=$(mktemp -d)
WORKTREES=()
cleanup() {
    for work in "${WORKTREES[@]}"; do
        [[ -n "$work" ]] && git -C "$ROOT" worktree remove --force "$work" >/dev/null 2>&1 || true
    done
    rm -rf "$TMP"
}
trap cleanup EXIT

make_bug() {
    local name=$1 fix=$2
    local work="$TMP/$name"
    git -C "$ROOT" worktree add --detach "$work" "$BASE" >/dev/null 2>&1
    WORKTREES+=("$work")
    git -C "$work" revert --no-commit "$fix" >/dev/null 2>&1
    cp "$ROOT/src/detsim/detsim_client_main.c" "$work/src/detsim/"
    make -C "$work" -f Makefile.detsim -j"$(nproc)" \
        SQLITE_CFLAGS="$SQLITE_CFLAGS" SQLITE_LIBS="$SQLITE_LIBS" all >/dev/null 2>&1
}

make_bug bug-nulls ebf81b0
make_bug bug-returning 486a415

run_detsim() {
    local name=$1 dir=$2 mode=$3 port=$4 expect=$5
    local case_dir="$TMP/run-$name"
    mkdir -p "$case_dir"
    python3 - "$case_dir/config.json" "$dir" "$mode" "$port" <<'PY'
import json, sys
path, root, mode, port = sys.argv[1:]
addr = f"127.0.0.1:{port}"
payload = {
    "Loglevel": 1,
    "Nodes": 2,
    "Tracee": [
        [root + "/build-detsim/dqlite-detsim-node", "1", addr, "/tmp/dqlite-node-data"],
        [root + "/build-detsim/dqlite-detsim-client", addr, mode],
    ],
    "Addr": ["127.0.0.1", "127.0.0.2"],
    "WorkingDir": "/tmp",
    "RuntimeProfile": {"fixed_layout": True, "startup_syscalls": [10, 10]},
}
json.dump(payload, open(path, "w"), indent=2)
PY
    python3 - "$case_dir/batch.txt" <<'PY'
import sys
with open(sys.argv[1], "w") as f:
    for _ in range(18):
        f.write("sw 0\n")
        for _ in range(100):
            f.write("si\n")
        f.write("sw 1\n")
        for _ in range(100):
            f.write("si\n")
    f.write("q\n")
PY
    local rc=0
    (cd "$case_dir" && timeout "$DETSIM_TIMEOUT" "$TRACER" -n \
        -b "$case_dir/batch.txt" -c "$case_dir/config.json" > "$case_dir/run.log" 2>&1) || rc=$?
    if [[ $rc -ne 0 ]] || grep -aq 'DetSim state/execution error' "$case_dir/run.log"; then
        echo "$name: DetSim failed (rc=$rc)" >&2
        tail -40 "$case_dir/run.log" >&2
        return 1
    fi
    if ! grep -aq "$expect" "$case_dir/run.log"; then
        echo "$name: missing expected marker '$expect'" >&2
        tail -30 "$case_dir/run.log" >&2
        return 1
    fi
    echo "$name: $expect"
}

run_detsim fixed-nulls "$ROOT" nulls 9160 NULLS_OK
run_detsim bug-nulls "$TMP/bug-nulls" nulls 9161 'NULLS_FAIL row=1 col=4 type=11'
run_detsim fixed-returning "$ROOT" returning 9162 RETURNING_OK
run_detsim bug-returning "$TMP/bug-returning" returning 9163 'returning verify failed: 1'

echo "HISTORICAL BUG REPRO PASSED (fixed passes, bug variants exhibit the fix's symptom)"
