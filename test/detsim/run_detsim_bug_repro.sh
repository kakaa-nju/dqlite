#!/usr/bin/env bash
set -euo pipefail

# End-to-end DetSim reproduction script for both confirmed upstream dqlite bugs:
#   1. Bug #2 (High): electionStart / convertToCandidate set_vote failure term desync
#      (src/raft/election.c:141-159, src/raft/convert.c:191-206,
#       src/raft/recv_request_vote_result.c:125-131, src/raft/recv.c:109-112)
#   2. Bug #1 (Critical): replicationInstallSnapshot failed snapshot_put log wipe
#      + fake-accept retry + election.c:91 -> log.c:706 SIGABRT
#      (src/raft/replication.c:1485-1502, 1421-1456, 1529-1545; src/raft/log.c:1026-1037)
# Also runs healthy no-fault controls for both Bug #2 and Bug #1 to confirm 0 false positives.

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
DETSIM_DIR="${DETSIM_DIR:-$ROOT/../DetSim-phase12}"
TRACER="${DETSIM_TRACER:-/tmp/detsim-phase12-bins/np4/tracer}"
NODE="$ROOT/build-detsim-raft/dqlite-detsim-node-raft"
CLIENT="$ROOT/build-detsim-raft/dqlite-detsim-client"
PORT="${DETSIM_PORT:-9101}"
PEERS="1@127.0.0.1:${PORT},2@127.0.0.2:${PORT},3@127.0.0.3:${PORT}"

if [[ ! -x "$TRACER" ]]; then
    echo "ERROR: DetSim np4 tracer not found at $TRACER" >&2
    exit 1
fi
if [[ ! -d "$DETSIM_DIR/src" ]]; then
    echo "ERROR: DetSim-phase12 source tree not found at $DETSIM_DIR" >&2
    exit 1
fi

if [[ ! -x "$NODE" || ! -x "$CLIENT" ]]; then
    echo "Building dqlite-detsim-node-raft and dqlite-detsim-client..."
    make -C "$ROOT" -f Makefile.detsim-raft -j"$(nproc)"
fi

ACKED_ADDR="$(nm "$CLIENT" | awk '$3 == "detsim_client_acked_mask" { print "0x" $1 }')"
VIOL_ADDR="$(nm "$CLIENT" | awk '$3 == "detsim_client_violation" { print "0x" $1 }')"
ACKED_ADDR="${ACKED_ADDR:-0}"
VIOL_ADDR="${VIOL_ADDR:-0}"

WORK="$(mktemp -d /tmp/dqlite-detsim-repro.XXXXXX)"
PLUGINS="$WORK/plugins"
mkdir -p "$PLUGINS"

cleanup() {
    rm -rf "$WORK"
}
trap cleanup EXIT

echo "=== Compiling NP=4 DetSim oracle & chooser plugins ==="
for name in real_raft_oracle real_raft_choose; do
    g++ -std=gnu++20 -O2 -Wall -Wextra -DNP=4 -fpic -shared \
        -I"$DETSIM_DIR" -I"$DETSIM_DIR/src" -I"$DETSIM_DIR/src/core" \
        -I"$DETSIM_DIR/src/core/state" -I"$DETSIM_DIR/src/core/engine" \
        -I"$DETSIM_DIR/src/core/syscall" -I"$DETSIM_DIR/src/subsys" \
        -I"$DETSIM_DIR/src/subsys/fs" -I"$DETSIM_DIR/src/subsys/net" \
        -I"$DETSIM_DIR/src/subsys/sync" -I"$DETSIM_DIR/src/utils" \
        -I"$DETSIM_DIR/src/ui" -I"$DETSIM_DIR/third_party" \
        -I"$DETSIM_DIR/third_party/cereal/include" \
        -D_FORTIFY_SOURCE=0 \
        "$ROOT/test/detsim/${name}.cpp" -o "$PLUGINS/${name}_np4.so"
done

run_bug2_case() {
    local name="$1" inject="$2"
    local case_dir="$WORK/$name"
    mkdir -p "$case_dir"
    python3 - "$case_dir" "$NODE" "$CLIENT" "$PLUGINS" "$PORT" "$PEERS" "$inject" <<'PY'
import json, sys
from pathlib import Path

case_dir, node, client, plugins, port, peers, inject = sys.argv[1:]
d = Path(case_dir)
tracees = [
    [node, str(i), f"127.0.0.{i}:{port}", f"/data/n{i}", peers,
     "--election-ms", "30", "--heartbeat-ms", "10"]
    for i in range(1, 4)
] + [[client, f"127.0.0.1:{port}", "durability", "4", "--peers", peers]]
cps = [{"syscall": "clock_gettime", "choose": 3}]
if inject == "1":
    cps += [
        {"syscall": "write", "choose": 2, "callers": ["detsim_io_set_vote"]},
        {"syscall": "fsync", "choose": 2, "callers": ["detsim_io_set_vote"]},
    ]
cfg = {
    "Loglevel": 1,
    "Nodes": 4,
    "Tracee": tracees,
    "Addr": [f"127.0.0.{i}" for i in range(1, 5)],
    "WorkingDir": str(d),
    "UserCheck": f"{plugins}/real_raft_oracle_np4.so",
    "UserState": f"{plugins}/real_raft_oracle_np4.so",
    "AbstractState": f"{plugins}/real_raft_oracle_np4.so",
    "ChooseFunc": f"{plugins}/real_raft_choose_np4.so",
    "ChoosePoint": cps,
    "FaultBudget": -1,
    "Search": {"por": "ample", "macro_step": True},
    "RuntimeProfile": {"fixed_layout": True, "startup_syscalls": [10, 10, 10, 10]},
}
(d / "config.json").write_text(json.dumps(cfg, indent=2), encoding="utf-8")
lines = []
for _ in range(12):
    for n in (0, 1, 2):
        lines.append(f"sw {n}")
        lines.extend(["si 0"] * 25)
lines.append("pct 800 10 30 --seed 1101 --quiet")
lines.append("q")
(d / "batch.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
PY

    local rc=0
    (cd "$case_dir" && \
        DQLITE_CLIENT_ACKED_ADDR="$ACKED_ADDR" DQLITE_CLIENT_VIOLATION_ADDR="$VIOL_ADDR" \
        timeout 90 "$TRACER" -n -b "$case_dir/batch.txt" -c "$case_dir/config.json" </dev/null) \
        >"$case_dir/run.log" 2>&1 || rc=$?

    if [[ "$inject" == "0" ]]; then
        if [[ "$rc" -ne 0 ]]; then
            echo "FAIL: Bug #2 no-fault control exited rc=$rc" >&2
            tail -n 30 "$case_dir/run.log" >&2
            exit 1
        fi
        grep -a "PCT_RESULT" "$case_dir/run.log"
        grep -aq '"violation":false' "$case_dir/run.log"
        if grep -aq "CHECK FAILED\|Assertion" "$case_dir/run.log"; then
            echo "FAIL: Bug #2 no-fault control reported false positive!" >&2
            grep -a "CHECK FAILED\|Assertion" "$case_dir/run.log" >&2
            exit 1
        fi
        echo "Bug #2 no-fault control PASSED (0 violations)"
    else
        grep -a "\[CHECK FAILED\] durable_meta_desync" "$case_dir/run.log"
        grep -a "User check failed at sys_state" "$case_dir/run.log"
        grep -a "PCT_RESULT" "$case_dir/run.log"
        grep -aq '"violation":true' "$case_dir/run.log"
        echo "Bug #2 REPRODUCED in DetSim"
    fi
}

run_bug1_case() {
    local name="$1" inject="$2" election_ms="$3" heartbeat_ms="$4" rounds_b1="$5" resume_choice="$6"
    local case_dir="$WORK/$name"
    mkdir -p "$case_dir"
    python3 - "$case_dir" "$NODE" "$CLIENT" "$PLUGINS" "$PORT" "$PEERS" \
        "$inject" "$election_ms" "$heartbeat_ms" "$rounds_b1" "$resume_choice" <<'PY'
import json, sys
from pathlib import Path

(case_dir, node, client, plugins, port, peers,
 inject, election_ms, heartbeat_ms, rounds_b1, resume_choice) = sys.argv[1:]
d = Path(case_dir)
tracees = [
    [node, str(i), f"127.0.0.{i}:{port}", f"/data/n{i}", peers,
     "--snapshot-threshold", "3", "--snapshot-trailing", "1",
     "--election-ms", election_ms, "--heartbeat-ms", heartbeat_ms]
    for i in range(1, 4)
] + [[client, f"127.0.0.1:{port}", "snap_stress", "6", "--peers", peers]]
cps = [{"syscall": "clock_gettime", "choose": 3}]
if inject == "1":
    cps += [
        {"syscall": "write", "choose": 3, "callers": ["detsim_io_snapshot_put"]},
        {"syscall": "fsync", "choose": 2, "callers": ["detsim_io_snapshot_put"]},
    ]
cfg = {
    "Loglevel": 1,
    "Nodes": 4,
    "Tracee": tracees,
    "Addr": [f"127.0.0.{i}" for i in range(1, 5)],
    "WorkingDir": str(d),
    "UserCheck": f"{plugins}/real_raft_oracle_np4.so",
    "UserState": f"{plugins}/real_raft_oracle_np4.so",
    "AbstractState": f"{plugins}/real_raft_oracle_np4.so",
    "ChooseFunc": f"{plugins}/real_raft_choose_np4.so",
    "ChoosePoint": cps,
    "FaultBudget": -1,
    "Search": {"por": "ample", "macro_step": True},
    "RuntimeProfile": {"fixed_layout": True, "startup_syscalls": [10, 10, 10, 10]},
}
(d / "config.json").write_text(json.dumps(cfg, indent=2), encoding="utf-8")
lines = []
# Phase A: bootstrap and listen on all 3 servers.
for _ in range(3):
    for n in (0, 1, 2):
        lines.append(f"sw {n}")
        lines.extend(["si 0"] * 25)
# Phase B1: elect Node 0 on {0, 1} while Node 2 stays frozen.
for _ in range(int(rounds_b1)):
    lines.append("sw 0")
    lines.extend(["si 2"] * 18)
    lines.append("si timeout")
    lines.append("sw 1")
    lines.extend(["si 0"] * 30)
for _ in range(10):
    for n in (0, 1):
        lines.append(f"sw {n}")
        lines.extend(["si 0"] * 25)
# Phase B2: commit snap_stress 6 on {0, 1} + client 3 and trigger leader snapshot compaction.
for _ in range(120):
    for n in (3, 0, 1):
        lines.append(f"sw {n}")
        lines.extend(["si 0"] * 25)
# Phase C: resume Node 2 so Leader 0 sends RAFT_IO_INSTALL_SNAPSHOT over DetSim TCP.
for _ in range(35):
    lines.append("sw 0")
    lines.extend(["si 0"] * 20)
    lines.append("si timeout")
    lines.append("sw 2")
    lines.extend([f"si {resume_choice}"] * 30)
lines.append("q")
(d / "batch.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
PY

    local rc=0
    (cd "$case_dir" && \
        DQLITE_CLIENT_ACKED_ADDR="$ACKED_ADDR" DQLITE_CLIENT_VIOLATION_ADDR="$VIOL_ADDR" \
        timeout 90 "$TRACER" -n -b "$case_dir/batch.txt" -c "$case_dir/config.json" </dev/null) \
        >"$case_dir/run.log" 2>&1 || rc=$?

    if [[ "$inject" == "0" ]]; then
        if [[ "$rc" -ne 0 ]]; then
            echo "FAIL: Bug #1 healthy control exited rc=$rc" >&2
            tail -n 30 "$case_dir/run.log" >&2
            exit 1
        fi
        grep -aq "SNAP_STRESS_OK keys=6" "$case_dir/run.log"
        grep -aq "/data/n3/raft_snap.tmp" "$case_dir/run.log"
        if grep -aq "CHECK FAILED\|Assertion" "$case_dir/run.log"; then
            echo "FAIL: Bug #1 healthy control reported false positive!" >&2
            grep -a "CHECK FAILED\|Assertion" "$case_dir/run.log" >&2
            exit 1
        fi
        echo "Bug #1 healthy control PASSED (0 violations)"
    else
        grep -aq "SNAP_STRESS_OK keys=6" "$case_dir/run.log"
        grep -a "/data/n3/raft_snap.tmp" "$case_dir/run.log" | head -n 1
        grep -a "Input/output error" "$case_dir/run.log" | head -n 1
        grep -a "\[CHECK FAILED\] snapshot_put_log_wipe" "$case_dir/run.log"
        grep -a "\[CHECK FAILED\] index_ordering: .*stored=0" "$case_dir/run.log"
        grep -a "User check failed at sys_state" "$case_dir/run.log"
        echo "Bug #1 REPRODUCED in DetSim"
    fi
}

echo "=== Running Bug #2 no-fault control (durable-memory equivalence) ==="
run_bug2_case "bug2_control" 0
echo "=== Running Bug #2 (electionStart set_vote failure durable-memory desync) ==="
run_bug2_case "bug2_set_vote_desync" 1
echo "=== Running Bug #1 healthy InstallSnapshot control (no disk faults) ==="
run_bug1_case "bug1_control" 0 30 10 6 0
echo "=== Running Bug #1 (replicationInstallSnapshot failed snapshot_put log wipe) ==="
run_bug1_case "bug1_fault_eio" 1 2000 100 8 1

echo "ALL_DETSIM_BUG_REPROS_PASSED"
