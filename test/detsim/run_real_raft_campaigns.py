#!/usr/bin/env python3
"""Systematic Milestone C bug-hunting campaigns on real upstream dqlite/raft.

Runs 5 targeted campaigns using DetSim-phase12 np4/np5 tracers with the
real-Raft oracle/abstract_state/UserState and targeted syscall choosers.
All scratch state stays in /tmp/dqlite-phase3-runs/ and large transient
StateStore directories are removed after each negative run.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DETSIM_DIR = ROOT.parent / "DetSim-phase12"
NODE = ROOT / "build-detsim-raft" / "dqlite-detsim-node-raft"
CLIENT = ROOT / "build-detsim-raft" / "dqlite-detsim-client"
TRACERS = {
    4: Path("/tmp/detsim-phase12-bins/np4/tracer"),
    5: Path("/tmp/detsim-phase12-bins/np5/tracer"),
}
RUNS_ROOT = Path("/tmp/dqlite-phase3-runs")
PLUGINS_DIR = RUNS_ROOT / "plugins"
RESULTS_PATH = RUNS_ROOT / "milestone_c_results.jsonl"

RESULT_RE = re.compile(
    r"(GUIDED_RESULT|PCT_RESULT|HYBRID_RESULT)\s+(\{[^\n]+\})"
)
VIOLATION_PATTERNS = [
    re.compile(r"\[CHECK FAILED\][^\n]*"),
    re.compile(r"dqlite assertion failed:[^\n]*"),
    re.compile(r"Assertion `[^']+' failed[^\n]*"),
    re.compile(r"DURABILITY_VIOLATION[^\n]*"),
    re.compile(r"TX_CONFLICT_FAIL[^\n]*"),
    re.compile(r"SNAP_STRESS_FAIL[^\n]*"),
    re.compile(r"Segmentation fault|SIGSEGV|SIGABRT", re.IGNORECASE),
]


def ensure_plugins():
    PLUGINS_DIR.mkdir(parents=True, exist_ok=True)
    for n in (4, 5):
        for name in ("real_raft_oracle", "real_raft_choose"):
            src = ROOT / "test" / "detsim" / f"{name}.cpp"
            dst = PLUGINS_DIR / f"{name}_np{n}.so"
            if dst.exists() and dst.stat().st_mtime >= src.stat().st_mtime:
                continue
            cmd = [
                "g++", "-std=gnu++20", "-O2", "-Wall", "-Wextra",
                f"-DNP={n}", "-fpic", "-shared",
                f"-I{DETSIM_DIR}",
                f"-I{DETSIM_DIR}/src",
                f"-I{DETSIM_DIR}/src/core",
                f"-I{DETSIM_DIR}/src/core/state",
                f"-I{DETSIM_DIR}/src/core/engine",
                f"-I{DETSIM_DIR}/src/core/syscall",
                f"-I{DETSIM_DIR}/src/subsys",
                f"-I{DETSIM_DIR}/src/subsys/fs",
                f"-I{DETSIM_DIR}/src/subsys/net",
                f"-I{DETSIM_DIR}/src/subsys/sync",
                f"-I{DETSIM_DIR}/src/utils",
                f"-I{DETSIM_DIR}/src/ui",
                f"-I{DETSIM_DIR}/third_party",
                f"-I{DETSIM_DIR}/third_party/cereal/include",
                "-D_FORTIFY_SOURCE=0",
                str(src), "-o", str(dst),
            ]
            subprocess.run(cmd, check=True)


def client_sym_addrs():
    out = subprocess.check_output(["nm", str(CLIENT)], text=True)
    acked = "0"
    viol = "0"
    for line in out.splitlines():
        parts = line.split()
        if len(parts) == 3 and parts[2] == "detsim_client_acked_mask":
            acked = "0x" + parts[0]
        elif len(parts) == 3 and parts[2] == "detsim_client_violation":
            viol = "0x" + parts[0]
    return acked, viol


def build_campaigns(port=9101, election_ms=60, heartbeat_ms=20):
    peers = ",".join(f"{i}@127.0.0.{i}:{port}" for i in range(1, 4))

    def servers(snap_args=None):
        extra = ["--election-ms", str(election_ms), "--heartbeat-ms", str(heartbeat_ms)]
        if snap_args:
            extra += snap_args
        return [
            [str(NODE), str(i), f"127.0.0.{i}:{port}", f"/data/n{i}", peers] + extra
            for i in range(1, 4)
        ]

    return [
        {
            "id": "c1_disk_eio_enospc",
            "np": 4,
            "tracees": servers() + [
                [str(CLIENT), f"127.0.0.1:{port}", "durability", "4", "--peers", peers]
            ],
            "choose_points": [
                {"syscall": "pwrite64", "choose": 3, "callers": ["detsim_io_append"]},
                {"syscall": "write", "choose": 3, "callers": [
                    "detsim_io_set_term", "detsim_io_set_vote",
                    "detsim_io_snapshot_put",
                ]},
                {"syscall": "fsync", "choose": 2, "callers": [
                    "detsim_io_append", "detsim_io_set_term",
                    "detsim_io_set_vote", "detsim_io_truncate",
                    "detsim_io_snapshot_put",
                ]},
                {"syscall": "ftruncate", "choose": 2, "callers": [
                    "detsim_io_truncate", "detsim_io_append",
                ]},
            ],
            "fault_budget": 2,
            "search": {"por": "ample", "macro_step": True},
            "crash": None,
            "commands": [
                ("guided", "guided 120 --max-states 6000 --quiet"),
                ("pct", "pct 350 2 40 --seed 101 --quiet"),
                ("hybrid", "hybrid 220 2 10 4 --max-waypoints 5 --seed 102 --quiet"),
            ],
        },
        {
            "id": "c1b_set_vote_desync",
            "np": 4,
            "tracees": servers() + [
                [str(CLIENT), f"127.0.0.1:{port}", "durability", "4", "--peers", peers]
            ],
            "choose_points": [
                {"syscall": "clock_gettime", "choose": 3},
                {"syscall": "gettimeofday", "choose": 3, "callers": ["detsim_io_time"]},
                {"syscall": "write", "choose": 3, "callers": ["detsim_io_set_vote"]},
                {"syscall": "fsync", "choose": 2, "callers": ["detsim_io_set_vote"]},
            ],
            "fault_budget": 4,
            "search": {"por": "ample", "macro_step": True},
            "crash": None,
            "commands": [
                ("guided", "guided 200 --max-states 6000 --quiet"),
                ("pct", "pct 800 2 30 --seed 1101 --quiet"),
            ],
        },
        {
            "id": "c3b_snapshot_reach",
            "np": 4,
            "tracees": servers(["--snapshot-threshold", "3", "--snapshot-trailing", "1"]) + [
                [str(CLIENT), f"127.0.0.1:{port}", "snap_stress", "6", "--peers", peers]
            ],
            "choose_points": [
                {"syscall": "clock_gettime", "choose": 3},
                {"syscall": "gettimeofday", "choose": 3, "callers": ["detsim_io_time"]},
                {"syscall": "write", "choose": 3, "callers": ["detsim_io_snapshot_put"]},
                {"syscall": "fsync", "choose": 2, "callers": ["detsim_io_snapshot_put"]},
            ],
            "fault_budget": 4,
            "search": {"por": "ample", "macro_step": True},
            "crash": None,
            "commands": [
                ("guided", "guided 200 --max-states 6000 --quiet"),
                ("pct", "pct 800 2 30 --seed 1301 --quiet"),
            ],
        },
        {
            "id": "c2_crash_restart",
            "np": 4,
            "tracees": servers() + [
                [str(CLIENT), f"127.0.0.1:{port}", "durability", "4", "--peers", peers]
            ],
            "choose_points": [
                {"syscall": "fsync", "choose": 2, "callers": [
                    "detsim_io_append", "detsim_io_set_term", "detsim_io_set_vote",
                ]},
                {"syscall": "getrandom", "choose": 3, "callers": ["detsim_io_random"]},
            ],
            "fault_budget": 2,
            "search": {"por": "ample", "macro_step": True},
            "crash": {
                "enabled": True, "clean": True, "power_loss": True,
                "nodes": [0, 1, 2], "max_crashes": 1,
            },
            "commands": [
                ("guided", "guided 120 --max-states 5000 --quiet"),
                ("pct", "pct 350 2 40 --seed 201 --quiet"),
                ("hybrid", "hybrid 220 2 10 4 --max-waypoints 5 --seed 202 --quiet"),
            ],
        },
        {
            "id": "c3_snapshot_install",
            "np": 4,
            "tracees": servers(["--snapshot-threshold", "3", "--snapshot-trailing", "1"]) + [
                [str(CLIENT), f"127.0.0.1:{port}", "snap_stress", "6", "--peers", peers]
            ],
            "choose_points": [
                {"syscall": "write", "choose": 3, "callers": ["detsim_io_snapshot_put"]},
                {"syscall": "pwrite64", "choose": 3, "callers": ["detsim_io_append"]},
                {"syscall": "fsync", "choose": 2, "callers": [
                    "detsim_io_snapshot_put", "detsim_io_append",
                ]},
            ],
            "fault_budget": 2,
            "search": {"por": "ample", "macro_step": True},
            "crash": {
                "enabled": True, "clean": True, "power_loss": True,
                "nodes": [0, 1, 2], "max_crashes": 1,
            },
            "commands": [
                ("guided", "guided 140 --max-states 5000 --quiet"),
                ("pct", "pct 400 2 40 --seed 301 --quiet"),
            ],
        },
        {
            "id": "c4_partial_tcp_gateway",
            "np": 5,
            "tracees": servers() + [
                [str(CLIENT), f"127.0.0.1:{port}", "tx_conflict", "--peers", peers],
                [str(CLIENT), f"127.0.0.2:{port}", "durability", "3", "--peers", peers],
            ],
            "choose_points": [
                {"syscall": "read", "choose": 3, "callers": [
                    "read_message_cb", "gateway__handle", "dio_read_cb",
                ]},
                {"syscall": "write", "choose": 2, "callers": [
                    "detsim_io_send", "dio_write_frame", "gateway__handle",
                ]},
            ],
            "fault_budget": 2,
            "search": {"por": "ample", "macro_step": True},
            "crash": None,
            "commands": [
                ("guided", "guided 120 --max-states 5000 --quiet"),
                ("pct", "pct 350 2 40 --seed 401 --quiet"),
            ],
        },
        {
            "id": "c5_election_split_timing",
            "np": 5,
            "tracees": servers() + [
                [str(CLIENT), f"127.0.0.1:{port}", "tx_conflict", "--peers", peers],
                [str(CLIENT), f"127.0.0.2:{port}", "durability", "3", "--peers", peers],
            ],
            "choose_points": [
                {"syscall": "gettimeofday", "choose": 3, "callers": ["detsim_io_time"]},
                {"syscall": "getrandom", "choose": 3, "callers": ["detsim_io_random"]},
            ],
            "fault_budget": -1,
            "search": {"por": "ample", "macro_step": True},
            "crash": None,
            "commands": [
                ("guided", "guided 120 --max-states 5000 --quiet"),
                ("pct", "pct 350 2 40 --seed 501 --quiet"),
                ("hybrid", "hybrid 220 2 10 4 --max-waypoints 5 --seed 502 --quiet"),
            ],
        },
    ]


def run_one(camp, mode_name, cmd_str, acked_addr, viol_addr, timeout_s):
    np = camp["np"]
    tracer = TRACERS[np]
    oracle_so = PLUGINS_DIR / f"real_raft_oracle_np{np}.so"
    choose_so = PLUGINS_DIR / f"real_raft_choose_np{np}.so"
    work = RUNS_ROOT / f"{camp['id']}_{mode_name}"
    if work.exists():
        shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True, exist_ok=True)

    cfg = {
        "Loglevel": 1,
        "Nodes": np,
        "Tracee": camp["tracees"],
        "Addr": [f"127.0.0.{i}" for i in range(1, np + 1)],
        "WorkingDir": str(work),
        "UserCheck": str(oracle_so),
        "UserState": str(oracle_so),
        "AbstractState": str(oracle_so),
        "ChooseFunc": str(choose_so),
        "ChoosePoint": camp["choose_points"],
        "FaultBudget": camp["fault_budget"],
        "Search": camp["search"],
        "RuntimeProfile": {"fixed_layout": True, "startup_syscalls": [10] * np},
    }
    if camp["crash"] is not None:
        cfg["CrashRestart"] = camp["crash"]

    cfg_path = work / "config.json"
    batch_path = work / "batch.txt"
    log_path = work / "run.log"
    cfg_path.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    batch_path.write_text(f"{cmd_str}\nq\n", encoding="utf-8")

    env = dict(os.environ)
    env["DQLITE_CLIENT_ACKED_ADDR"] = acked_addr
    env["DQLITE_CLIENT_VIOLATION_ADDR"] = viol_addr

    t0 = time.monotonic()
    timed_out = False
    rc = -1
    try:
        with log_path.open("wb") as lf:
            proc = subprocess.run(
                [str(tracer), "-n", "-b", str(batch_path), "-c", str(cfg_path)],
                cwd=str(work),
                env=env,
                stdout=lf,
                stderr=subprocess.STDOUT,
                timeout=timeout_s,
            )
            rc = proc.returncode
    except subprocess.TimeoutExpired:
        timed_out = True
        rc = 124
    elapsed = round(time.monotonic() - t0, 2)

    text = log_path.read_text(encoding="utf-8", errors="replace") if log_path.exists() else ""
    parsed = {}
    for m in RESULT_RE.finditer(text):
        try:
            parsed = json.loads(m.group(2))
        except json.JSONDecodeError:
            pass

    hits = []
    for pat in VIOLATION_PATTERNS:
        for m in pat.finditer(text):
            s = m.group(0).strip()
            if s not in hits:
                hits.append(s)

    violation = bool(parsed.get("violation", False)) or bool(hits)
    # Remove heavy transient dirs if no violation was observed.
    for sub in ("memory", "sstate", ".tracer.lock"):
        p = work / sub
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        elif p.exists():
            p.unlink(missing_ok=True)

    rec = {
        "campaign": camp["id"],
        "mode": mode_name,
        "np": np,
        "rc": rc,
        "timed_out": timed_out,
        "elapsed_s": elapsed,
        "steps": parsed.get("steps", 0),
        "unique_states": parsed.get("unique_states", 0),
        "unique_abstract": parsed.get("unique_abstract", 0),
        "status": parsed.get(
            "status",
            "timeout" if timed_out else ("completed" if parsed else "no_result"),
        ),
        "violation": violation,
        "hits": hits[:10],
        "log": str(log_path) if violation else "",
    }
    if not violation:
        # Keep log only if error/no_result for diagnosis; otherwise clean.
        if rec["status"] not in ("no_result", "timeout"):
            log_path.unlink(missing_ok=True)
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", help="comma-separated campaign ids")
    ap.add_argument("--timeout", type=int, default=90, help="per-run timeout seconds")
    ap.add_argument("--election-ms", type=int, default=60)
    ap.add_argument("--heartbeat-ms", type=int, default=20)
    args = ap.parse_args()

    ensure_plugins()
    acked_addr, viol_addr = client_sym_addrs()
    print(f"client syms: acked={acked_addr} violation={viol_addr}", flush=True)

    only = set(args.only.split(",")) if args.only else None
    camps = build_campaigns(election_ms=args.election_ms, heartbeat_ms=args.heartbeat_ms)
    all_recs = []
    for camp in camps:
        if only and camp["id"] not in only:
            continue
        for mode_name, cmd_str in camp["commands"]:
            print(f"==> {camp['id']} [{mode_name}] ({cmd_str})", flush=True)
            rec = run_one(camp, mode_name, cmd_str, acked_addr, viol_addr, args.timeout)
            all_recs.append(rec)
            print(json.dumps(rec), flush=True)
            with RESULTS_PATH.open("a", encoding="utf-8") as f:
                f.write(json.dumps(rec) + "\n")

    print("\n=== SUMMARY ===")
    for r in all_recs:
        print(
            f"{r['campaign']:26s} {r['mode']:7s} np={r['np']} "
            f"status={r['status']:10s} steps={r['steps']:6d} "
            f"uniq={r['unique_states']:5d} abs={r['unique_abstract']:4d} "
            f"t={r['elapsed_s']:5.1f}s viol={r['violation']}"
            + (f" hits={r['hits']}" if r["hits"] else "")
        )


if __name__ == "__main__":
    main()
