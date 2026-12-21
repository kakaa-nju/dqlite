#!/usr/bin/env python3
"""3-hour DetSim-agent bug hunt on the adapted single-node dqlite build."""
import json
import os
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "DetSim-agent/src"))
from tools.detsim import DetSimTool, DetSimOptions
from tools.base import ToolContext

DETSIM_ROOT = Path(os.environ.get("DETSIM_ROOT", str(ROOT / "DetSim-agent/DetSim")))
REPO = ROOT / "sut/dqlite"
ART = ROOT / "DetSim-agent/output/dqlite-opencode-e2e/artifacts"
ORACLE_CHECK = Path(
    os.environ.get("DQLITE_ORACLE_CHECK", str(REPO / "test/detsim/oracle_check.c"))
)
ORACLE_CHOOSE = Path(
    os.environ.get("DQLITE_ORACLE_CHOOSE", str(ART / "choose.c"))
)
HUNT = Path(os.environ.get("DQLITE_HUNT_ROOT", "/tmp/dqlite-3h-hunt"))
LOG = HUNT.parent / (HUNT.name + ".log")
RESULTS = HUNT.parent / (HUNT.name + "-results.jsonl")
HUNT.mkdir(parents=True, exist_ok=True)
CONFIGS = HUNT / "configs"
CONFIGS.mkdir(exist_ok=True)
DEADLINE = time.time() + float(os.environ.get("DQLITE_HUNT_SECONDS", str(3 * 3600)))
NODE = REPO / "build-detsim/dqlite-detsim-node"
CLIENT = REPO / "build-detsim/dqlite-detsim-client"


def log(msg):
    line = f"[{datetime.now(timezone.utc).isoformat(timespec='seconds')}] {msg}"
    print(line, flush=True)
    with LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def make_config(mode, port):
    addr = f"127.0.0.1:{port}"
    tracees = [[str(NODE), "1", addr, "/tmp/dqlite-hunt-node-data"]]
    if mode == "multi":
        tracees += [
            [str(CLIENT), addr, "multi", "A"],
            [str(CLIENT), addr, "multi", "B"],
        ]
        n = 3
    else:
        tracees += [[str(CLIENT), addr, mode]]
        n = 2
    payload = {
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
    path = CONFIGS / f"{mode}.json"
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return path, n


def run_phase(name, mode, nodes, strategy, budget, depth=None):
    remaining = DEADLINE - time.time()
    if remaining < 45:
        return None
    budget = min(float(budget), remaining - 15)
    out = HUNT / f"{int(time.time())}-{name}"
    out.mkdir(parents=True, exist_ok=True)
    config, _ = make_config(mode, 9200 + (int(time.time()) % 500))
    validate_cli = None
    if strategy == "dfs":
        validate_cli = f"dfs {depth or 60}"
    elif strategy == "rand":
        validate_cli = f"rand {depth or 100}"
    log(f"START {name} mode={mode} nodes={nodes} strategy={strategy} depth={depth} budget={budget:.0f}s config={config}")
    started = time.time()
    try:
        tool = DetSimTool(
            DetSimOptions(
                detsim_root=str(DETSIM_ROOT),
                nodes=nodes,
                explorer_timeout=180,
                startup_timeout=180,
                validate_budget=budget,
                validate_strategy=strategy,
                validate_cli=validate_cli,
                snapshot_backend="pages",
            )
        )
        ctx = ToolContext(
            options={
                "output_dir": str(out),
                "check_c": str(ORACLE_CHECK),
                "choose_c": str(ORACLE_CHOOSE),
                "nodes": nodes,
                "detsim_config": str(config),
                "choice_counts": {
                    "gettimeofday": 3,
                    "read": 2,
                    "getrandom": 3,
                },
            }
        )
        report = tool.run(REPO, ctx)
        record = {
            "name": name,
            "mode": mode,
            "nodes": nodes,
            "strategy": strategy,
            "depth": depth,
            "budget": budget,
            "elapsed": round(time.time() - started, 2),
            "status": report.status,
            "summary": report.summary,
            "data": report.data,
            "text": report.text,
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        (out / "report.json").write_text(
            json.dumps(record, indent=2, default=str), encoding="utf-8"
        )
        with RESULTS.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, default=str) + "\n")
        log(
            f"END {name} status={report.status} elapsed={record['elapsed']:.1f}s "
            f"summary={report.summary}"
        )
        validation = (report.data or {}).get("validation") if isinstance(report.data, dict) else None
        if isinstance(validation, dict) and validation.get("violations"):
            vfile = HUNT / f"VIOLATION-{name}-{int(time.time())}.json"
            vfile.write_text(json.dumps(record, indent=2, default=str), encoding="utf-8")
            log(f"VIOLATION FOUND in {name}: {validation.get('violations')} -> {vfile}")
        return record
    except Exception as exc:
        log(f"ERROR {name}: {type(exc).__name__}: {exc}")
        log(traceback.format_exc())
        return {"name": name, "error": f"{type(exc).__name__}: {exc}"}


def main():
    LOG.write_text("", encoding="utf-8")
    RESULTS.write_text("", encoding="utf-8")
    log(f"HUNT START deadline={datetime.fromtimestamp(DEADLINE, timezone.utc).isoformat()} DETSIM_ROOT={DETSIM_ROOT} tracer={(DETSIM_ROOT / 'tracer').resolve()}")
    plans = [
        ("fixed-simple-c3-bfs", "simple", 2, "bfs", 2700),
        ("fixed-prepared-c3-bfs", "prepared", 2, "bfs", 1200),
        ("fixed-stream-c3-bfs", "stream", 2, "bfs", 1200),
        ("fixed-returning-c3-bfs", "returning", 2, "bfs", 1200),
        ("fixed-nulls-c3-bfs", "nulls", 2, "bfs", 1200),
    ]
    start_failures = 0
    for name, mode, nodes, strategy, budget in plans:
        if time.time() >= DEADLINE - 45:
            break
        record = run_phase(name, mode, nodes, strategy, budget)
        if record and record.get("status") == "failed" and "could not start" in record.get("summary", ""):
            start_failures += 1
            if start_failures >= 5:
                log("HUNT ABORTED: five consecutive DetSim start failures")
                return
        else:
            start_failures = 0

    # NP=2 tracer only; the multi-client (nodes=3) workload needs an NP=3
    # tracer and is intentionally excluded from this run.
    workloads = [
        ("simple", 2),
        ("prepared", 2),
        ("stream", 2),
        ("returning", 2),
        ("nulls", 2),
    ]
    # BFS is deterministic and has already exhausted each workload above;
    # repeating it only re-counts the same states.  Spend the remaining budget
    # on deeper random walks and DFS cuts instead, with explicit depth.
    strategy_plan = [("rand", 100), ("dfs", 60), ("rand", 200), ("dfs", 120)]
    i = 0
    while time.time() < DEADLINE - 45:
        mode, nodes = workloads[i % len(workloads)]
        strategy, depth = strategy_plan[(i // len(workloads)) % len(strategy_plan)]
        record = run_phase(
            f"loop-{i}-{mode}-c3-{strategy}-d{depth}",
            mode,
            nodes,
            strategy,
            300,
            depth=depth,
        )
        if record and record.get("status") == "failed" and "could not start" in record.get("summary", ""):
            start_failures += 1
            if start_failures >= 5:
                log("HUNT ABORTED: five consecutive DetSim start failures")
                return
        else:
            start_failures = 0
        i += 1
    log(f"HUNT DONE after {i} loop phases")
    (HUNT / "DONE.json").write_text(
        json.dumps({"done": True, "loop_phases": i, "timestamp": datetime.now(timezone.utc).isoformat()}, indent=2)
    )

if __name__ == "__main__":
    main()
