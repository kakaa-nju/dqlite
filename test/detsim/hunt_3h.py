#!/usr/bin/env python3
"""3-hour DetSim-agent bug hunt on the adapted single-node dqlite build."""
import json
import os
import random
import shutil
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
DETSIM_ROOT_NP3 = Path(os.environ.get("DETSIM_ROOT_NP3", str(DETSIM_ROOT)))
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


def make_config(mode, port, extra_args=None):
    addr = f"127.0.0.1:{port}"
    tracees = [[str(NODE), "1", addr, "/tmp/dqlite-hunt-node-data"]]
    if mode == "multi":
        tracees += [
            [str(CLIENT), addr, "multi", "A"],
            [str(CLIENT), addr, "multi", "B"],
        ]
        n = 3
    else:
        tracees += [[str(CLIENT), addr, mode] + list(extra_args or [])]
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


def run_phase(name, mode, nodes, strategy, budget, depth=None, extra_args=None):
    remaining = DEADLINE - time.time()
    if remaining < 45:
        return None
    budget = min(float(budget), remaining - 15)
    out = HUNT / f"{int(time.time())}-{name}"
    out.mkdir(parents=True, exist_ok=True)
    config, _ = make_config(mode, 9200 + (int(time.time()) % 500), extra_args)
    validate_cli = None
    if strategy == "dfs":
        validate_cli = f"dfs {depth or 60}"
    elif strategy == "rand":
        validate_cli = f"rand {depth or 100}"
    log(f"START {name} mode={mode} nodes={nodes} strategy={strategy} depth={depth} budget={budget:.0f}s config={config}")
    started = time.time()
    try:
        detsim_root = DETSIM_ROOT_NP3 if nodes == 3 else DETSIM_ROOT
        tool = DetSimTool(
            DetSimOptions(
                detsim_root=str(detsim_root),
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
            "extra_args": extra_args,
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
        else:
            # Each 180s BFS can leave a ~200MB cli log and a multi-GB state
            # store.  Keep both on a violation for triage; for an ordinary
            # negative phase only report.json and the summary stream matter.
            for artifact in (
                out / "detsim-cli.log",
                out / "check.so",
                out / "choose.so",
            ):
                try:
                    artifact.unlink()
                except OSError:
                    pass
            for state_name in ("memory", "sstate"):
                state_dir = CONFIGS / state_name
                if state_dir.is_dir():
                    shutil.rmtree(state_dir, ignore_errors=True)
        return record
    except Exception as exc:
        log(f"ERROR {name}: {type(exc).__name__}: {exc}")
        log(traceback.format_exc())
        return {"name": name, "error": f"{type(exc).__name__}: {exc}"}


def generate_workload(seed):
    """Write a deterministic, fresh SQL workload for script-mode client."""
    rng = random.Random(seed)
    wdir = HUNT / "workloads"
    wdir.mkdir(exist_ok=True)
    path = wdir / f"seed-{seed}.sql"
    lines = [
        "E CREATE TABLE fuzz (id INTEGER PRIMARY KEY, v INTEGER UNIQUE, "
        "t TEXT NOT NULL, b BLOB, r REAL, flag BOOLEAN, dt DATETIME)",
        "E CREATE TABLE qret (id INTEGER PRIMARY KEY, v INTEGER UNIQUE)",
        "E INSERT INTO qret VALUES (1,123)",
        "Y INSERT INTO qret VALUES (2,123) RETURNING v",
        "Q SELECT COUNT(*) FROM qret",
    ]
    used_ids = set()
    used_v = set()
    for _ in range(rng.randint(3, 6)):
        row_id = rng.randint(1, 20)
        while row_id in used_ids:
            row_id = rng.randint(1, 100)
        value = rng.randint(1, 100)
        while value in used_v:
            value = rng.randint(1, 100)
        used_ids.add(row_id)
        used_v.add(value)
        text = rng.choice(["a", "b", "c", "hello", "x y"])
        blob = rng.choice(["00", "0f", "ff"])
        real = rng.choice(["0.0", "1.5", "-2.25"])
        flag = rng.choice(["0", "1", "NULL"])
        dt = rng.choice(["'2020-01-01'", "NULL", "'2022-12-31 12:34:56'"])
        lines.append(
            "E INSERT INTO fuzz (id,v,t,b,r,flag,dt) VALUES "
            f"({row_id},{value},'{text}',x'{blob}',{real},{flag},{dt})"
        )
        if rng.random() < 0.3:
            lines.append(
                f"Q SELECT id,v,t,flag,dt FROM fuzz WHERE id={row_id}"
            )
    if used_ids:
        row_id = rng.choice(sorted(used_ids))
        value = rng.choice(sorted(used_v))
        lines.append(
            "X INSERT INTO fuzz (id,v,t,b,r,flag,dt) VALUES "
            f"({row_id},{value},'dup',NULL,0,0,NULL)"
        )
        for _ in range(rng.randint(1, 3)):
            row_id = rng.choice(sorted(used_ids))
            lines.append(
                f"E UPDATE fuzz SET t='u{rng.randint(0, 9)}' WHERE id={row_id}"
            )
        if rng.random() < 0.5:
            row_id = rng.choice(sorted(used_ids))
            lines.append(f"E DELETE FROM fuzz WHERE id={row_id}")
    if rng.random() < 0.5:
        row_id = 100 + rng.randint(0, 30)
        value = 200 + rng.randint(0, 30)
        lines += [
            "E BEGIN",
            "E INSERT INTO fuzz (id,v,t,b,r,flag,dt) VALUES "
            f"({row_id},{value},'tx',NULL,0.5,1,NULL)",
            "E COMMIT",
        ]
    lines.append("Q SELECT id,v,t,flag,dt FROM fuzz ORDER BY id")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    # DetSim's virtual filesystem does not expose arbitrary host /tmp files to
    # the tracee; pass the workload through argv instead.  The file above is
    # kept for host inspection/reproduction.
    return "inline:" + "|".join(lines)


def main():
    LOG.write_text("", encoding="utf-8")
    RESULTS.write_text("", encoding="utf-8")
    log(f"HUNT START deadline={datetime.fromtimestamp(DEADLINE, timezone.utc).isoformat()} DETSIM_ROOT={DETSIM_ROOT} NP3={DETSIM_ROOT_NP3} tracer={(DETSIM_ROOT / 'tracer').resolve()}")
    plans = [
        ("fixed-simple-c3-bfs", "simple", 2, "bfs", 2700),
        ("fixed-prepared-c3-bfs", "prepared", 2, "bfs", 1200),
        ("fixed-stream-c3-bfs", "stream", 2, "bfs", 1200),
        ("fixed-returning-c3-bfs", "returning", 2, "bfs", 1200),
        ("fixed-nulls-c3-bfs", "nulls", 2, "bfs", 1200),
        ("fixed-multi-client-c3-bfs", "multi", 3, "bfs", 1200),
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

    # BFS has already exhausted the five fixed scripts.  rand/dfs on the same
    # finite graph only revisit shallow states (see docs/detsim-oracle-
    # observability.md), so spend the remaining budget on fresh SQL workloads:
    # each seed gets one BFS pass and contributes a different state graph.
    i = 0
    while time.time() < DEADLINE - 45:
        workload = generate_workload(i)
        record = run_phase(
            f"loop-{i}-script-bfs",
            "script",
            2,
            "bfs",
            180,
            extra_args=[workload],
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
