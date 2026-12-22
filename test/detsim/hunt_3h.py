#!/usr/bin/env python3
"""3-hour DetSim-agent bug hunt on the adapted single-node dqlite build."""
import json
import os
import random
import shutil
import subprocess
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "DetSim-agent/src"))
from tools.detsim import DetSimExplorer, DetSimTool, DetSimOptions
from tools.base import ToolContext

DETSIM_ROOT = Path(os.environ.get("DETSIM_ROOT", str(ROOT / "DetSim-agent/DetSim")))
DETSIM_ROOT_NP3 = Path(os.environ.get("DETSIM_ROOT_NP3", str(DETSIM_ROOT)))
DETSIM_ROOT_NP5 = Path(os.environ.get("DETSIM_ROOT_NP5", str(DETSIM_ROOT)))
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
SEED_BASE = int(os.environ.get("DQLITE_HUNT_SEED_BASE", str(int(time.time()))))
NODE = REPO / "build-detsim/dqlite-detsim-node"
CLIENT = REPO / "build-detsim/dqlite-detsim-client"


def log(msg):
    line = f"[{datetime.now(timezone.utc).isoformat(timespec='seconds')}] {msg}"
    print(line, flush=True)
    with LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def make_config(mode, port, extra_args=None):
    addr = f"127.0.0.1:{port}"
    if mode in ("multi_server_simple", "multi_server_script"):
        peers = ",".join(
            f"{i}@127.0.0.{i}:{port}" for i in range(1, 4)
        )
        tracees = [
            [
                str(NODE),
                str(i),
                f"127.0.0.{i}:{port}",
                f"/tmp/dqlite-hunt-node-data-{i}",
                peers,
            ]
            for i in range(1, 4)
        ]
        if mode == "multi_server_simple":
            tracees += [
                [str(CLIENT), f"127.0.0.1:{port}", "simple", "--retry"],
                [str(CLIENT), f"127.0.0.1:{port}", "nulls", "--retry"],
            ]
        else:
            if not extra_args or len(extra_args) != 2:
                raise ValueError(
                    "multi_server_script needs two inline workload arguments"
                )
            tracees += [
                [str(CLIENT), f"127.0.0.1:{port}", "multi_script", "A", extra_args[0], "--retry"],
                [str(CLIENT), f"127.0.0.1:{port}", "multi_script", "B", extra_args[1], "--retry"],
            ]
        n = 5
        payload = {
            "Loglevel": 1,
            "Nodes": n,
            "Tracee": tracees,
            "Addr": [f"127.0.0.{i}" for i in range(1, n + 1)],
            "WorkingDir": "/tmp",
            "RuntimeProfile": {
                "fixed_layout": True,
                "startup_syscalls": [10] * n,
            },
        }
        path = CONFIGS / f"{mode}.json"
        path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        return path, n
    tracees = [[str(NODE), "1", addr, "/tmp/dqlite-hunt-node-data"]]
    if mode == "multi":
        tracees += [
            [str(CLIENT), addr, "multi", "A"],
            [str(CLIENT), addr, "multi", "B"],
        ]
        n = 3
    elif mode == "multi_script":
        if not extra_args or len(extra_args) != 2:
            raise ValueError("multi_script needs two inline workload arguments")
        tracees += [
            [str(CLIENT), addr, "multi_script", "A", extra_args[0]],
            [str(CLIENT), addr, "multi_script", "B", extra_args[1]],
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
        if nodes == 5:
            detsim_root = DETSIM_ROOT_NP5
        elif nodes == 3:
            detsim_root = DETSIM_ROOT_NP3
        else:
            detsim_root = DETSIM_ROOT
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


def run_scenarios():
    """Validate snapshot resume and warm-start replay before a long hunt."""
    scen = HUNT / "scenarios"
    scen.mkdir(exist_ok=True)
    result = {"snapshot": False, "warmstart": False}
    log_path = scen / "run_cases.log"
    env = dict(os.environ)
    env["TRACER_NP2"] = str(DETSIM_ROOT / "tracer")
    env["TRACER_NP3"] = str(DETSIM_ROOT_NP3 / "tracer")
    env["DETSIM_TIMEOUT"] = env.get("DETSIM_TIMEOUT", "180")
    log("SCENARIO snapshot start")
    try:
        completed = subprocess.run(
            ["bash", str(REPO / "test/detsim/run_cases.sh")],
            cwd=str(REPO),
            env=env,
            capture_output=True,
            text=True,
            timeout=300,
        )
        log_path.write_text(
            (completed.stdout or "") + "\n" + (completed.stderr or ""),
            encoding="utf-8",
        )
        result["snapshot"] = (
            completed.returncode == 0
            and "PASS snapshot" in (completed.stdout or "")
            and "PASS multi" in (completed.stdout or "")
        )
        log(f"SCENARIO snapshot result={result['snapshot']} rc={completed.returncode}")
    except Exception as exc:
        log(f"SCENARIO snapshot error: {type(exc).__name__}: {exc}")
    # Warm-start: step a short prefix, save it, reset, replay it in a fresh
    # session and compare the DetSim state hash.
    log("SCENARIO warmstart start")
    explorer = None
    try:
        out = scen / "warmstart"
        out.mkdir(exist_ok=True)
        config, _ = make_config("simple", 9399)
        explorer = DetSimExplorer(
            DetSimOptions(
                detsim_root=str(DETSIM_ROOT),
                nodes=2,
                explorer_timeout=60,
                startup_timeout=60,
            )
        )
        spec = explorer.prepare(
            REPO,
            ToolContext(options={"nodes": 2}),
            config_path=config,
            check_c=ORACLE_CHECK,
            choose_c=ORACLE_CHOOSE,
            output_dir=out,
            nodes=2,
            choice_counts={"gettimeofday": 3, "read": 2, "getrandom": 3},
        )
        explorer.start(spec)
        for _ in range(12):
            step = explorer.step()
            while explorer.pending_choice is not None:
                step = explorer.step(choice=0)
            if step.get("terminal"):
                break
        after = explorer.info().get("state")
        prefix = explorer.save_prefix(out / "init.cmds")
        explorer.reset()
        explorer.command("batch " + prefix["path"])
        replay = explorer.info().get("state")
        result["warmstart"] = bool(after) and after == replay
        result["warmstart_state"] = after
        result["warmstart_prefix_commands"] = prefix.get("commands")
        log(
            f"SCENARIO warmstart result={result['warmstart']} "
            f"state={after} replay={replay} commands={prefix.get('commands')}"
        )
    except Exception as exc:
        log(f"SCENARIO warmstart error: {type(exc).__name__}: {exc}")
    finally:
        if explorer is not None:
            explorer.close()
    (scen / "SCENARIOS.json").write_text(
        json.dumps(result, indent=2), encoding="utf-8"
    )
    return result["snapshot"] and result["warmstart"]


def generate_multi_workload(seed):
    """Two different inline SQL scripts for concurrent A/B clients."""
    rng = random.Random(0x5EED0000 + seed)
    wdir = HUNT / "workloads"
    wdir.mkdir(exist_ok=True)

    def make_role(role):
        base = 1 if role == "A" else 1001
        lines = []
        ids = []
        for i in range(rng.randint(2, 4)):
            row_id = base + i * 2 + rng.randint(0, 1)
            while row_id in ids:
                row_id += 1
            ids.append(row_id)
            v = base * 10 + i * 3 + rng.randint(0, 2)
            text = rng.choice(["a", "b", "c", "hello", "x y"])
            flag = rng.choice(["0", "1", "NULL"])
            dt = rng.choice(["'2020-01-01'", "NULL", "'2022-12-31 12:34:56'"])
            lines.append(
                "E INSERT INTO mt (id,owner,v,t,flag,dt) VALUES "
                f"({row_id},'{role}',{v},'{text}',{flag},{dt})"
            )
        if ids:
            row_id = rng.choice(ids)
            lines.append(
                f"E UPDATE mt SET t='u{rng.randint(0, 9)}' WHERE id={row_id}"
            )
            # Expected failure on the role's own primary key.
            lines.append(
                "X INSERT INTO mt (id,owner,v,t,flag,dt) VALUES "
                f"({row_id},'{role}',{base * 10 + 99},'dup',0,NULL)"
            )
            lines.append(f"Q SELECT id,owner,v,t,flag,dt FROM mt WHERE owner='{role}' ORDER BY id")
        lines.append("Q SELECT COUNT(*), COALESCE(SUM(id),0) FROM mt")
        return "inline:" + "|".join(lines)

    script_a = make_role("A")
    script_b = make_role("B")
    (wdir / f"multi-seed-{seed}-A.sql").write_text(
        script_a[len("inline:"):].replace("|", "\n") + "\n", encoding="utf-8"
    )
    (wdir / f"multi-seed-{seed}-B.sql").write_text(
        script_b[len("inline:"):].replace("|", "\n") + "\n", encoding="utf-8"
    )
    return [script_a, script_b]


def main():
    LOG.write_text("", encoding="utf-8")
    RESULTS.write_text("", encoding="utf-8")
    log(f"HUNT START deadline={datetime.fromtimestamp(DEADLINE, timezone.utc).isoformat()} seed_base={SEED_BASE} DETSIM_ROOT={DETSIM_ROOT} NP3={DETSIM_ROOT_NP3} NP5={DETSIM_ROOT_NP5} tracer={(DETSIM_ROOT / 'tracer').resolve()}")
    if not run_scenarios():
        log("HUNT ABORTED: snapshot/warm-start scenario validation failed")
        return
    plans = [
        ("fixed-simple-c3-bfs", "simple", 2, "bfs", 2700),
        ("fixed-prepared-c3-bfs", "prepared", 2, "bfs", 1200),
        ("fixed-stream-c3-bfs", "stream", 2, "bfs", 1200),
        ("fixed-returning-c3-bfs", "returning", 2, "bfs", 1200),
        ("fixed-nulls-c3-bfs", "nulls", 2, "bfs", 1200),
        ("fixed-multi-client-c3-bfs", "multi", 3, "bfs", 1200),
        ("fixed-multi-server-c3-bfs", "multi_server_simple", 5, "bfs", 300),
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
        seed = SEED_BASE + i // 2
        if i % 3 == 0:
            workload = generate_workload(seed)
            record = run_phase(
                f"loop-{i}-script-bfs-s{seed}",
                "script",
                2,
                "bfs",
                180,
                extra_args=[workload],
            )
        elif i % 3 == 1:
            workloads = generate_multi_workload(seed)
            record = run_phase(
                f"loop-{i}-multi-script-bfs-s{seed}",
                "multi_script",
                3,
                "bfs",
                180,
                extra_args=workloads,
            )
        else:
            workloads = generate_multi_workload(seed)
            record = run_phase(
                f"loop-{i}-multi-server-bfs-s{seed}",
                "multi_server_script",
                5,
                "bfs",
                180,
                extra_args=workloads,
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
