# DetSim-agent 端到端尝试（dqlite 单节点适配）

日期：2026-12-21。目标仓：`sut/dqlite`（适配 commit `5af562f`，DetSim 配置 [`detsim.json`](../detsim.json)）。  
DetSim-agent 工作目录：`DetSim-agent/`；会话输出保留在 `DetSim-agent/output/dqlite-opencode-e2e/`。

## 1. 离线管线（fake-opencode）验证

先用确定性 fake harness 验证 CLI → 工具 → audit → DetSim 运行链路：

```bash
python3 src/cli.py <root>/sut/dqlite \
  --harness fake-opencode --session dqlite-fake-e2e2 \
  --detsim --detsim-root <root>/DetSim-agent/DetSim \
  --detsim-config <root>/sut/dqlite/detsim.json --nodes 2 \
  --tracee-bin <root>/sut/dqlite/build-detsim/dqlite-detsim-node
```

结果：

- `tools:bugs` 收集 12 条 bug-fix commit；
- `tools:layout` 读到 DWARF；
- 生成并编译 `check.so`/`choose.so`；
- audit 通过（1 property，0 failure）；
- `tools:detsim` 成功启动节点与客户端，DetSim 进入 prompt，`status=complete`。

## 2. 真实 OpenCode 分析

使用：

```bash
cd DetSim-agent
python3 src/cli.py <root>/sut/dqlite \
  --harness opencode --model opencode/deepseek-v4.1-flash-free \
  --harness-bin /home/ubuntu/.opencode/bin/opencode \
  --session dqlite-opencode-e2e \
  --mine-git-history --mine-max-commits 8 \
  --bug-commits ebf81b0,486a415 \
  --tracee-bin <root>/sut/dqlite/build-detsim/dqlite-detsim-node \
  --detsim --detsim-root <root>/DetSim-agent/DetSim \
  --detsim-config <root>/sut/dqlite/detsim.json --nodes 2
```

实际耗时约 30 分钟（第一次在 10 分钟时中断，使用 OpenCode 原 session + 简短续写提示完成）。模型最终产出：

- `artifacts/properties.json`：10 个属性；
- `artifacts/check.c`：约 11KB，检查 mock Raft 状态、索引单调性、registry 队列、active_leader/pending queue、读索引和 job 队列一致性；
- `artifacts/choose.c`：`choose_gettimeofday`、`choose_read`、`choose_getrandom`；
- `artifacts/choice-spec.json`：3 个 choice point。

模型明确讨论了历史 bug `ebf81b0`（NULL 类型）和 `486a415`（RETURNING 写），但判断它们依赖 wire 响应/客户端工作负载，没有编码进状态不变量 check；最终属性覆盖的是单节点 Raft mock/VFS 相关状态一致性。

### 初始生成缺陷与手工修复

`tools:audit` 初始为 `partial`：

- `layout.notes` 不是 list，layout 被丢弃（warning）；
- `choose_gettimeofday`/`choose_getrandom` 实现 3 个 outcome，但声明 2 个（2 warnings）；
- `tools:detsim` 编译 `check.c` 失败：`get_var_addr` 未声明。生成代码包含 `user_plugin.h`，但 `get_var_addr` 的声明在 `guest.h`。

在会话生成的 `artifacts/check.c` 顶部加入：

```c
#include "guest.h"
```

后，使用 DetSim-agent 的 `_build_plugin` 重新编译通过（`exit 0`）。这是对模型生成物的最小修复，不是 dqlite 适配代码改动。

### 修复后运行结果

用同一个生成 `check.c`/`choose.c` 调用 `tools.detsim.DetSimTool`：

- 插件编译成功；
- DetSim 成功启动两个 tracee，`node 0`，`runnable: 2`；
- 生效的 choice points：`getrandom x2`、`gettimeofday x2`、`read x2`；
- 25 秒 BFS 验证搜索：**未发现 violation**，探索 2230 个 unique state（3948 searched），因预算被 SIGINT 中断。日志在 `artifacts/detsim-cli.log`，结果保存在 `reports/detsim-search.json`。这是“预算内未发现”，不是无 bug 证明。

原始机器可读记录见 `reports/detsim.json`（初始 compile failure）、`reports/detsim-search.json`（手工补 include 后的成功启动 + 25s 搜索）。

### 对历史 bug 变体的检查

把同一生成 oracle 分别指向“仅撤销 `ebf81b0`”和“仅撤销 `486a415`”的适配构建，并让客户端分别运行 `nulls`、`returning` 工作负载，各做 15 秒 BFS：

- null bug：1526 unique states / 2752 searched，**0 violation**；
- returning bug：1507 unique states / 2720 searched，**0 violation**。

生成 oracle 没有自动抓到这两个 bug：它的 10 个属性是节点内部 mock raft/index/registry 不变量，而这两个历史 bug 的可观察后果在 wire 响应类型和 RETURNING 写后的连接行为；手工定向客户端才抓到（见 [`detsim-bug-repro.md`](detsim-bug-repro.md)）。

## 3. 结论

- DetSim-agent 的离线管线可以端到端构建插件并启动本 dqlite 适配。
- 真实 OpenCode 可生成 10 属性 + 3 choice 的模型并通过 audit 的主要门禁，但需要人工修正一个生成 include 和若干声明 warning。
- 生成的状态不变量搜索在当前 25 秒预算内没有报错；尝试用它自动复现两个历史 wire bug 时未触发 violation。
- 两个历史 bug 已由 `test/detsim/run_bugfix_repro.sh` 在 DetSim 中用手工定向工作负载稳定复现：fixed 通过、只撤销 fix 的版本失败。复现记录见 [`detsim-bug-repro.md`](detsim-bug-repro.md)。

## 4. 加大 timeout 的复现尝试（2026-12-21 16:10 CST）

使用同一生成 oracle，将两个 bug 变体的 BFS budget 从 15 秒提高到 **180 秒**：

| 变体 | 实际 wall | 搜索结果 | 结论 |
|---|---:|---|---|
| `bug-null`（撤销 `ebf81b0`） | 97.3s | 14819 searched / 8499 unique，`exhausted=true`，0 violations | 状态空间在预算内耗尽，该 oracle 根本没有检查 NULL wire 类型，无法自动复现 |
| `bug-returning`（撤销 `486a415`） | 60.6s | 0 violations，`status=partial`，validation `failed` | 搜索到某条分支时节点触发 dqlite 断言并 `abort()`，DetSim 报 `Unmodeled syscall: syscall 234`（`tgkill`），未到 180 秒就被截断；不是 oracle violation |

更准确地说：**`ebf81b0`（NULL 类型）没有被生成 oracle 复现**（180 秒内状态空间耗尽且无 violation）；**`486a415`（RETURNING 写）的 BFS 实际复现了该 bug 的致命后果**：`read` EIO 分支关闭连接时，撤销 fix 的节点触发 `vfsMainFileClose` 断言并 `tgkill`。但 DetSim 没有把该 abort 记成 `check.c` 的 violation，而是因 `tgkill` 未建模把搜索标成 `partial/failed` 并中断。手工定向工作负载脚本仍保持稳定差分结果（fixed 通过、bug 版本失败）。

### `tgkill` 的根因定位

在 `bug-returning` 的 180 秒搜索中，节点（tracee 0）的 stderr 实际输出：

```text
dqlite-detsim-node: src/vfs.c:1337: vfsMainFileClose: Assertion `(f->database->shm.lock[0] == 0)' failed.
```

随后 glibc `abort()` 调用 x86_64 syscall 234（`tgkill`，向当前线程发送 `SIGABRT`）；DetSim 的 dispatcher 未建模 `tgkill`，因此报 `Unmodeled syscall: syscall 234` 并结束搜索。定位证据：

- `choose_read` 的 choice 1 对任意 `fd > 2` 返回 `-EIO`；debug 日志显示它分别命中 node 的 accepted client socket（fd 11）和 client socket（fd 3）。
- 把 `read` 的 choice 数从 2 降为 1（禁用 `-EIO` 分支）后，同一个 `bug-returning` 配置的 BFS 在 120 秒预算内耗尽：5973 searched / 3321 unique，无 violation、无 `tgkill`。
- fixed build 在相同 3-choice `gettimeofday/getrandom`、`read` 2 分支的 BFS 中 37.5 秒耗尽，无 `tgkill`。
- 使用临时 debug tracer 把 guest fd 2 写入回显到 host stderr，才捕获到上面的断言文本；debug tracer 是 /tmp 中的一次性副本，DetSim 源码已恢复并重新构建。

根因属于 `486a415` 撤销后的同一条 bug 路径：`INSERT ... RETURNING` 在 `exec_work()` 中先 `sqlite3_step()` 返回 `SQLITE_ROW`，此时写事务/ WAL write lock 已经持起；随后 `leader_exec_result(..., RAFT_ERROR)` 使 `EXEC_RUNNING` 直接进入 `EXEC_DONE`，没有调用 `VfsAbort()`。连接若在此时被关闭（BFS 的 `read` EIO 分支触发协议连接/客户端退出），最后一个 SQLite 连接关闭时 `vfsMainFileClose()` 仍看到 `shm.lock[0] != 0`，触发断言。fixed 版本在 step 前就拒绝请求，因此不会进入这个带锁状态。该 abort 是已知 RETURNING bug 的次级致命后果，不是另一个独立新 bug。

## 5. 3 小时 bug hunt

本地终端 PTY backend 启动失败（`terminal shell exited during startup`），因此改用独立远程会话启动 3 小时后台任务（日志实时可查）：

- 启动：2026-12-21 16:13 CST（08:13 UTC），deadline 19:13 CST；
- 进程：`timeout 10800 python3 sut/dqlite/test/detsim/hunt_3h.py`；
- 日志：`/tmp/dqlite-3h-hunt.log`；
- 结果流：`/tmp/dqlite-3h-hunt-results.jsonl`；
- 每轮报告：`/tmp/dqlite-3h-hunt/`；
- 策略：使用生成的 10 条不变量 oracle + 3-outcome `gettimeofday`/`getrandom`（探索模型实际实现但最初只声明 2 个的第三分支），顺序搜索 `simple`、`prepared`、`stream`、`returning`、`nulls`、`multi` 工作负载；所有阶段预算用完后按 `rand`/`dfs`/`bfs` 循环，直到 3 小时截止。若发现 violation 写入 `VIOLATION-*.json`。

将 `gettimeofday/getrandom` 从 2 分支放宽到 3 分支后做 6 秒 smoke test：DetSim 正常启动，choice points 为 `getrandomx3, gettimeofdayx3, readx2`，6 秒内探索 2488 states，未报错。
