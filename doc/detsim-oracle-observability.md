# DetSim oracle 观测层扩展与搜索调度

日期：2026-12-21。基于 3 小时 hunt 结果做的两项改进。

## 1. 扩展 oracle 观测层

### 只读 witness globals

节点在 `src/detsim/detsim_raft_mock.c` 导出三个只读观测全局变量，初始为 0，不改变目标行为：

| global | 写入点 | 含义 |
|---|---|---|
| `detsim_oracle_null_type_error` | `src/query.c::encode_row()` | SQLite 原值为 `SQLITE_NULL`，但按声明类型编码成了非 NULL 类型（`ebf81b0` 的 bug 症状） |
| `detsim_oracle_failed_exec_txn_write` | `src/leader.c::exec_tick()` 的 `EXEC_DONE` | 失败的 EXEC 结束时连接仍处于 `SQLITE_TXN_WRITE`（`486a415` 的 bug 症状） |
| `detsim_oracle_query_partial_error` | `src/query.c::query__batch()` | query 出错后 response buffer 仍残留 partial row 字节（`366191c` 的 bug 症状） |
| `detsim_oracle_wal_out_of_order_write` | `src/vfs.c::vfsWalFileWrite()` | frame page 写入早于 frame header 分配（`5b3874a` 的 out-of-order 模式） |
| `detsim_oracle_last_close_lock` | `src/vfs.c::vfsMainFileClose()` | 最后一个连接关闭时 WAL write lock (`shm.lock[0]`) 仍非 0 |

oracle 插件通过 DetSim 的 `eval<long>("detsim_oracle_*", 0, &ok)` 读取这些全局变量。

### 新增 oracle 属性

[`test/detsim/oracle_check.c`](../test/detsim/oracle_check.c) 在之前生成的 10 条状态不变量基础上新增：

- `PROP-11 null_wire_type`：`check_null_wire_type()`；
- `PROP-12 failed_exec_write`：`check_failed_exec_txn_write()`；
- `PROP-13 close_shm_lock`：`check_close_shm_lock()`；
- `PROP-14 query_partial_error`：`check_query_partial_error()`（query 出错后必须丢弃 partial row 字节并保留 response header，对应 `366191c`）；
- `PROP-15 wal_out_of_order_write`：`check_wal_out_of_order_write()`（frame page 写入不得早于 frame header 分配，对应 `5b3874a` 的 out-of-order 模式）。

属性元数据在 [`oracle_properties.json`](../test/detsim/oracle_properties.json)。用 DetSim-agent 的 `audit` 工具以 `/tmp/dqlite-np2-root` 作为 DetSim root 检查：13 properties，0 failure，0 warning，`check.c` 与 `choose.c` 均编译通过。

### 验证结果

- fixed build（`sut/dqlite/build-detsim`，含 witness 更新）：3 秒 BFS smoke，无 violation。
- `bug-null`（撤销 `ebf81b0` 的 worktree，重新加 witness 并编译）：BFS 约 120 秒内报 `[CHECK FAILED] null_wire_type`，DetSimTool 将其作为 violation 返回。
- `bug-returning`（撤销 `486a415` 的 worktree，重新加 witness 并编译）：BFS 约 20 秒内报 `[CHECK FAILED] failed_exec_txn_write`，DetSimTool 返回 2 violations（属性失败 + `Stopped for illegal state`），不再只是 unmodeled `tgkill` 中断。
- `bug-query-returning`（撤销 `366191c` 的 worktree，重新加 witness 并编译；workload 使用新增 `Y INSERT ... RETURNING` 预期失败语句）：BFS 报 `[CHECK FAILED] query_partial_error`，DetSimTool 返回 2 violations。该次验证说明新增观测不局限于前两类 bug。
- 额外 mutation 样本（均为 `/tmp` 临时 worktree，不在仓库中）：
  - `5b3874a`（WAL out-of-order）：已加入 `PROP-15` witness；但 35 秒 script BFS 没有触发该模式（正常 SQLite 路径未必产生 out-of-order VFS 写），仍是覆盖缺口；
  - `df42f76`（VfsAbort on error）：35 秒 script BFS 未发现 violation；该变体的冲突解决后仍可构建，但当前 workload/oracle 尚未捕获。
  - `b434264`、`c90c3cb` 的 revert 在当前分支存在冲突，未作为本轮有效 mutation 样本。

## 4. 多客户端随机 workload 与 hunt 内场景

- `detsim_client_main.c` 新增 `multi_script A|B <inline:...>`：
  - A 创建共享表 `mt`；
  - B 等待 `mt` 存在（与 `multi` 相同的 schema 同步）；
  - 两个客户端分别执行不同的 inline 随机 SQL（插入/更新/预期主键失败/查询）。
- `hunt_3h.py`：
  - 循环交替运行 NP=2 `script` 随机 workload 与 NP=3 `multi_script` 并发 workload；
  - 启动时先运行 `run_scenarios()`：
    - 调用 `run_cases.sh` 验证 prepared/stream/multi/snapshot；
    - 用 `DetSimExplorer` 验证 12-step warm-start prefix 的 `reset` + `batch` 重放，比较 state hash；
    - 场景结果写入 `HUNT/scenarios/SCENARIOS.json` 与 `run_cases.log`；场景失败则中止 hunt。
- 已单独验证：
  - host 上 `multi_script` 两个客户端都返回 `SCRIPT_OK`；
  - DetSim NP=3 的 `multi_script` 12 秒 smoke 可启动；
  - `run_scenarios()` 返回 True（snapshot 与 warmstart 均通过）。

## 3. 场景与并发验证

- **NP=3 immutable tracer**：`/tmp/dqlite-np3-root/tracer`（从 commit `eb93d08` 在 `/tmp` 独立构建，SHA-256 `899bb2c12aca142a09244df6126949f7b5515de8e03f9147baf24ea996fdffbf`，权限 0555）。
  - `hunt_3h.py` 通过 `DETSIM_ROOT_NP3` 为 `Nodes=3` 的 `multi` phase 选择该 root；NP=2 的 script phase 继续使用 `DETSIM_ROOT`。
  - `fixed-multi-client-c3-bfs` 使用现有 `multi` 模式的两个并发 client 验证 NP=3 路径。
- `run_cases.sh` 使用不可变 NP=2/NP=3 tracer 全部通过：
  - `prepared`
  - `stream`（batches=3 rows=300）
  - `multi`（两个客户端并发，各看到 count=6 sum=21）
  - `snapshot`（DetSim `load --adopt` 恢复后继续插入/读取，`SNAP_PHASE2_OK`）
- **warm-start replay**：用 `DetSimExplorer` 推进 12 个 syscall，`save_prefix` 写出 12 条命令的 `init.cmds`；`reset()` 后在新的会话中 `batch <init.cmds>`，`info` 返回的 state hash 与记录前一致。
- DetSim 单节点 mock 没有磁盘持久化/重启（见 `doc/detsim-raft-mock.md` 范围限制）；这里的 snapshot restore + warm-start replay 是可验证的持久化/恢复等价场景。

DetSim-agent 侧同时把 `Unmodeled syscall: syscall 234`（`tgkill`/SIGABRT）以及 `Tracee # stopped for signal ...` 解析为 `violation`，因此 abort 类 bug 也会作为 crash violation 被记录，而不是普通 cutoff。

## 2. 搜索调度改进

[`hunt_3h.py`](../test/detsim/hunt_3h.py) 现在：

- BFS 每个固定 workload 只运行一次；已耗尽的状态空间不再重复跑；
- 旧版的 `rand`/`dfs` 即使加深也只会回到浅层状态（实测 `rand 100/200` 每阶段约 150–180 unique，`dfs 120` 约 2507 unique，远低于一次 BFS 的 8k–13k），因此循环阶段改为 **生成新的随机 SQL workload**：
  - `detsim_client_main.c` 新增 `script <file|inline:...>` 模式，支持 `E`（成功 exec）、`X`（预期失败 exec）、`Q`（query drain）；
  - 由于 DetSim 的虚拟文件系统不暴露宿主 `/tmp` 文件给 tracee，hunt 通过 `inline:` argv 传 workload（`|` 分隔语句），同时在 `workloads/seed-N.sql` 留一份供宿主复现；
  - `hunt_3h.py::generate_workload(seed)` 生成确定性的 CREATE/INSERT/UPDATE/DELETE/预期约束失败/BEGIN-COMMIT/查询序列；
  - 每个 seed 做一次 BFS 后切换下一个 seed，持续生成新的状态图直到 deadline；
- 连续 5 次 DetSim 启动失败自动中止，避免 NP 不匹配空转；
- 支持 `DQLITE_HUNT_SECONDS` 覆盖时长（默认 3 小时），便于短 smoke；
- 支持 `DQLITE_ORACLE_CHECK` / `DQLITE_ORACLE_CHOOSE` 指向 oracle 插件。

此前第二轮数据：固定 5 个 workload 的 BFS 共约 2.8 分钟全部耗尽，随后 2.87 小时都花在 `rand/dfs` 上且没有新增有效覆盖；新调度把剩余预算转给不同的 SQL workload。

## 5. 多 server oracle（3 节点原型）

`oracle_check.c` 在 `NP >= 4` 时把 tracee 0..2 视为 3 个 server（其余为 client），对所有 server 检查：
- 每节点 Raft index ordering、term/commit/last_applied 单调性；
- registry/db/active_leader/mock job queue 不变量；
- 3 节点 `config_n == 3` 且恰好一个 leader；
- 所有节点的 protocol/SQLite witness（NULL wire type、query partial error、WAL out-of-order、failed exec txn write、close SHM lock）。

`hunt_3h.py` 增加 NP=5 多 server 路径：3 个 server tracee + 2 个 `multi_script` client tracee，使用 `/tmp/dqlite-np5-root`（DetSim eb93d08 的 NP=5 构建）并运行 `multi_server_script` BFS。

## 6. 新增多 server 协议/apply 观测（PROP-16..22）

在 3-server mini-Raft 上增加只读 sticky witness：

- `PROP-16 fsm_apply_error`：已提交 entry 的 FSM apply 必须返回 `RAFT_OK`；
- `PROP-17 follower_apply_uncommitted`：只有 committed entry 才能进入 FSM apply；
- `PROP-18 raft_append_gap`：follower 不应看到日志 index 空洞；
- `PROP-19 raft_term_regression`：旧 term 的 Append 必须被忽略；
- `PROP-20 duplicate_apply`：同一 entry 最多 apply 一次；
- `PROP-21 raft_log_conflict`：重复 index 的 term/kind/payload 必须一致；
- `PROP-22 raft_leader_conflict`：同一 term 不应出现两个 leader id。

`oracle_check.c` 在 `NP >= 4` 时对 0..2 三个 server 全部检查这 22 条属性；单 server NP=2/3 沿用单节点路径。
当前审计结果：`22 properties, 0 failure(s), 0 warning(s)`。
