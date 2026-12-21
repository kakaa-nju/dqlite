# DetSim oracle 观测层扩展与搜索调度

日期：2026-12-21。基于 3 小时 hunt 结果做的两项改进。

## 1. 扩展 oracle 观测层

### 只读 witness globals

节点在 `src/detsim/detsim_raft_mock.c` 导出三个只读观测全局变量，初始为 0，不改变目标行为：

| global | 写入点 | 含义 |
|---|---|---|
| `detsim_oracle_null_type_error` | `src/query.c::encode_row()` | SQLite 原值为 `SQLITE_NULL`，但按声明类型编码成了非 NULL 类型（`ebf81b0` 的 bug 症状） |
| `detsim_oracle_failed_exec_txn_write` | `src/leader.c::exec_tick()` 的 `EXEC_DONE` | 失败的 EXEC 结束时连接仍处于 `SQLITE_TXN_WRITE`（`486a415` 的 bug 症状） |
| `detsim_oracle_last_close_lock` | `src/vfs.c::vfsMainFileClose()` | 最后一个连接关闭时 WAL write lock (`shm.lock[0]`) 仍非 0 |

oracle 插件通过 DetSim 的 `eval<long>("detsim_oracle_*", 0, &ok)` 读取这些全局变量。

### 新增 oracle 属性

[`test/detsim/oracle_check.c`](../test/detsim/oracle_check.c) 在之前生成的 10 条状态不变量基础上新增：

- `PROP-11 null_wire_type`：`check_null_wire_type()`；
- `PROP-12 failed_exec_txn_write`：`check_failed_exec_txn_write()`；
- `PROP-13 close_shm_lock`：`check_close_shm_lock()`。

属性元数据在 [`oracle_properties.json`](../test/detsim/oracle_properties.json)。用 DetSim-agent 的 `audit` 工具以 `/tmp/dqlite-np2-root` 作为 DetSim root 检查：13 properties，0 failure，0 warning，`check.c` 与 `choose.c` 均编译通过。

### 验证结果

- fixed build（`sut/dqlite/build-detsim`，含 witness 更新）：3 秒 BFS smoke，无 violation。
- `bug-null`（撤销 `ebf81b0` 的 worktree，重新加 witness 并编译）：BFS 约 120 秒内报 `[CHECK FAILED] null_wire_type`，DetSimTool 将其作为 violation 返回。
- `bug-returning`（撤销 `486a415` 的 worktree，重新加 witness 并编译）：BFS 约 20 秒内报 `[CHECK FAILED] failed_exec_txn_write`，DetSimTool 返回 2 violations（属性失败 + `Stopped for illegal state`），不再只是 unmodeled `tgkill` 中断。

DetSim-agent 侧同时把 `Unmodeled syscall: syscall 234`（`tgkill`/SIGABRT）以及 `Tracee # stopped for signal ...` 解析为 `violation`，因此 abort 类 bug 也会作为 crash violation 被记录，而不是普通 cutoff。

## 2. 搜索调度改进

[`hunt_3h.py`](../test/detsim/hunt_3h.py) 现在：

- BFS 每个 workload 只运行一次；已耗尽的状态空间不再重复跑；
- 循环阶段只使用 `rand`/`dfs`，并显式设置更深的深度：
  - `rand 100`、`dfs 60`、`rand 200`、`dfs 120` 轮换；
- 连续 5 次 DetSim 启动失败自动中止，避免 NP 不匹配空转；
- 支持 `DQLITE_HUNT_SECONDS` 覆盖时长（默认 3 小时），便于短 smoke；
- 支持 `DQLITE_ORACLE_CHECK` / `DQLITE_ORACLE_CHOOSE` 指向 oracle 插件。

此前的实测数据表明旧调度中 87% 时间花在 depth-10 的 `rand` 上，每个阶段只有 59 unique；新调度避免重复 BFS 并提高随机/DFS 深度。
