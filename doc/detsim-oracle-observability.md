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
