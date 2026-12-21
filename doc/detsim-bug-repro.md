# DetSim 单节点适配上的历史 bug 复现

日期：2026-12-21。基线：`detsim/adapt` 适配提交 `38079ee`（基于 dqlite `main` `5b3874a`）。

这里采用差分复现：固定代码与“只撤销历史 fix 代码”的 bug 版本使用同一个 DetSim NP=2 配置、同一个静态构建方式和同一个真实 wire protocol 客户端，运行 18 轮 `sw 0/1` 交替步进。两种版本都包含 `DQLITE_DETSIM` 的 VFS 堆 shadow 和单线程 Raft mock，唯一差别是历史修复代码。

## 1. `ebf81b0 fix: preserve SQLITE_NULL type for NULL values (#883)`

- 历史问题：`query.c::value_type()` 在 `sqlite3_column_type()` 已经是 `SQLITE_NULL` 时，仍根据列声明类型把 NULL 映射成 `BOOLEAN`（值 0）或 `ISO8601`（空字符串）。客户端因此无法区分 NULL 和 0/空字符串。
- bug 版本：在适配 commit 上 `git revert --no-commit ebf81b0`，仅撤销 `src/query.c` 的修复（测试文件随 revert，但本次验收使用 wire 客户端）。
- 客户端模式 `nulls`：建表含 `BOOLEAN/DATETIME/DATE/TIMESTAMP` 列，插入一行全 NULL 和一行非 NULL；查询第一行要求 8 列类型均为 `SQLITE_NULL`，第二行要求 BOOLEAN 列为 `DQLITE_BOOLEAN`、时间列仍为 `DQLITE_ISO8601`。

结果：

```text
fixed:  NULLS_OK                                      Tracee #1 exited with status 0
bug:    NULLS_FAIL row=1 col=4 type=11                Tracee #1 exited with status 1
```

bug 版本中 `flag BOOLEAN` 的 NULL 被编码成 `DQLITE_BOOLEAN (11)`，与 fix commit 描述一致。

## 2. `486a415 fix(exec): reject writes that return rows before running them (#923)`

- 历史问题：`src/gateway.c::exec_work()` 在 `sqlite3_step()` 之后才判断返回值；对 `INSERT ... RETURNING` 而言第一次 step 已经执行写并返回 `SQLITE_ROW`，随后请求报错但写入已生效，并留下不可用的连接状态。
- bug 版本：在适配 commit 上 `git revert --no-commit 486a415`，撤销 `src/gateway.c` 的“step 前拒绝非只读且有结果列的语句”修复。
- 客户端模式 `returning`：`CREATE TABLE`；发送 `INSERT INTO ret(id,n) VALUES (1,10) RETURNING n` 作为 EXEC，期望收到 `SQLITE_ERROR` 且 errmsg 含 `rows yielded`；随后查询 `COUNT(*), SUM(n)` 必须为 0；再执行普通 INSERT 必须成功且计数为 1。

结果：

```text
fixed:  RETURNING_OK                                  Tracee #1 exited with status 0
bug:    returning verify failed: 1 (2: COUNT(*))      Tracee #1 exited with status 1
```

bug 版本在拒绝请求之后连接已无法继续正常查询，符合 fix 的测试注释 “Otherwise, connection remains unusable”；fixed 版本拒绝请求、无副作用且连接可继续使用。

## 复现步骤

以下步骤在 `/mnt/share/zhaijingbo-DetSim/DetSim-agent-worktree` 执行：

```bash
# 1. 构建当前 fixed 版本
make -C sut/dqlite -f Makefile.detsim \
  SQLITE_CFLAGS=-I/tmp/sqlite-dev/usr/include \
  SQLITE_LIBS='/tmp/sqlite-dev/usr/lib/x86_64-linux-gnu/libsqlite3.a -lm -ldl -lpthread'

# 2. 从 adapted commit 创建 bug 版本，只撤销 fix
git -C sut/dqlite worktree add --detach /tmp/dqlite-bug-null 38079ee
git -C /tmp/dqlite-bug-null revert --no-commit ebf81b0
cp sut/dqlite/src/detsim/detsim_client_main.c /tmp/dqlite-bug-null/src/detsim/
make -C /tmp/dqlite-bug-null -f Makefile.detsim \
  SQLITE_CFLAGS=-I/tmp/sqlite-dev/usr/include \
  SQLITE_LIBS='/tmp/sqlite-dev/usr/lib/x86_64-linux-gnu/libsqlite3.a -lm -ldl -lpthread'

# 同理对 486a415 创建 /tmp/dqlite-bug-returning
```

DetSim 配置使用 NP=2、两个完全静态的可执行文件、`startup_syscalls: [10, 10]`（mprotect 边界，在任何 socket/eventfd 创建之前），并把客户端模式设为 `nulls` 或 `returning`。批处理每轮对节点和客户端各执行 100 次 `si`，交替 18 轮。

## 结论与边界

- 两个历史 bug 都在 DetSim 单节点真实 SQLite/VFS/网关路径上可稳定区分：fixed 输出成功标记并 exit 0，bug 输出明确失败信息并 exit 1。
- 这两次复现是**手工选择的回归工作负载**（客户端按历史 fix 的语义发起操作），不是 DetSim-agent 自动生成的 oracle 自动发现的。实际用 DetSim-agent（OpenCode）生成的 10 个状态不变量 oracle 对两个 bug 变体各做 15 秒 BFS，均未触发 violation；记录见 [`detsim-agent-e2e.md`](detsim-agent-e2e.md)。
- 复现使用 dqlite 自身的 `DQLITE_DETSIM` VFS 适配；没有为这两个 bug 增加任何新的 DetSim 系统调用。
