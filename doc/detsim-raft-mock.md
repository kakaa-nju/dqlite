# dqlite 的 DetSim 单线程 Raft mock（第一版）

状态：**已实现并可在 DetSim 中运行**（2026-12-21，分支 `detsim/adapt`）。

这一版的目标不是证明 Raft 共识，而是先让真实的 dqlite TCP 协议、连接/网关、leader 写队列、SQLite 状态机、VFS、FSM 和客户端协议在 DetSim 中跑通。为此使用一个始终为单节点 leader 的 Raft mock，并让整个节点运行在一个 libuv 事件循环线程中。

## 1. 入口和单线程化

- `src/detsim/detsim_node_main.c`：`dqlite-detsim-node <id> <address> <data-dir>`。
  - 调用 `dqlite_node_create()` 和 `dqlite_node_set_bind_address()`。
  - 不调用 `dqlite_node_start()`，因此跳过数据目录锁和 `pthread_create()`。
  - 调用内部 `dqlite__run(node)`，在**调用者主线程**运行普通 `taskRun()`/libuv loop。
  - 在创建节点前设置 `UV_USE_IO_URING=0`，避免 libuv 1.48 的 io_uring 探测。
- `src/server.c`：新增内部 `dqlite__run()`，仅包装已有 `taskRun()`；普通 `dqlite_node_start()` 行为未改。
- `taskRun()` 仍按原代码初始化 listener、handover/stop async handle 和 startup timer；这些 async handle 使用 DetSim 已实现的 eventfd2。没有额外节点线程，`role_management` 保持默认关闭。
- `src/detsim/detsim_client_main.c`：一个使用真实 dqlite wire protocol 的阻塞客户端，用于验证 `OPEN`、`EXEC_SQL`、`QUERY_SQL` 和结果行编码。

## 2. 最简 Raft mock

`src/detsim/detsim_raft_mock.c` 在 DetSim 独立构建中替换 `src/raft/*` 和 `src/transport.c`，实现 dqlite 非 Raft 代码实际链接用到的接口：

- 节点启动后立即是 `RAFT_LEADER`，配置只包含自己一个 `RAFT_VOTER`；没有 election、heartbeat、term 轮换或 RPC。
- `raft_apply()` 为命令分配递增的 `last_index`，保存传入 buffer 的所有权，先返回 `RAFT_OK`；真正的 FSM `apply` 和回调在之后一次 libuv idle 迭代中按 FIFO 顺序执行。回调前更新 `last_applied`/`commit_index`，并设置 `req->index`。
- `raft_barrier()` 同样入队并在后续迭代完成，以保留 `leader.c` 的异步读屏障状态机。
- `raft_io.async_work`（gateway 的 `exec_work`/`query_work`）进入同一个单线程 FIFO 延迟队列，在当前调用栈返回后执行 `work()`，再调用 `cb(req, work_status)`。不会调用 `uv_queue_work` 或创建线程。
- `raft_timer_start()/stop()` 使用当前 libuv loop 的 `uv_timer_t`；不读取宿主 wall clock，定时器触发由 DetSim 的虚拟时间推进控制。
- `raft_configuration_*` 使用普通堆内存；`raft_malloc/free/calloc/realloc` 直接封装 libc allocator。
- `raft_add/assign/remove/transfer`、Raft transport 的 `raftProxy*` 和 `transportDefaultConnect` 提供最小实现：成员变更/transfer 返回固定错误；`transportDefaultConnect` 只解析数值 IPv4 `host:port` 并阻塞连接，供客户端和 role API 编译/运行需要。当前节点不通过 Raft RPC 连接其他节点。
- `raft_uv_*` 提供空操作兼容符号，使 `server.c` 的初始化和错误清理路径无需大规模改动。
- 启动时通过 `raft_register_state_cb` 回调一次 `UNAVAILABLE -> LEADER`，让 dqlite 原有的 `state_cb` 初始化 leader 状态。

**范围限制：** 一个进程只能运行一个 mock 节点；没有多节点、复制、选主、日志持久化/重放、snapshot、自动恢复或动态成员。这不是可替换生产 Raft 的实现，只是 DetSim 中用于单节点事务/协议研究的确定性执行底座。

## 3. VFS WAL-index 堆内存适配

原 `vfs.c` 用 `memfd_create` + `mmap(MAP_SHARED/MAP_PRIVATE)` + `mremap(MREMAP_FIXED)` 实现 SQLite WAL-index 的共享页、写事务私有 shadow 和 publish/rollback。DetSim 快照当前只捕获私有映射，且 `mmap` 不接受文件 `MAP_SHARED`。在 `DQLITE_DETSIM` 构建下，`src/vfs.c` 改为：

- 每个数据库有一组独立的 32KiB 堆 region 作为共享 backing（`vfsShm.regions`）；每个连接为每个 region 保留一块**地址稳定**的私有 shadow（`mappedShmRegions.ptr[i]`）。
- `vfsMainFileShmMap` 为连接分配/复制 shadow；因为 SQLite 会缓存 `xShmMap` 返回的指针，shadow 的地址不会在 redirect/publish/rollback 时改变。
- 获取写锁（`vfsRedirectShm`）把共享 backing 复制到该连接 shadow；`vfsPublishShm` 先把写者 shadow 写回共享 backing，再同步到所有仍打开的连接 shadow；`vfsRollbackShm` 用共享 backing 恢复写者 shadow。
- `vfsShmClose`/`vfsMainFileShmUnmap` 释放 region/shadow 并解除连接链表。
- 该后端只在单线程 libuv loop 中使用，不做锁竞争/跨线程可见性模拟；它保留了 SQLite 事务、WAL framing、页面可见性和 leader 读写路径，不改 `gateway.c`、`leader.c`、`fsm.c` 的状态机。

因此在 DetSim 路径下，不再需要 `memfd_create`、`MAP_SHARED` 文件映射或 file-backed `mremap`；`memfd_create`/`mremap` 的 DetSim 基础实现仍保留给其他程序。

## 4. 构建

`Makefile.detsim` 是独立构建，不改变默认 `Makefile.am`/`libdqlite` 目标。它用 `-DDQLITE_DETSIM` 编译 dqlite 普通源码，用 mock 替换 Raft/transport，并默认完全静态链接，避免 DetSim 的加载器在动态 libm/glibc 版本解析上遇到宿主差异。

当前机器上的 SQLite 头/静态库位于 `/tmp/sqlite-dev`，可这样构建：

```sh
make -f Makefile.detsim \
  SQLITE_CFLAGS=-I/tmp/sqlite-dev/usr/include \
  SQLITE_LIBS='/tmp/sqlite-dev/usr/lib/x86_64-linux-gnu/libsqlite3.a -lm -ldl -lpthread'
```

产物：

- `build-detsim/dqlite-detsim-node`
- `build-detsim/dqlite-detsim-client`

需要静态 SQLite 和 libuv（`/usr/lib/x86_64-linux-gnu/libuv.a`）。正常 autotools 构建不受影响；`src/vfs.c` 的新增代码全部在 `DQLITE_DETSIM` 下。

## 5. 在 DetSim 中运行

单客户端探针使用 NP=2 的 DetSim tracer（`make NP=2`）。`test/detsim/run.sh` 自动生成临时配置/批处理并运行：

```sh
test/detsim/run.sh
```

四类行为验证使用 `test/detsim/run_cases.sh`。它会构建 NP=2 和 NP=3 的 tracer（`DETSIM_BUILD=1`），依次运行 prepared、stream、multi、snapshot：

```sh
DETSIM_BUILD=1 test/detsim/run_cases.sh
# 或显式提供 TRACER_NP2/TRACER_NP3 二进制
```

关键配置：

- `Tracee[0]` 是节点 `dqlite-detsim-node 1 127.0.0.1:9101 /tmp/...`，其余 tracee 是客户端 `dqlite-detsim-client 127.0.0.1:9101 <mode> [role]`。
- `Addr` 为 `["127.0.0.1", "127.0.0.2", ...]`，节点监听 `127.0.0.1:9101`；多客户端模式使用三个 tracee。
- `RuntimeProfile.startup_syscalls = [10, 10]`（NP=3 时为 `[10,10,10]`）：对这些完全静态二进制，`mprotect` 是进入 main 后、创建任何 fd 之前的共同边界。边界不能放在 `socket`/`listen` 等之后，因为 DetSim 启动 prelude 原生执行的 fd 不会被虚拟 FdManager/SockState 接管；放在 `epoll_pwait` 还可能因阻塞 syscall 的启动捕获而不返回。
- 批处理按轮次交替执行 `sw 0`（节点）、`sw 1`/`sw 2`（客户端）的 `si`，让节点先监听，再通过 connect/write 唤醒对端 pending epoll/read。
- `dqlite-detsim-node` 在启动时调用 `dqlite_node_set_busy_timeout(node, 10000)`：dqlite 的 `config__init` 默认把 `busy_timeout` 留为 0；并发写会先排在 `db->active_leader` 后等待，若立即触发 busy timer 就会返回 `RAFT_BUSY`（SQLite `database is locked`）。10 秒 busy window 与 dqlite 自带并发测试的做法一致；在 DetSim 中该 timer 只有显式 `si timeout` 推进虚拟时间才会过期。

## 6. 已完成的验证（2026-12-21）

1. **宿主机直接运行**（不经 DetSim）：节点 + 客户端通过真实 wire protocol 完成 `CREATE TABLE`、两条 `INSERT`、`SELECT`，输出：

   ```
   row 1 hello
   row 2 world
   DQLITE_DETSIM_OK
   ```

2. **DetSim NP=2 基础运行**：`test/detsim/run.sh` 通过。日志中可见：
   - 节点完成 `socket/bind/listen/epoll_ctl/epoll_pwait`，客户端完成 `socket/connect/read/write`；
   - 客户端发出 `OPEN`、`EXEC_SQL`、`QUERY_SQL`，节点经 `gateway`/`leader`/`fsm`/`vfs` 处理并返回结果；
   - 客户端最终输出 `row 1 hello`、`row 2 world`、`DQLITE_DETSIM_OK` 并以 status 0 退出；
   - 无 `DetSim state/execution error`。

3. **四类行为验证**：`DETSIM_BUILD=1 test/detsim/run_cases.sh` 通过，输出：

   ```
   PASS prepared
   PASS stream (batches=3 rows=300)
   PASS multi (A and B each see count=6 sum=21)
   PASS snapshot (restore + insert/read: SNAP_PHASE2_OK)
   ALL DQLITE DETSIM CASES PASSED
   ```

   各场景内容：
   - **prepared**：`clientSendPrepare` 准备 `INSERT ... VALUES (?, ?)`，以参数 `(1, "alpha")`、`(2, "beta")` 两次 `clientSendExec`，再准备 `SELECT name FROM prep WHERE id = ?` 以参数查询，校验返回 `beta`，最终 finalize；输出 `PREPARED_OK`。
   - **stream**：一条递归 CTE 查询返回 300 行，客户端按 `clientRecvRows` 循环读取，直到服务端 `DQLITE_RESPONSE_ROWS_DONE`；实际收到 **3 个 batch**（`DQLITE_RESPONSE_ROWS_PART` 分片），逐行校验 `x` 和 `row-%04d`，输出 `STREAM_BATCHES=3 STREAM_ROWS=300`、`STREAM_OK`。
   - **multi**：NP=3，节点 + 客户端 A/B；A 建表后插入 id 1,3,5，B 等待 schema 可见后插入 id 2,4,6，两连接并发交错执行。两个客户端最终都查询到 `COUNT(*)=6`、`SUM(id)=21`，分别输出 `MULTI_A_OK count=6 sum=21`、`MULTI_B_OK count=6 sum=21`。
   - **snapshot**：NP=2。第一阶段客户端建表、提交两行、打印 `SNAP_PHASE1_OK`，随后在 `clock_nanosleep(1s)` 阻塞；DetSim 捕获该 pending syscall 的全局状态 hash（通过 batch 末尾 `info current` 读取）。第二阶段在新的 tracer 进程中 `load --adopt <hash>`，`si timeout` 推进虚拟时间唤醒客户端；客户端继续提交第 3 行并查询 1,2,3 三行，打印 `SNAP_PHASE2_OK` 并以 status 0 退出。第二阶段没有重放 `SNAP_PHASE1_OK`，证明是恢复后继续执行而非重新启动。

4. 此前 DetSim 通用回归仍为 3 dedicated suites + 40 generic cases、0 failures；本轮未修改 DetSim 源码，只扩展了 dqlite 适配和测试。

**尚未验证：** 多节点 Raft；dqlite 自带的 munit 集成测试在 DetSim 中整体运行；并发 DDL/故障/断连重试；更长的行流背压（当前只验证行流分片，未做客户端慢读/发送缓冲背压）；快照恢复后的多客户端同时继续。下一阶段可补这些性质，以及回滚/错误恢复场景。

## 7. 多 server 简化 Raft（固定 3 节点原型，2026-12-22）

状态：**原型已实现**。单节点模式保持原有行为；带 peer list 的节点组成固定 3 节点集群。

### 入口与拓扑

```text
dqlite-detsim-node <id> <address> <data-dir> <peer-list>
peer-list: "1@127.0.0.1:PORT,2@127.0.0.2:PORT,3@127.0.0.3:PORT"
```

- 每个 server 仍是独立 tracee 进程，各自运行一个 dqlite 节点和一个 libuv loop。
- 每个 server 同时监听：
  - dqlite client 端口：`<address>`；
  - Raft RPC 端口：客户端端口 + 1000。
- 默认 node 1 是初始 leader，node 2/3 是 follower。
- DetSim 多 server 配置使用 NP=5：3 个 server tracee + 2 个 client tracee；`DETSIM_ROOT_NP5` 指向 NP=5 tracer root。

### 简化 Raft 行为

- 固定成员、静态初始 leader，不做真实选举、term 投票、pre-vote、check-quorum、动态成员变更。
- 内存 log/term/vote；不做磁盘持久化、snapshot、compaction 或日志恢复。
- `raft_apply()`/`raft_barrier()` 在 leader 内存 log 追加 entry，并通过真实（DetSim 模拟的）TCP socket 发送类似 AppendEntries 的自定义帧：
  - 包含 index/term/kind/payload；
  - leader 向 follower 发送页面帧（`COMMAND_FRAMES` 或 barrier）；
  - follower 存入内存 log 并 ACK；
  - leader 收到 follower ack 后按 3 节点多数派（leader + 1 follower）提交；
  - follower 收到 leader_commit 后按序调用 dqlite FSM `apply_frames()`，更新本地 SQLite/VFS；
  - leader 本地也通过同一 FSM 路径 apply，再回调 `leader_exec`。
- 断连/读错误会关闭对应 peer 连接；leader 通过一次性 timer 重连并重发未确认 entry。follower 保留 listener 等待重连。
- 简化 leader transfer：
  - client 发送 dqlite `TRANSFER` 请求到当前 leader；
  - leader 要求目标 follower 已追上当前 commit index，发送 transfer 消息并降为 follower；
  - 未提交的 pending proposal 回调返回 `RAFT_NOTLEADER`（`leader_exec` 会 `VfsAbort` 本地事务）；
  - 目标 follower 截断未提交后缀、提升为 leader、递增 term，并连接/通知其他节点；
  - 旧 leader 上现有客户端连接由 dqlite `state_cb` 标记 leadership lost；客户端可通过 `LEADER` 请求发现新 leader 并重连。
- 仍保留的局限：
  - 没有自动 leader 失效检测/election（当前通过显式 `TRANSFER` 触发切换）；
  - 没有消息延迟/乱序/重复的独立故障注入（当前通过 TCP 连接错误/断连重连覆盖部分网络故障）；
  - 没有真实持久化、snapshot 传输、动态成员、完整 Raft 安全证明。

### 验证

- `test/detsim/run_multi_server.sh`（宿主机 3 进程 smoke）：通过
  - 3-server simple 写入/查询并复制；
  - follower 返回 `NOT_LEADER`；
  - `transfer 2` 切换 leader、客户端重新发现/连接 node 2、读到提交数据：`FAILOVER_OK leader_id=2`。
- DetSim NP=5 配置/批处理 smoke 已执行到 `DQLITE_DETSIM_OK`；`hunt_3h.py` 增加了 `multi_server_simple` fixed phase 和 `multi_server_script` 循环 phase。
- `oracle_check.c` 在 `NP>=4` 时把 `0..2` 视为 server tracees，逐 server 检查状态/witness，并增加 3-server 单 leader/config_n=3 检查（NP=2/3 单服务器路径保持原语义）。

当前 `run_cases.sh` 的 prepared/stream/multi/snapshot 单 server 回归仍全部通过。
