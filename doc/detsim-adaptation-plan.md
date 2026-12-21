# dqlite 的 DetSim 单线程适配方案

状态：**第一版已实现并可运行**（2026-12-21）；原方案中“保留真实 Raft core/只替换 raft_io”的部分已被首版 **Raft mock** 取代，后续如要研究共识再恢复真实 Raft core。实现说明见 [`detsim-raft-mock.md`](detsim-raft-mock.md)。

- 基线：`kakaa-nju/dqlite` 的 `main`，提交 `5b3874a54531d47d87527fa1281805e0360b75b7`（2026-12-15），与 `canonical/dqlite` 该提交一致。
- 适配分支：`detsim/adapt`。
- 目标：让真实的 dqlite 事务/网关/SQLite 代码运行在 DetSim 的 Linux 用户态、多进程、系统调用级确定性执行环境中。
- 非目标：证明 Raft 正确性、保留自动角色管理、持久化磁盘格式、多线程数据竞争覆盖、经典 2PC。

**首版已落地（2026-12-21）：** 单线程 `dqlite__run()` runner、`dqlite-detsim-node/client` 静态可执行文件、`src/detsim/detsim_raft_mock.c`（始终单节点 leader、FIFO 延迟 apply/barrier/async_work、libuv timer）和 `DQLITE_DETSIM` 下的 VFS WAL-index 堆内存 shadow/publish/rollback。真实 dqlite wire protocol 已在 NP=2 DetSim 中完成建表、插入和查询，客户端输出 `row 1 hello` / `row 2 world` / `DQLITE_DETSIM_OK`。随后 `test/detsim/run_cases.sh` 已通过四类验证：prepared statement（`PREPARED_OK`）、行流分片（3 batches/300 rows，`STREAM_OK`）、两客户端并发写入并互相可见（`MULTI_A_OK`/`MULTI_B_OK count=6 sum=21`）、以及 `load --adopt` 快照恢复后继续提交和查询（`SNAP_PHASE2_OK`）。尚未做多节点 Raft、munit 集成测试整体在 DetSim 中运行、断连/故障恢复和慢读背压。

## 1. 保留什么，替换什么

**保留（不改其事务/协议逻辑）**

- `src/conn.c`、`src/gateway.c`、`src/client/`：TCP 帧、握手、请求分发、prepared statement、行流。
- `src/leader.c`、`src/query.c`、`src/fsm.c`、`src/vfs.c`：leader 写事务队列、读屏障、SQLite 事务帧提取/复制/应用。`vfs.c` 的 WAL-index 共享页底层需替换为可快照的单线程存储后端，见下文“实施中确认的例外”。
- 真实 SQLite（静态编入、保留 DWARF）；它是被测状态机，不能用简化 KV 替代。
- ~~dqlite 自带的 Raft 核心：第一版保持其回调/提交语义，只替换设备与运行时适配层。~~ **首版改为最简 Raft mock**（`src/detsim/detsim_raft_mock.c`）：保留 `gateway/leader/fsm` 所需的异步 apply/barrier/async_work 回调契约，但不做选举、复制或日志持久化；后续研究共识时可再换回真实 Raft core。

**替换或裁剪**

| 原路径 | 适配后的路径 | 原因 |
|---|---|---|
| `dqlite_node_start()` 创建事件循环 pthread（`src/server.c:846`） | 新 runner 直接在当前 tracee 主线程运行 libuv loop | 单线程；避免定时 futex 和多线程调度 |
| `dqlite_server_*` 的刷新线程、自动加入/角色管理（`src/roles.c`） | 不使用；固定拓扑、固定成员 | 控制面与数据事务正交，含大量工作队列 |
| gateway 调用 `raft_io.async_work`，默认落到 libuv `uv_queue_work`（`src/gateway.c:537`、`:782`；`src/raft/uv_work.c:60`） | 单线程延迟工作队列（trampoline），由事件循环显式排空 | 保留异步完成契约，不引入线程 |
| `raft_uv` 的磁盘日志、Linux AIO、eventfd、snapshot/truncate 工作（`src/raft/uv_*.c`） | 内存 `raft_io` 后端；不持久化，不做 compaction/快照安装 | DetSim 没有 Linux AIO；这些也不是本次增量 |
| 阻塞 connect + `uv_queue_work`（`src/transport.c:189`）以及 `uv_getaddrinfo`（`src/raft/uv_tcp_connect.c:304`） | 纯数值 IPv4 的非阻塞 TCP transport，无 DNS、无线程 | DetSim 只模拟 AF_INET；实验网络无需域名解析 |
| `handover`/`stop` 等 `uv_async_t` | 第一版不启用 handover/stop 等控制路径；由实验 runner 控制退出 | 减少无用句柄和生命周期分支 |
| 自动恢复、权重/站立者/transfer、日志压缩、控制面请求（add/remove/assign 等） | 第一版裁剪或返回固定错误 | 减少非目标路径；只保留固定成员的提交/应用与客户端请求 |

**实施中确认的例外（2026-12-17）**

`src/vfs.c` 不能按原计划“完全不动”：它用 `memfd_create` + `mmap(MAP_PRIVATE/MAP_SHARED)` + `mremap(MREMAP_MAYMOVE|MREMAP_FIXED)` 保存/发布/回滚 SQLite 的 WAL-index。DetSim 的快照只捕获 private VMA，暂不支持 MAP_SHARED 文件映射；仅增加 memfd/mremap syscall 不足以运行这段 VFS 代码（详见 `doc/detsim-syscall-checklist.md`）。因此后续必须增加一个 VFS 存储适配：把 WAL-index 的共享页映射改成单线程 heap/私有缓冲，用普通内存拷贝/交换实现原有的 shadow→publish/rollback 语义，同时保持 SQLite 事务、WAL framing、可见性逻辑不变。这是可接受的内存后端适配，不是改事务状态机；但应在 WP2 单列并先做，否则节点一旦打开 SQLite 数据库就会被 MAP_SHARED 拒绝。

**硬约束**

- 不改 `gateway.c`、`leader.c`、`fsm.c`、`vfs.c` 的业务状态转移来“迎合”DetSim；VFS 仅允许上述共享页后端替换，不改变 WAL/事务语义。
- 所有适配逻辑放在新目录（建议 `src/detsim/`）和少量编译期 backend 接缝中。正常 `libdqlite` 构建和公共 API 行为不变。
- 关键外部事件必须保持为真正的外部事件：客户端 TCP 请求、提交完成、其他节点响应。不能在 `leader.c` 内把异步回调全部改成同步重入。

## 2. 当前适配阻塞项

以基线源码为准：

1. **libuv 的基础 eventfd**：事件循环本身会调用 `eventfd2`；即使删掉业务线程也还在。**DetSim 已实现 `eventfd`/`eventfd2`**（每 fd 64 位计数器、`EFD_NONBLOCK`/`EFD_CLOEXEC`/`EFD_SEMAPHORE`、poll/select/epoll 就绪、阻塞 pending I/O、快照序列化；见 `tests/eventfd`）。固定 libuv 1.48.0 的 timer 探针和 timer→`uv_async_send`→eventfd 探针已在 NP=1 DetSim 下通过；期间补齐了 libuv 启动时调用的 `uname`（固定虚拟 Linux x86-64 身份，见 `tests/uname`）。
2. **libuv 的 io_uring 探测**：调研机器上的 libuv 1.48.0 默认调用 `io_uring_setup`。首版 node/client 在 `main` 中固定 `UV_USE_IO_URING=0`，并已用完全静态的 libuv 1.48.0 验证；后续应把关闭 io_uring 固定到构建配置而不是只靠运行环境变量。
3. **线程与工作队列**：首版已绕过：`dqlite-detsim-node` 在主线程运行 `dqlite__run()`，Raft mock 用 libuv idle 队列承载 `apply`/`barrier`/`async_work`，gateway 不再调用 `uv_queue_work`；节点和客户端进程在稳定点都只有一个线程。`role_management` 和 `dqlite_server_*` 刷新线程不启用。
4. **Linux AIO/eventfd 的 raft 磁盘层**：首版不再编译/使用 `raft_uv` 或 raft writer，完全由 `detsim_raft_mock.c` 的内存状态和 FIFO 队列替换；不需要 Linux AIO。
5. **地址族**：dqlite 支持 IPv4 和 `@abstract` 抽象 Unix socket；DetSim 当前只支持 `AF_INET` 的 TCP/UDP。因此所有节点和客户端必须配置为显式 IPv4 `host:port`（首版 node/client 和 `transportDefaultConnect` 均只接受数值 IPv4）。
6. **启动边界与 fd 捕获**：DetSim 在启动 prelude 边界只接受单线程状态；此外 prelude 原生执行的 fd 不会被虚拟 FdManager/SockState 接管。首版静态二进制在进入 main 后、创建任何 fd 之前选择共同的 `mprotect` 边界（`startup_syscalls: [10, 10]`），之后所有 socket/eventfd/epoll 都由 DetSim 模拟。

## 3. 目标结构

```
一个 tracee 进程 = 一个 dqlite 节点 = 一个 OS 线程

客户端 tracee ──TCP──┐
                     ▼
 libuv loop（主线程） ── conn / gateway             (保留)
        │
        ├── leader.c / query / SQLite / VFS / FSM   (保留)
        │
        └── dqlite Raft core（保留）
                 │  raft_io 接口（v3）
                 ▼
        detsim_raft_io（内存日志 + FIFO 延迟工作队列）
                 │  发送/接收 Raft 消息
                 ▼
        detsim_numeric_transport（非阻塞 IPv4 TCP） ──TCP──> 其他节点 tracee
```

DetSim 负责在这些 tracee 之间调度、虚拟化 TCP 缓冲区、时间和随机性，并在系统调用边界保存全局状态。节点内部不再有额外的执行线程。

## 4. 工作包

> **首版实际落地位置（2026-12-21）：** 没有修改 `Makefile.am`；新增独立 `Makefile.detsim`，以 `-DDQLITE_DETSIM` 编译普通 dqlite 源文件，并用 `src/detsim/detsim_raft_mock.c` 替换 `src/raft/*` 与 `src/transport.c`。节点入口 `src/detsim/detsim_node_main.c`，客户端入口 `src/detsim/detsim_client_main.c`，测试脚本 `test/detsim/run.sh`。以下 WP0-WP6 保留为方案/后续路线；与首版实现不同的部分以 [`detsim-raft-mock.md`](detsim-raft-mock.md) 为准。

### WP0：运行时门槛（优先于改 dqlite）

**推荐方案：给 DetSim 增加 eventfd2 模型（已实现，2026-12-21）。**

事件循环会无条件使用它，而 eventfd 的语义比 Linux AIO 小得多。当前 DetSim 实现包含：

- 每 fd 64 位计数器；`read` 返回当前值并清零，空读 `-EAGAIN`，`EFD_SEMAPHORE` 每次返回 1；
- `write` 加值，溢出返回 `-EAGAIN`，值 `UINT64_MAX` 或长度非 8 返回 `-EINVAL`；
- `EPOLLIN`（计数非零）与 `EPOLLOUT`（计数未满）就绪，接入 poll/select/epoll 及阻塞 pending I/O 唤醒；
- 支持 `EFD_CLOEXEC`、`EFD_NONBLOCK`、`EFD_SEMAPHORE`；
- 计数器、semaphore 标志随虚拟文件系统状态快照保存/恢复；关闭时删除 descriptor 和计数器。

这属于 DetSim 平台适配，不是 dqlite 代码改动，已验证于 `DetSim/tests/eventfd` 以及固定 libuv 1.48.0 的两个最小探针：timer 探针打印 `ok` 并退出 0；`uv_async_t` + eventfd 探针打印 `UVASYNC_OK` 并退出 0。两者需要 `UV_USE_IO_URING=0`（后续应固定到构建配置）。

同时：

- 固定 libuv 版本和构建配置，关闭 io_uring 探测；尽量用构建选项而不是仅靠运行环境变量。
- 写一个最小探针：`uv_loop_init` + timer + TCP/pipe 事件，在 DetSim 下可阻塞、被唤醒、快照、恢复后继续。
- **门槛：该探针不通过，不进入 WP1。** 否则任何 dqlite 级适配结果都无法归因于 dqlite。

### WP1：独立构建目标与 DWARF 产物

在 `Makefile.am`/`configure.ac` 中新增单独的 `dqlite-detsim-node`（或同名 `noinst_PROGRAMS`）目标，不改变默认共享库目标：

- 静态链接：dqlite 源文件 + 随源码选择的 SQLite（`--enable-build-sqlite`，把固定版本 `sqlite3.c` 放到构建目录）+ 固定构建的静态 libuv。
- 建议先 `--disable-lz4 --disable-backtrace --with-static-deps`，减少无关运行时依赖。
- 编译：`-O0 -g3 -gdwarf-4 -fno-omit-frame-pointer -fno-pie`，链接 `-no-pie`；DetSim 运行时关闭 ASLR。
- 最终产物是一个 C 可执行文件，包含 DWARF 类型/变量信息，供 DetSim 表达式求值、断点和快照使用；不要 strip。
- 关闭会改变状态布局/执行时间的优化、sanitizer、coverage 和动态 plugin。

### WP2：把线程/事件循环入口改成可注入的单线程 runner

建议新增以下文件（名称可调整）：

- `src/detsim/detsim_node.c/.h`：节点创建、固定成员 bootstrap、事件循环驱动、停止。
- `src/detsim/detsim_raft_io.c/.h`：`struct raft_io` v3 的内存实现。
- `src/detsim/detsim_transport.c/.h`：数值 IPv4 Raft/内部连接适配。
- `src/detsim/detsim_main.c`：tracee 入口，解析少量启动参数，直接跑 loop。
- `src/detsim/detsim_observer.c/.h`：可选的只读状态摘要/检查接口（WP6）。

对 `src/server.c` 做最小接缝即可：

1. 把 `dqlite__init()` 目前硬编码的 `raftProxyInit`、`raft_uv_init` 改为可选择 backend；生产路径仍选择原实现，DetSim 路径选择新 `raft_io`/transport。
2. 把 `taskRun()`/`taskStart()` 中“运行 libuv loop”的部分拆成一个非 static 的内部 runner，由 `detsim_main` 在**当前主线程**调用；普通 `dqlite_node_start` 仍按原方式使用线程。
3. DetSim 路径不调用 `dqlite_server_*`，不创建刷新线程；`role_management=false`。
4. 若第一版保留 `uv_async_t`，它们现在可由 DetSim 的 eventfd2 驱动；若不需要 handover/stop，可直接不初始化，避免引入无意义分支。
5. 公共 `include/dqlite.h`、正常库 ABI 不变。新增内部头文件只在 `DQLITE_DETSIM` 构建下暴露。

**防止线程意外回归：** 在该构建目标的链接命令上加 `--wrap=uv_queue_work`、`--wrap=uv_getaddrinfo`、`--wrap=pthread_create`，包装函数直接 abort/报错。这样任何遗漏的线程路径在测试时就明确失败，而不是交给 DetSim 后以难懂的系统调用错误暴露。验收时同时在稳定点检查 tracee 的 `/proc/<pid>/task` 只有一个任务。

### WP3：单线程 `raft_io` 与异步工作队列

这是适配的核心，但不是 Raft 算法重写。

**实现接口：** dqlite 自带的 `struct raft_io`，当前 `src/raft/uv.c:743-761` 使用 version 3，包括 `load/start/bootstrap/recover/set_term/set_vote/append/truncate/send/snapshot_put/get/async_work/time/random/timer_start/timer_stop/close`。不需要实现原 `raft_uv` 的磁盘格式、AIO、writer 线程和 eventfd。

**行为要求：**

- `append`、`send`、`snapshot_put/get`、`async_work` 等请求必须异步完成：入队后返回，在后续 loop 迭代中调用回调。不能直接在调用者栈上调用 `req->cb`。
- 所有队列在单线程上按确定的 FIFO/loop 调度规则排空。回调可能在回调内再次提交工作，队列必须允许这种重入提交但不能递归执行到底。
- 建议把工作队列的排空点放在 libuv 的一次 poll 前后（例如 prepare/check 或自有 runner 的明确阶段），不要放在任意业务函数里；实现后用回归测试锁定回调顺序。
- `async_work` 同时承载 SQLite `exec_work`/`query_work`。它虽然叫 raft_io，实际上是 gateway 的“非阻塞作业”提交口，必须保留，不能因为删 Raft 持久化就一起删掉。
- 内存日志需维护 term/vote/log 元数据及追加/截断后的回调状态；第一版可以关闭 snapshot、compaction、成员变更。不要用“立即 commit 返回”的假接口替代；必须先保留真实的异步完成边界和 Raft 状态转移，才有一致性窗口可研究。
- `time`/`random`/timer 走 libuv 和 DetSim 可控的时钟/随机源；不要在适配器里调用宿主机 wall clock 或 `/dev/urandom` 绕过 DetSim。
- 节点间发送仍应通过真实 TCP 发到其他 tracee，使网络投递顺序成为 DetSim 可见的调度点。**不要把全部 Raft 消息改成进程内回调**，否则多节点退化为完全内存执行。

**第一版简化范围：** 单/三节点固定成员；不做动态成员、不安装快照、不做磁盘恢复、不做自动恢复、不做 leadership transfer。Raft 核心本身先不删，保证 leader/apply/commit 回调仍由真实状态机产生。

### WP4：数值 IPv4 传输与连接生命周期

- 所有 `address` 只允许 `a.b.c.d:port`（必要时允许显式 `0.0.0.0:port` 作为绑定地址），解析用 `inet_pton`，不使用 `uv_getaddrinfo`。
- 出站连接使用非阻塞 `uv_tcp_connect` 或直接非阻塞 connect + epoll；不能在主线程阻塞 connect，也不能丢给线程池。
- 保留 dqlite 现有“RAFT 连接与控制连接共用端口并通过 CONNECT 请求切换”的协议边界；只替换其中阻塞/线程依赖的实现。若现有 `transport.c` 难以直接复用，可在 `src/detsim/` 中实现同样线格式的替代 transport，不改变对端收到的协议消息。
- 服务器监听、accept、读写和关闭都走 libuv；DetSim 已支持 AF_INET TCP。
- 至少覆盖：连接建立、拒绝、对端关闭、半包请求、部分读、重连。当前 DetSim 没有有限发送缓冲/阻塞写模型，因此第一版不把 TCP 背压作为验收性质。

### WP5：DetSim 配置、启动与快照边界

在 `detsim/configs/` 中维护可直接运行的配置（实际路径按构建产物调整），至少：

- 单节点：先验证握手、只读查询、单节点写事务。
- 三节点：三个相同可执行文件作为三个 tracee，各自带不同的 node id、数据目录名和 IPv4 监听地址/端口；`Addr` 与每个节点的监听 IPv4 匹配。
- 所有节点在实验启动时处于确定状态：不依赖真实 DNS、真实磁盘持久化、随机选举；固定成员 bootstrap 可以在第一个稳定点之前完成，再以该点作 warm start。
- 时间/随机选择点：初版让 libuv 的时钟读数由 DetSim 统一推进；为确认随机性不绕过 DetSim，可在测试构建中把 election/backoff 随机源固定成可控选择或常量。不要把随机数写死在业务状态机里改变逻辑；只替换 adapter 的 entropy 来源。
- 快照应优先选在系统调用完成的稳定边界（如已读完整请求、已处理完一次 loop 回调并回到 epoll/poll 前），不要依赖业务函数中途。通过退出/恢复回归验证 libuv handle、定时器、连接队列和内存日志都在快照内。

DetSim 的 `exit_group` 是 blocked，实验节点应按常驻进程以快照/终止方式结束，不依赖正常 `dqlite_node_stop` 的清理路径；如果必须有停止边界，可在 runner 中提供测试专用的温和退出，不牵涉事务状态机。

### WP6：状态观察与检查（决定“增量”能否落地）

适配完成只证明能运行；要有验证价值，还必须能表达 dqlite 独有的事务/会话性质。分两层：

1. **黑盒可见结果**：记录/解析客户端 wire 响应。可以检查提交响应、错误码、行内容、下一个请求看到的数据、断连后重试行为。这对应真实客户端可观察语义，不需要改 dqlite。
2. **进程内状态摘要**：利用 DWARF 读取注册表/SQLite handle 的页状态，或添加只在 `DQLITE_DETSIM` 构建存在的只读观察函数，计算每个数据库的逻辑摘要（例如对已提交表的行集合做确定性哈希）。观察函数不得 begin/commit 写事务、不得改变读屏障或队列；最好只读已应用的内存结构。不要直接往正在测试的事务中注入普通 SQL 查询，因为那会改变 leader 队列和可见性。

优先写的性质：提交后所有副本最终具有对应逻辑状态；回滚不改变已提交状态；同一事务多页要么全有要么全无；已收到成功响应的写不会因后续断连/换主丢失；读不到未提交写；prepared statement 错误后连接仍可复用。不要在第一步就试图验证 Raft 选举定理。

## 5. 构建与适配顺序

1. **WP0 探针通过**（eventfd+libuv 单线程快照恢复）。
2. 固定 fork 的 commit，建立 `dqlite-detsim-node` 可执行文件和编译选项；先只跑 `dqlite__init` 到稳定边界但不建节点，确认所有依赖映射和符号可用。
3. 接单线程 runner + 不启动 role management；用一个节点监听 IPv4，跑只读协议和 SELECT。
4. 接 `detsim_raft_io` + 三节点固定成员；跑单事务提交、回滚、副本应用和快照/恢复。
5. 加线程/系统调用回归门禁：稳定点仅一个线程；无 `io_uring_*`、Linux AIO、`uv_queue_work`、`uv_getaddrinfo` 调用；无宿主时钟/随机泄漏。
6. 写 check 插件、choose 插件和 warm start 配置；先跑一条确定性事务轨迹，再证明至少一个可控二分（例如两个客户端请求的先后、取消与提交响应的先后）能形成两条不同路径且检查有效。
7. 最后才按研究需要透出更多控制面或保留更多 Raft 行为；不要提前扩大适配面。

## 6. 验收门与停止条件

- **G0**：libuv 最小程序在 DetSim 中可运行、被事件唤醒、快照后可继续；这是运行时能力的唯一来源。
- **G1**：`dqlite-detsim-node` 在 tracee 主线程启动，无额外线程；经 TCP 完成握手和只读查询；快照/恢复同一状态可重复执行。
- **G2**：三节点固定成员上，真实 leader/gateway/VFS/FSM 完成一次写事务；提交后所有副本应用；回滚不可见；`applylog/commit` 窗口不是被同步假返回替代的。
- **G3**：能够写出至少一个 SQL/事务级检查，并探索至少一个外部事件次序的分支；同一路径重放稳定。
- 任一 G0/G1 失败先修适配/平台，不改业务状态机绕过；若必须删除 leader/gateway/VFS/FSM 的真实实现才能运行，则停止投入，因为那已失去相对既有 Raft 样例的增量。

## 7. canonical/raft 是否可复用这轮适配工作

**结论：有条件地便宜，但不是“dqlite 跑通后 canonical/raft 自动可跑”，更不是零成本。**

事实基线：

- `canonical/raft` 仓库的 `main` 当前是 `c17fecbd4841f302b648fee26139ed29efbb2717`（2024-03-04），并已归档；README 明确写着项目不再独立维护，Raft 源码已并入 dqlite 作为内部实现，最后独立版本是 v0.18.1，并指向维护分支 `cowsql/raft`。
- dqlite 固定版本的 `src/raft/` 是它的后继分支，但不是同一份代码。当前独立仓有 89 个 `src/` 文件，dqlite 有 83 个；只有 1 个文件逐字节相同，双方各有独有文件和大量修改（如 dqlite 的 `raft_io` 是 version 3，新增 `timer_start/timer_stop`；canonical/raft 是 version 2，没有这两个方法，也没有 `uv_timer.c`）。
- **结构上确实共享边界**：canonical/raft 的核心（`src/raft.c` 等）只依赖 `include/raft.h` 和 C 库，不 `#include <uv.h>`；libuv、Linux AIO、eventfd、工作队列、DNS 都在可替换的 stock `src/uv*.c`/`src/syscall.c` 适配层。它没有要求核心必须使用 libuv。
- 但如果直接使用 canonical/raft 的 stock backend，它和 dqlite 的 stock backend 有同一组问题：`uv_queue_work`、`uv_getaddrinfo`、raft writer 的 eventfd、Linux AIO、`io_setup` 等。dqlite 的成功适配如果按本方案是通过**绕过 `raft_uv`** 实现的，那么 canonical/raft 的 `uv_*` 层并未因此被适配。

复用矩阵：

| dqlite 适配成果 | 对 canonical/raft 的可复用性 |
|---|---|
| DetSim eventfd2 支持、libuv 关闭 io_uring、单线程事件循环 | **高**：两者共享 libuv 运行时，这是最大块共性 |
| “无 uv_queue_work / getaddrinfo / pthread”门禁与非阻塞数值 IPv4 连接做法 | **高**：设计与代码模式可复制 |
| dqlite 的 `raft_io` v3 内存实现 | **不能直接链接**：canonical/raft 的 v2 ABI 和状态机接口不同，需要移植到 v2 的函数表及调用约定 |
| dqlite 的 gateway/leader/VFS/FSM 适配 | canonical/raft 没有这些层，无用也无害 |
| 若 dqlite 方案改为保留 stock `raft_uv`，并在 DetSim 完整模拟 Linux AIO/线程池 | 才可能让 canonical/raft 的 stock backend 近乎原样运行；但这比本方案大得多，也偏离“适当裁剪” |

因此：

1. **按本方案做到 G2 后，canonical/raft 的增量成本主要是写/移植一个 v2 的内存 `raft_io`、数值 IPv4 transport、构建和最小启动驱动。** 这是有界、局部的适配工作，远小于适配整个 dqlite，但仍需要单独实现和验证，不能把 dqlite 的 v3 适配器直接拿来。其核心无 libuv、I/O 可插拔，使这件事相对容易。
2. **如果只做 dqlite 的业务层适配而没有形成可复用的 eventfd/libuv 运行时方案，则 canonical/raft 不会跟着变可行。** 共享“依赖 libuv”本身不代表共享适配；关键是 DetSim 对 eventfd、io_uring 和线程工作的支持。
3. **不建议为此优先适配 canonical/raft 独立仓。** 它已停止独立维护且与 dqlite 内嵌实现分叉；如果目标是“另一个 Raft 实现”，先确认研究价值是否值得维护独立补丁。如果只是想把现有 dqlite 的 Raft 替换为标准实现，没必要——dqlite 已经内嵌了其后继代码。若需要活跃的上游 Raft，应评估 `cowsql/raft`，并把同样的 `raft_io`/libuv 适配分析按它的实际版本重做。

## 8. 风险清单

- **eventfd 支持不完整**：只建模读写但漏掉 epoll 撤销就绪/快照恢复，会造成伪阻塞或恢复后乱唤醒；WP0 探针要覆盖这些状态。
- **异步重入顺序未保持**：同步执行 `async_work` 可能让 gateway/leader 状态机出现原生版本不会出现的栈重入。先用“延迟到下一 loop 迭代”的队列，不直接回调。
- **把 Raft 裁得过头**：若删到只剩立即返回成功，dqlite 的提交窗口、重试、换主和副本应用路径消失，剩下的只像普通本地 SQLite 包装，增量有限。第一版保留 Raft 核心和跨 tracee 网络。
- **SQLite 状态 oracle 成本被低估**：内存/WAL/页状态指针图复杂，先做黑盒协议结果检查，再逐步增加逻辑摘要；不要把检查器写成第二套 SQLite 实现。
- **状态空间和快照成本**：小数据库、禁用大缓存/压缩、少量表和行；先测单状态大小和快照吞吐，再决定是否扩大表结构。
- **canonical/raft 分叉和维护风险**：不要假设可把 dqlite 补丁 `git format-patch` 后直接打到 canonical/raft；先做 API diff 和可编译的最小 adapter。
