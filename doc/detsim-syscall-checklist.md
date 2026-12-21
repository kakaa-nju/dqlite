# dqlite→DetSim 系统调用适配清单

基线：dqlite `5b3874a`。分析日期：2026-12-17。

## 1. 证据来源

用 `DetSim-agent` 的 `dynamic` 工具（ptrace、默认清空 vDSO）在临时构建的 dqlite 测试二进制上采样：

- 构建：dqlite 静态链接、SQLite 3.45.1、libuv 1.48.0，`-O1 -g3 -gdwarf-4`。
- 单元/应用层路径：`replication/{exec,barriers,checkpoint,leaderToFollowerBusy}`、`VfsIntegration/{wal,checkpoint,sqlite}`、若干 `vfs_extra/*`。共约 10,140 次 syscall、35 种 distinct syscall。
- 服务/网络路径：`integration-test` 的 `client/exec`、`client/querySql`、`cluster/restart`、`node/startInet`、`node/stopInflightWrites`、`node/networkLatency`、`stress/read_write`。在 240 s 超时、trace 达 2,000,000 事件时被截断；已足以看到网络、线程、AIO、文件布局等类型，但**不是完整覆盖**。
- 原始报告保存在工作区 `dqlite-syscall-evidence/`（dynamic-unit.*、dynamic-integration.*）。dynamic 工具没有把这些测试命令识别成 subject 进程时，报告会明确标注直方图是全体 trace 进程；这两次就是这种情况。没有观察到某 syscall 只说明“这些命令未覆盖”，不代表 dqlite 永远不会调用它。

关键证据样本（均出现在 dynamic 报告或源码中）：

- dqlite 的 VFS 使用 `memfd_create("dqlite-shm", MFD_CLOEXEC)`（`src/vfs.c:306`），随后对 fd `ftruncate`、`pwrite`、`mmap(MAP_PRIVATE/MAP_SHARED, ...)`、`mremap(..., MREMAP_MAYMOVE|MREMAP_FIXED, ...)`、`munmap`（`src/vfs.c:1708-2172`、`:2857-2861`）。
- 服务路径出现 `statx`、`mkdir`、`rmdir`、`flock`、`fallocate`、`fadvise64`、`pwritev`、`pwrite64`、`pread64`，以及 libuv 的 `epoll_*`、`poll`、`socket*`、`clone3`、`futex`、`eventfd2`、`io_uring_*`。
- Raft/uv 路径出现 Linux AIO：`io_setup`、`io_submit`、`io_getevents`、`io_destroy`；uv 后端还有工作队列、`uv_getaddrinfo`，以及 raft writer 自己创建的 eventfd。

## 2. 分类与当前处理

### A. DetSim 已有支持，无需新增

系统调用/族：`read`、`write`、`openat`、`close`、`lseek`、`stat`/`fstat`/`lstat`/`newfstatat`、`accessat`、`getdents64`、`unlink`/`unlinkat`、`rename*`、`ftruncate`、`fcntl`（当前子集）、`ioctl`（当前子集）、`fsync`、`fdatasync`、`getcwd`/`chdir`、`pipe2`、`mmap`/`munmap`/`mprotect`/`madvise`（当前私有匿名/虚拟文件 private 子集）、`brk`、`poll`、`epoll_create1`/`epoll_ctl`/`epoll_pwait`、`socket`/`bind`/`listen`/`accept4`/`connect`/`getsockname`/`getsockopt`/`setsockopt`（当前 AF_INET TCP/UDP 子集）、`getrandom`、`clock_gettime`、`clock_getres`、`gettimeofday`、`nanosleep` 等、`getpid`/`gettid`/`getuid`/`geteuid`/`prlimit64`、`rt_sigaction`/`rt_sigprocmask`、`set_robust_list`/`set_tid_address`/`rseq`。

其中部分属于“有基础实现但仍有适配限制”：`fcntl` 未覆盖全部 seals/租约；`epoll_pwait` 非空 sigmask 不支持，嵌套 epoll 不支持；`mmap` 只支持 private 映射。

### B. 本次新增实现（DetSim 环境层）

| syscall | DetSim 实现 | 状态 |
|---|---|---|
| `statx` | 由虚拟 `stat` 转换基本字段，支持 `AT_SYMLINK_NOFOLLOW`、`AT_EMPTY_PATH` | 已实现，fixture 覆盖目录查询 |
| `mkdir` / `mkdirat` / `rmdir` | VFS 目录创建/空目录删除，使用现有命名空间解析和 metadata | 已实现，fixture 覆盖 mkdir/rmdir；mkdirat 走同一实现 |
| `fallocate` | 支持 mode=0 扩展/保留逻辑大小；KEEP_SIZE；其他 hole/collapse/zero-range 返回 `EOPNOTSUPP` | 已实现，fixture 覆盖 mode 0 |
| `fadvise64` | 校验 fd/参数后作为缓存建议 no-op | 已实现，fixture 覆盖 |
| `flock` | 校验 fd/operation，单 tracee 独立 VFS 下按单 owner advisory lock 成功返回；不建模跨进程锁等待 | 已实现，fixture 覆盖 EX/UN 基本路径 |
| `pread64` / `pwrite64` | 虚拟文件偏移读写，不改变 fd 当前 offset；保留 `O_APPEND` 对 pwrite 的 Linux 兼容行为 | 已实现，fixture 覆盖 offset/内容 |
| `pwritev` | 从 guest iovec 暂存后按显式 offset 写入虚拟文件，不改变 offset | 已实现，fixture 覆盖多 iovec |
| `memfd_create` | 创建不可命名的匿名虚拟 regular file；支持读写、`ftruncate`、`fstat`，关闭最后一个引用时清理隐藏 inode | **基础实现**；不支持 seals/共享映射，见 §3 |
| `mremap` | 仅放行私有匿名映射的搬迁/扩缩（含 `MREMAP_FIXED` 目标检查），由 guest kernel 完成映射变化 | 已实现，fixture 覆盖 MAYMOVE 扩页 |
| `eventfd` / `eventfd2` | 每 fd 64 位计数器；`EFD_NONBLOCK`、`EFD_CLOEXEC`、`EFD_SEMAPHORE`；溢出/空读 `EAGAIN`；poll/select/epoll 可读可写就绪；阻塞读写进入 pending I/O；关闭与快照序列化 | 已实现，fixture 覆盖基础读写、semaphore、溢出、poll/select/epoll 与关闭 |
| `uname` | 返回固定虚拟 Linux x86-64 身份：`Linux` / `detsim` / `6.8.0-detsim` / `#1 SMP PREEMPT_DYNAMIC` / `x86_64` / `(none)`；错误指针返回 `EFAULT` | 已实现，fixture 与 libuv 最小探针覆盖 |

本次 fixture：[`tests/fs_ext/fs_ext.c`](../../../DetSim-agent/DetSim/tests/fs_ext/fs_ext.c)、[`tests/eventfd/eventfd.c`](../../../DetSim-agent/DetSim/tests/eventfd/eventfd.c) 和 [`tests/uname/uname.c`](../../../DetSim-agent/DetSim/tests/uname/uname.c)，在 NP=1 的 DetSim 下分别输出 `FSEXT_OK`、`EVENTFD_OK`、`UNAME_OK`。`fs_ext` 覆盖 `mkdir`、`statx`、`openat`、`fallocate`、`pwrite64`、`pread64`、`pwritev`、`fadvise64`、`flock`、`memfd_create`、`ftruncate`、`mremap`、`munmap`、`rmdir`、`unlink`；`eventfd` 覆盖 eventfd2/legacy eventfd、读写/异常、semaphore、溢出、poll/select/epoll、fcntl 标志、关闭和错误路径。

### C. 不通过“补 syscall”解决，而由 dqlite 适配层裁剪/替换

| 项 | dynamic 中出现的形态 | 处理决定 |
|---|---|---|
| 线程/调度 | `clone3`、`futex`、pthread 条件变量 | 单线程 runner；不启用 dqlite 的线程池/角色管理；DetSim 已有线程支持不是本阶段路径 |
| libuv 工作队列与 DNS | `uv_queue_work`、`uv_getaddrinfo`、`pthread_create` | 用单线程延迟队列和非阻塞数值 IPv4 transport 替换；不是 syscall 清单的新增项 |
| Linux AIO | `io_setup`、`io_submit`、`io_getevents`、`io_destroy` | 用内存 `raft_io` 替换 `raft_uv` 磁盘后端；不在 DetSim 模拟 Linux AIO |
| `io_uring` | `io_uring_setup`、`io_uring_enter` | 固定 libuv 构建关闭 io_uring；DetSim 不实现 io_uring |
| `dup`/`dup2` | 主要来自 munit 测试框架对 stderr 的捕获；dqlite `src/` 没有直接调用 | 当前不实现；若要让 munit 测试框架整体跑在 DetSim 中，再单独设计共享 open-file-description 的 dup 语义 |
| `execve`/`exit_group` | 测试启动器/进程退出 | DetSim 以配置的 tracee/prelude 启动，`exit_group` 按设计阻塞；dqlite 实验节点不依赖正常退出路径 |

### D. 仍未解决且会影响“原样运行 dqlite”的硬阻塞

1. **共享文件映射（适配路径已绕过）**：原 dqlite VFS 的 WAL-index 使用 `memfd_create` + `mmap(..., MAP_SHARED, fd, ...)` + `mremap(..., MREMAP_FIXED, ...)` 做 SQLite 连接的 shadow/publish/rollback；DetSim 当前只捕获/恢复 private mappings，`mmap` 也拒绝 `MAP_SHARED` 文件映射。
   - `DQLITE_DETSIM` 构建的 `src/vfs.c` 已改为堆内存 WAL-index 后端：每数据库一块共享 backing，每连接一块地址稳定的私有 shadow；publish/rollback 用内存拷贝实现，保持 SQLite 缓存的 `xShmMap` 指针不变。首版真实节点已经用该后端在 DetSim 中完成建表、插入和查询。
   - 正常（非 `DQLITE_DETSIM`）构建仍保留原 `memfd`+`mmap` VFS，因此 DetSim 的 `MAP_SHARED` 文件映射限制仍是普通 dqlite 路径的能力边界，但不是首版适配路径的阻塞。
2. **`mremap` 仅限匿名私有映射**：上述 VFS 对 file/shared 映射的 `mremap` 仍不支持；适配 VFS 已不再调用 file-backed `mremap`。
3. **PV 与内存模型限制**：DetSim 的虚拟内存快照只允许私有映射；适配 VFS 的共享索引由单线程内存拷贝维护，不模拟多线程竞争。首版尚未验证快照恢复后继续事务/多客户端场景，这是下一步验证目标。
4. `dup`/`dup2`、`statx` 的更完整 flags、`fallocate` 高级模式、真正跨进程 `flock` 等待等仍是能力边界；若后续测试触发再扩展。`eventfd2` 已实现，不再是前置阻塞。

## 3. 验证记录

- DetSim 编译：`make NP=1 -j4` 成功。
- 新增 fixture：`tests/fs_ext/fs_ext.c`、`tests/eventfd/eventfd.c`、`tests/uname/uname.c` 及各自 JSON/Makefile。
- 运行：NP=1 tracer 下 `fs_ext` 输出 `FSEXT_OK`；`eventfd` 输出 `EVENTFD_OK`；`uname` 输出 `UNAME_OK`，无 `DetSim state/execution error`/assertion。
- 完整 `tests/run_all.sh` 回归通过（包括 `tests/eventfd`、`tests/uname`；3 dedicated suites + 40 generic cases，0 failures）。
- libuv 1.48.0 静态最小探针：`uv_loop_init`+timer 输出 `ok` 并以 0 退出；带 `uv_async_t` 的 timer→`uv_async_send`→eventfd 回调探针输出 `UVASYNC_OK`。两者在 NP=1 DetSim 下运行，并关闭 libuv io_uring（`UV_USE_IO_URING=0`）。
- **dqlite 首版适配已实际在 DetSim 中运行**：`sut/dqlite/test/detsim/run.sh` 使用 NP=2 DetSim 和两个 tracee（单线程 mock 节点 + 真实 wire protocol 客户端），`startup_syscalls: [10, 10]`（mprotect，进入 main 后创建 fd 前）。客户端完成握手、`OPEN`、`CREATE TABLE`、两条 `INSERT`、`SELECT`，输出 `row 1 hello`、`row 2 world`、`DQLITE_DETSIM_OK` 并以 status 0 退出；无 `DetSim state/execution error`。详见 `doc/detsim-raft-mock.md`。
- 该运行路径不依赖 `MAP_SHARED` VFS（改用堆 shadow）、Linux AIO、io_uring 或 raft 线程；`UV_USE_IO_URING=0` 在 node/client 入口固定。`test/detsim/run_cases.sh` 进一步通过：prepared statement（`PREPARED_OK`）、行流分片（3 batches/300 rows，`STREAM_OK`）、NP=3 两客户端并发写入且彼此看到 `count=6 sum=21`（`MULTI_A_OK`/`MULTI_B_OK`）、以及 NP=2 `load --adopt` 快照恢复后继续提交/查询（`SNAP_PHASE2_OK`）。尚未验证多节点 Raft、munit 集成测试整体在 DetSim 中运行、断连/故障恢复和慢读背压；dynamic 的 2M event 结果仍只是 host 测试采样，不是 DetSim 模拟执行结果。

## 4. 下一步建议

1. 做 DetSim 快照恢复后继续事务的回归（先覆盖单节点已提交读、回滚、断连重试），再验证多客户端串行/交错请求。
2. 用 dynamic 工具的同一组命令在最终 fixture/runner 上复跑，确认系统调用直方图中只剩已支持项，且无额外线程/AIO/共享 VMA。
3. 若后续需要多节点共识，再把 `src/detsim/detsim_raft_mock.c` 换回真实 Raft core + 单线程 raft_io/transport；当前首版明确只做单节点 mock。
