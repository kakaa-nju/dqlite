# 通过 DetSim syscall / choose 注入多 server 消息故障（方案草案）

前提：DetSim 是通用执行/故障注入系统，错误注入必须留在 DetSim 的
syscall/choose/网络模拟层。不得在 dqlite 的 mini-Raft mock 中加入
`DQLITE_DETSIM_INJECT` 之类的应用层消息调度，也不得依赖 Raft 消息类型来决定故障。

## 1. 先区分两类故障

### A. Syscall 结果故障（POSIX 合法，直接可由 ChooseFunc 表达）

DetSim 的 `emu_choose_result()` 允许 `choose_<syscall>` 替换整个 syscall 结果：
`choose_out.rval`、输出缓冲区（`args/len`）都可以由插件给出。当前已支持
`read`、`write`、`writev`、`sendto`、`connect`、`accept/accept4`、`close`、
`epoll_wait`、`gettimeofday/getrandom/clock_gettime` 等 syscall 的 choice
（见 `DetSim/src/subsys/net/emu.cpp` 的 `emu_syscall_choice_supported`）。

可用的通用故障：

- `read`：`-EIO`、`-ECONNRESET`、`0`(EOF)、短读、`-EAGAIN`、`-EINTR`；
- `write/writev/sendto`：`-EIO`、`-EPIPE`、`-ECONNRESET`、短写、`-EAGAIN`、`-EINTR`；
- `connect`：`-ECONNREFUSED`、`-ETIMEDOUT`、`-ENETUNREACH`；
- `close`：成功/错误；
- `epoll_wait`：虚拟时间超时/被事件唤醒；
- `gettimeofday/clock_gettime`：虚拟时间跳变，触发目标内部 timer；
- `getrandom`：不同随机字节（已经用于启动分支）。

这些故障完全通过 `ChoosePoint` + `choose.c` 注入，不修改 dqlite。

### B. 网络模拟层故障（通用地修改 DetSim 的 SockState 行为）

DetSim 的 TCP/UDP 数据实际缓存在 `DetSim/src/subsys/net/sockstate.cpp` 的
`SockState` 中；`do_send`/`do_recv`/`do_sendto`/`do_recvfrom` 是通用网络
边界。可以在这一层添加通用故障策略，而不是在 dqlite 的 Raft mock 中：

```text
DetSim choose/syscall
        ↓
SockState 通用队列/链路策略
        ↓
guest 看到的 read/write/connect/epoll 行为
```

可通用支持的故障：

- 延迟：数据段带 `release_at = virtual_now + delay_ticks`，虚拟时间未到前
  不进入 peer 的接收队列；
- 丢包/断连：TCP 连接通过 `-ECONNRESET`/EOF/超时或 `connect` 失败表现；
- 短写/部分帧：syscall `write` 返回短计数，或底层队列只接受部分字节；
- UDP 消息 duplication/reorder：在 `do_sendto/do_recvfrom` 的 datagram 队列
  上可真正做副本/重排（UDP 语义允许）；
- 连接关闭/重连：由目标进程走通用 `close/connect/read/write` syscall。

关键约束：**dqlite 的 Raft 使用 TCP 字节流**，因此“在连接不坏的情况下
只丢一条 Raft Append / 重复一条 ACK / 交换两条消息顺序”不是通用 TCP
syscall 语义。TCP 的丢包应表现为重传延迟或连接超时/重置；重复和乱序由
TCP 层吸收，不应在应用层以字节重复/乱序来模拟。若要在 TCP 上测试
逻辑消息的重复/乱序，那是应用/代理层故障，不符合 DetSim 通用性约束，
应排除在当前方案之外。

## 2. 如何在 DetSim 中定位 Raft 连接而不依赖 dqlite 类型

不读取 Raft frame，也不识别 `MSG_APPEND`/`MSG_ACK`。使用通用选择器：

- `choose_in.node`：tracee/进程编号；
- `args[0]`：socket fd（DetSim fixed layout 下稳定）；
- 网络层按 `(src_addr, dst_addr, dst_port)` 匹配（SockState 有 peer 地址）；
- 或按该 fd 上的 **第 N 次 read/write** / 字节偏移 / 虚拟时间。

例如配置一个通用 `choose.c` profile：

```text
node=0, fd=14, write ordinal=3 -> -EIO
node=0, fd=14, read ordinal=2  -> 返回 0 (EOF)
node=1, fd=12, write ordinal=1 -> 短写 8 字节
```

这些规则只知道文件描述符/进程/序号，不依赖 dqlite 消息格式；同一个插件
可用于任何使用 TCP 的程序。

## 3. 推荐的两阶段实现

### 阶段 1：syscall choice 故障（最小改动）

1. 在 `DetSimAgent` 的 `choose.c` 增加通用 `choose_write`、`choose_writev`、
   `choose_sendto`、`choose_read`、`choose_connect`、`choose_close` 等 handler；
2. 故障策略来自通用选择器（node/fd/syscall 序号/参数），不是 dqlite 特定开关；
3. `ChoosePoint` 打开对应 syscall 的 choices；BFS 枚举不同 syscall 结果；
4. 先用固定 node/fd 编号观察：
   - Raft 连接建立/重连；
   - 部分帧写入后断连；
   - read EIO/EOF 后 leader/follower 的 pending 请求和重连；
   - connect refused/timeout 后重试；
   - 虚拟时间前进触发目标内部 timer。

### 阶段 2：SockState 通用链路故障（需要扩展 DetSim，但不依赖目标）

1. 给 `SockState`/socket 增加通用的链路策略：虚拟时间延迟、丢包/重置、
   UDP datagram duplication/reorder；
2. 策略由 DetSim 配置或 choose point 选择，不识别目标应用协议；
3. TCP 只建模 TCP 一致的故障（延迟、重传失败/超时、连接重置/EOF）；
4. 对 dqlite 多 server，这会自然表现为：
   - Append/ACK 延迟；
   - leader 等待 ack 时的 pending/超时；
   - 连接断开后重新连接、重发未确认条目；
   - transfer 期间断连/超时和客户端重连。

## 4. 目标侧需要配合的地方

保留目标行为，不把故障注入写进目标：

- 为了观察“消息丢失/无 ACK”，目标自身应有 heartbeat/retry/timeout 逻辑；
- 当前静态 leader 原型没有自动 election；可先用 connection reset/断连或
  显式 transfer 触发切换；
- 目标对 `write` 短写、`read` EIO/EOF、连接拒绝的处理必须走真实 dqlite/libuv
  逻辑，注入层不介入。

## 5. Oracle 预期

现有 22 条 oracle 继续使用；重点是：
- `fsm_apply_error`、`follower_apply_uncommitted`、`duplicate_apply`；
- `raft_append_gap`、`raft_term_regression`、`raft_log_conflict`、`raft_leader_conflict`；
- `failed_exec_txn_write`、`close_shm_lock`、`null_wire_type`、`query_partial_error`；
- 目标挂起/永远 pending 也应由超时/重连逻辑最终转为错误或完成，而不能无限阻塞。

## 6. 结论

之前的 mini-Raft `outbox`/`DQLITE_DETSIM_INJECT` 方案不采用。新的原则是：

> **故障只通过 DetSim 已有的 syscall choice（以及通用 SockState 网络模拟）
> 注入；不识别、不修改、不调度 dqlite 的 Raft 消息内容。**

这样保持 DetSim 的通用性，同时可以用同一套机制测试任意 TCP 程序的
连接断开、短写、EIO/EOF、超时、延迟和重连行为。
