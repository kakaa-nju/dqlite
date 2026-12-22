# DetSim 多 server 消息注入方案（草案）

目标：在**不实现完整 Raft 正确性**的前提下，让 DetSim 能稳定探索 leader/follower 之间的进程间消息故障，并复用现有 oracle。

## 1. 注入点放在 mini-Raft transport 边界

只包裹 `detsim_raft_mock.c` 的发送/接收路径，不修改 dqlite gateway/leader/fsm/vfs：

```text
leader raft_apply/raft_barrier
        │
        ▼
mock_send_append() ──► [inject: drop/delay/dup/disconnect] ──► uv_write(TCP)
                                                             │
follower mock_handle_append() ◄── uv_read ◄──────────────────┘
        │
        ▼
mock_send_ack() ───► [inject] ──► uv_write(TCP) ──► leader
```

可注入的消息类型：

- `MSG_APPEND`：leader → follower 的日志/页面帧；
- `MSG_ACK`：follower → leader 的确认；
- `MSG_TRANSFER`：leader → 目标 follower 的简化 leadership transfer；
- 未来可加入 leader heartbeat（当前静态 leader 没有周期心跳）。

每条逻辑消息分配确定性的元数据：

```text
(sender_id, receiver_id, seq, msg_type, raft_index, payload_len)
```

故障策略按这些字段或按 ordinal 绑定，而不是依赖 wall clock/随机数，保证同一 trace 可重放。

## 2. 第一层：配置驱动的确定性故障 profile

先不改 DetSim 内核，在 mini-Raft 中加入单线程、无锁的 `outbox` 和一个 one-shot `uv_timer_t`：

- DROP：不调用 `uv_write`，消息直接丢弃；leader 等待 ACK 或重发时产生 pending request；
- DELAY：消息进入 `outbox`，记录 `release_at = now + delay_ticks`；由同一个 timer 在到期时按 seq 顺序释放；
- DUPLICATE：同一 frame 发送两次（receiver 按 index/term 去重）；
- REORDER：对相邻消息延迟前者，使后者先到达；
- DISCONNECT：关闭对应 peer 连接（复用现有断连/重连路径），或配合现有 `choose_read` 返回 `-EIO`；
- 可选：`PARTIAL_WRITE` 只写部分字节后断开，用于验证消息 framing/reconnect。

为了不增加搜索空间，第一版可以只支持环境变量 fault profile：

```text
DQLITE_DETSIM_INJECT="append:2:drop;ack:1:delay=20;transfer:1:drop"
```

该模式的优点是实现快、可重现、可直接按 profile 跑多组对照实验；缺点是故障组合由外部 profile 枚举，不是 DetSim BFS 自动探索。

建议先覆盖路径：

1. drop `APPEND`；
2. drop `ACK`；
3. delay/reorder `APPEND` 与 `ACK`；
4. duplicate `APPEND`；
5. disconnect before/after `uv_write`；
6. drop `TRANSFER` 或在 transfer 期间 disconnect。

## 3. 第二层：接入 DetSim choice point，由 BFS 自动枚举故障

在层 1 的 outbox 之上增加可分支的决策接口，让每个发送事件产生 N 个 DetSim choice：

```text
send event -> enumerate:
  0: deliver
  1: drop
  2: delay(d)
  3: duplicate
  4: disconnect
  ...
```

实现方式：

- 复用 DetSim 已支持的 `write` choice point：在 `choose.c` 增加 `choose_write()`；对 mini-Raft 的发送调用产生 `deliver/drop/short-write/EIO` 等结果；
- 或者在 DetSim 增加一个专用的“网络消息注入”choice 回调/伪 syscall，由 `DetSimAgent` 的 `ChoosePoint` 驱动；
- 对 delay/reorder 使用固定虚拟 tick 集合（例如 0/1/10 ticks），由当前 virtual clock 推进，避免引入真实时间不确定性；
- `choose.c` 需要能区分目标 fd/节点/消息类型，避免干扰 dqlite client 连接中的普通 `write`；建议给 Raft peer fd 打标签或在节点内使用固定决策 fd，仅对标记 fd 枚举故障。

这样 BFS 分支的就是“消息故障语义”，而不是把同一故障通过不同字节内容重复枚举。为控制状态空间，应限制：

- 每个 phase 只打开 1–2 类故障；
- 对同一消息最多注入一次；
- delay 上限和 pending outbox 长度有界；
- 对 client 的 SQL 重试仍使用确定性逻辑，不作为无界循环。

## 4. 需要的 oracle 补充

在已有 22 条属性上，消息注入还应验证：

- 没有 committed entry 丢失；
- 客户端成功响应只能发生在多数派提交之后；
- 同一 index 不会 apply 两次（已有 `duplicate_apply`）；
- follower 不 apply 未 committed entry（已有 `follower_apply_uncommitted`）；
- term 回退/同 term 双 leader/append gap/log conflict（已有 `raft_*` witness）；
- transfer 失败或延迟时，旧 leader 的 pending request 最终以错误结束，客户端可以重新发现并重连；
- 断连重连后，leader 能补发未确认 entries，follower 的 `last_applied` 不超过 `commit_index`；
- message drop/delay/duplicate 不应导致 SQLite FSM apply error（已有 `fsm_apply_error`）。

## 5. 估算

- 层 1（配置 profile + outbox + drop/delay/dup/disconnect + 基本单测/smoke）：约 1–2 天；
- 层 2（DetSim choice point + `choose_write`/专用注入 hook + hunt 接入）：约 2–4 天；
- 故障组合调度、oracle 补强和多 seed/多 profile 验证：约 3–5 天；

总计约 1 周可得到可重复、可由 BFS 枚举的多 server 消息故障实验；不包含真实磁盘/持久化/完整 Raft 正确性。
