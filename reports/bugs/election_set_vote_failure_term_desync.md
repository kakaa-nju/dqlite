# Bug Report: `electionStart` / `convertToCandidate` Leave Memory Term & Vote Desynced From Disk When `set_vote` Fails After `set_term`

- **Status**: Confirmed on unmodified upstream dqlite (`5b3874a`, v1.18.8 + #932; single-voter path introduced in `ab62a0d` / #928)
- **Severity**: Low / Hardening (internal memory-vs-disk invariant violation under transient disk fault; upstream callers stop the node on error)
- **Component**: `src/raft/election.c` (`electionStart`), `src/raft/convert.c` (`convertToCandidate`)
- **Affected Lines**:
  - `src/raft/election.c:141-159`
  - `src/raft/convert.c:191-206`
- **Standalone Native Reproducer**: `test/detsim/repro_election_set_vote_desync.c` (zero DetSim dependency)

## Summary

Both `electionStart()` (multi-voter election) and `convertToCandidate()` (single-voter self-election added in commit `ab62a0d` / #928) persist `term = r->current_term + 1` via `r->io->set_term(r->io, term)` and then persist `voted_for = r->id` via `r->io->set_vote(r->io, r->id)`, **only updating the in-memory fields `r->current_term` and `r->voted_for` after both calls succeed**.

If `set_term(term)` succeeds (durably persisting `(term, voted_for=0)` on disk) and `set_vote(r->id)` fails with `RAFT_IOERR` or `RAFT_NOSPACE`:

1. On disk: `current_term == T`, `voted_for == 0`.
2. In memory: `r->current_term == T - 1`, `r->voted_for == old_vote_from_term_(T-1)`.
3. On the **single-voter path** (`convertToCandidate()` at `src/raft/convert.c:191-206`), calling `convertToCandidate()` directly leaves the node in `RAFT_FOLLOWER` using stale term `T - 1` (e.g., replying `term = T - 1` to `RequestVote(term = T - 1)` even though term `T` was already durably persisted). In real runtime operation, all callers of `convertToCandidate()` / `electionStart()` stop the node on error (`convertToUnavailable()` on tick / `TimeoutNow` / vote-result paths, or returning an error from `raft_start()`), so this does not produce externally observable stale-term RPC replies in normal operation — the practical impact is internal memory-vs-disk state divergence / hardening. On the **multi-voter pre-vote path** (`recvRequestVoteResult()` at `src/raft/recv_request_vote_result.c:125-131` → `electionStart()` → `recvCb()` at `src/raft/recv.c:109-112`), `in_pre_vote` is cleared before `electionStart()`, and the returned `RAFT_IOERR` causes `recvCb()` to transition the node to `RAFT_UNAVAILABLE` (`state=0`) with `mem=(term=T-1, vote=0)` while `disk=(term=T, vote=0)`!

## Root Cause

In unmodified `src/raft/election.c:141-159`:

```c
term = r->current_term + 1;
rv = r->io->set_term(r->io, term);
if (rv != 0) {
    tracef("set_term failed %d", rv);
    goto err;
}
tracef("beginning of term %" PRIu64, term);

/* Vote for self */
rv = r->io->set_vote(r->io, r->id);
if (rv != 0) {
    tracef("set_vote self failed %d", rv);
    goto err;
}

/* Update our cache too. */
r->current_term = term;
r->voted_for = r->id;
```

Identical pattern exists in `src/raft/convert.c:191-206`.

## Standalone Native Reproducer Output

Build and run (directly against unmodified upstream `src/raft/*.c`, zero DetSim):

```bash
cc -D_GNU_SOURCE -DRAFT_API= -Iinclude -Isrc -I/tmp/sqlite-dev/usr/include -O1 -g \
    test/detsim/repro_election_set_vote_desync.c \
    src/lib/sm.c src/tracing.c \
    src/raft/{byte,callbacks,client,configuration,convert,election,entry,err,flags,heap,log,membership,progress,raft,recv,recv_append_entries,recv_append_entries_result,recv_install_snapshot,recv_request_vote,recv_request_vote_result,recv_timeout_now,replication,snapshot,start,state,syscall,tick}.c \
    -luv -o /tmp/repro_election_set_vote_desync
/tmp/repro_election_set_vote_desync
```

Actual output:

```text
BEFORE: mem=(term=1, vote=1) disk=(term=1, vote=1)
convertToCandidate rv=18 (I/O error)
AFTER:  mem=(term=1, vote=1) disk=(term=2, vote=0)
REPLY to RequestVote(term=1): reply.term=1 (disk_term=2)
REPRODUCED=1
```

## DetSim End-to-End Witness

Reproduced end-to-end on unmodified upstream `src/raft/` inside `DetSim-phase12` (PR #4 @ `6b6ff19`, monotonic virtual clock fix) via:

```bash
test/detsim/run_detsim_bug_repro.sh
```

- **Cluster & binary**: 3× `build-detsim-raft/dqlite-detsim-node-raft` (`--election-ms 30 --heartbeat-ms 10`) + 1× `dqlite-detsim-client durability 4` (`NP=4`, `/tmp/detsim-phase12-bins/np4/tracer`).
- **Config highlights**:
  ```json
  "ChoosePoint": [
    {"syscall": "clock_gettime", "choose": 3},
    {"syscall": "write", "choose": 2, "callers": ["detsim_io_set_vote"]},
    {"syscall": "fsync", "choose": 2, "callers": ["detsim_io_set_vote"]}
  ],
  "FaultBudget": -1,
  "Search": {"por": "ample", "macro_step": true}
  ```
- **Oracle check** (general, zero target-program instrumentation): `check_durable_meta_equivalence()` in `test/detsim/real_raft_oracle.cpp` decodes `*/raft_meta` directly from DetSim's modeled virtual filesystem (`ptmc_state.fs_states[p].filesystem`) and asserts `mem.current_term == disk.term && mem.voted_for == disk.vote` at quiescent states (`RAFT_UNAVAILABLE` or event-loop idle `epoll_wait`/`epoll_pwait`, avoiding the healthy `sync_dir()` window between `rename()` and memory update).
- **Search command** (after 12-round deterministic warmup): `pct 800 10 30 --seed 1101 --quiet`
- **Verbatim witness output**:
  ```text
  [CHECK FAILED] durable_meta_desync: p=1 mem=(term=1,vote=0) disk=(term=2,vote=0) (state=0 in_pre_vote=0)
  User check failed at sys_state 3137359454ee9740!
  PCT_RESULT {"bug_depth":10,"depth":800,"interrupted":false,"runs":30,"seed":1101,"steps":551,"unique_abstract":5,"unique_states":552,"violation":true}
  ```
- **Zero-false-positive control** (identical config with `clock_gettime` only, no `write`/`fsync` faults):
  ```text
  PCT_RESULT {"bug_depth":10,"depth":800,"interrupted":false,"runs":30,"seed":1101,"steps":24000,"unique_abstract":368,"unique_states":23946,"violation":false}
  ```

## Minimal Proposed Fix

Immediately after `r->io->set_term(r->io, term)` returns `0` in both `electionStart()` and `convertToCandidate()`, update the in-memory cache (`r->current_term = term; r->voted_for = 0;`) before calling `r->io->set_vote(r->io, r->id)`, and then set `r->voted_for = r->id;` once `set_vote` returns `0` (matching `recvBumpCurrentTerm()` in `src/raft/recv.c:132-139`).
