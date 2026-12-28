# Bug Report: `replicationInstallSnapshot` Wipes Log Before `io->snapshot_put` Succeeds and Silently Fake-Accepts Retries

- **Status**: Confirmed on unmodified upstream dqlite (`5b3874a`, v1.18.8 + #932)
- **Severity**: Critical (permanent FSM divergence / silent data loss / index ordering invariant violation)
- **Component**: `src/raft/replication.c` (`replicationInstallSnapshot`, `installSnapshotCb`) + `src/raft/log.c` (`logRestore`)
- **Affected Lines**:
  - `src/raft/replication.c:1485-1489` (early no-op accept when `r->log->snapshot.last_index >= args->last_index`)
  - `src/raft/replication.c:1500-1502` (unconditional `logRestore` + `r->last_stored = 0` before `io->snapshot_put`)
  - `src/raft/replication.c:1421-1456` (`installSnapshotCb` error/discard path never restores log or `last_stored`)
  - `src/raft/replication.c:1529-1545` (sync `io->snapshot_put` failure path never restores log or `last_stored`)
- **Standalone Native Reproducer**: `test/detsim/repro_install_snapshot_log_wipe.c` (zero DetSim dependency)

## Summary

When a follower handles an `InstallSnapshot` RPC, `replicationInstallSnapshot()` preemptively discards the entire in-memory Raft log (`logRestore(r->log, args->last_index, args->last_term)`) and resets `r->last_stored = 0` **before** calling `r->io->snapshot_put(...)`.

If `snapshot_put` fails (e.g., `RAFT_NOSPACE` or `RAFT_IOERR`, either synchronously or asynchronously in `installSnapshotCb`):

1. The follower's in-memory log is permanently wiped to an empty log rooted at `(args->last_index, args->last_term)` even though the snapshot was never persisted to disk and `snapshotRestore()` never restored the FSM.
2. `r->last_stored` stays `0` while `r->commit_index` and `r->last_applied` remain non-zero, violating `last_applied <= commit_index <= last_stored <= log_last_index`.
3. When the leader retries the exact same `InstallSnapshot(last_index, last_term)` (even after disk space recovers!), `replicationInstallSnapshot()` hits line 1485 (`if (r->log->snapshot.last_index >= args->last_index)`) and replies **`rejected = 0, last_log_index = args->last_index`**, falsely telling the leader that the snapshot is installed even though `fsm->restore()` was **never called** and disk still holds the old state.

## Root Cause

In unmodified `src/raft/replication.c:1484-1540`:

```c
/* If our last snapshot is more up-to-date, this is a no-op */
if (r->log->snapshot.last_index >= args->last_index) {
    tracef("have more recent snapshot");
    *rejected = 0;
    return 0;
}
...
/* Preemptively update our in-memory state. */
logRestore(r->log, args->last_index, args->last_term);

r->last_stored = 0;
...
rv = r->io->snapshot_put(r->io, 0, &r->snapshot.put, snapshot, installSnapshotCb);
if (rv != 0) {
    goto err_after_bufs_alloc;
}
```

And in `installSnapshotCb()` (`src/raft/replication.c:1421-1456`), when `status != 0`:
- `goto discard;` sets `result.rejected = snapshot->index;` and frees the snapshot buffers.
- Neither `r->log->snapshot.{last_index,last_term}`, `r->log->offset`, nor `r->last_stored` is reverted.
- Because `logRestore()` already destroyed all prior in-memory log entries (`removeSuffix(..., true, ENTRY_REPLACED)`), the previous log cannot even be restored in place.

## Standalone Native Reproducer Output

Build and run (directly against unmodified upstream `src/raft/*.c`, zero DetSim):

```bash
cc -D_GNU_SOURCE -DRAFT_API= -Iinclude -Isrc -I/tmp/sqlite-dev/usr/include -O1 -g \
    test/detsim/repro_install_snapshot_log_wipe.c \
    src/lib/sm.c src/tracing.c \
    src/raft/{byte,callbacks,client,configuration,convert,election,entry,err,flags,heap,log,membership,progress,raft,recv,recv_append_entries,recv_append_entries_result,recv_install_snapshot,recv_request_vote,recv_request_vote_result,recv_timeout_now,replication,snapshot,start,state,syscall,tick}.c \
    -luv -o /tmp/repro_install_snapshot_log_wipe
/tmp/repro_install_snapshot_log_wipe
```

Actual output:

```text
BEFORE: state=1 term=2 commit=3 applied=3 stored=3 log_snap=0 log_last=3 fsm_restores=0
AFTER FAILED snapshot_put(RAFT_NOSPACE): commit=3 applied=3 stored=0 log_snap=10 log_last=10 fsm_restores=0 last_reply_rejected=10
AFTER RETRY InstallSnapshot(10): stored=0 log_snap=10 fsm_restores=0 last_reply_rejected=0 last_reply_last_log_index=10
REPRODUCED=1
```

## Minimal Proposed Fix

Move `logRestore(r->log, snapshot->index, snapshot->term)` out of `replicationInstallSnapshot()` and call it only **after** `r->io->snapshot_put(...)` succeeds (inside `installSnapshotCb()` right before/alongside `snapshotRestore()`). Track in-flight snapshot installation via `r->snapshot.put.data != NULL` (which `replicationInstallSnapshotBusy(r)` already checks!) instead of mutating `r->log` and `r->last_stored` before I/O completes.
