# Bug Report: `electionStart` / `convertToCandidate` Leave Memory Term & Vote Desynced From Disk When `set_vote` Fails After `set_term`

- **Status**: Confirmed on unmodified upstream dqlite (`5b3874a`, v1.18.8 + #932; single-voter path introduced in `ab62a0d` / #928)
- **Severity**: High (durable term regression in RPC replies / memory-vs-disk state divergence under transient disk fault)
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
3. The node steps back to `RAFT_FOLLOWER` and continues serving RPCs using stale term `T - 1` (e.g., replying `term = T - 1` to `RequestVote(term = T - 1)` even though term `T` was already durably persisted!).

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

## Minimal Proposed Fix

Immediately after `r->io->set_term(r->io, term)` returns `0` in both `electionStart()` and `convertToCandidate()`, update the in-memory cache (`r->current_term = term; r->voted_for = 0;`) before calling `r->io->set_vote(r->io, r->id)`, and then set `r->voted_for = r->id;` once `set_vote` returns `0` (matching `recvBumpCurrentTerm()` in `src/raft/recv.c:132-139`).
