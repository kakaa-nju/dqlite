/*
 * Minimal standalone native C reproducer (ZERO DetSim dependency) for the
 * unmodified upstream dqlite src/raft/ InstallSnapshot failure bug:
 *
 *   src/raft/replication.c:1485 (replicationInstallSnapshot)
 *   src/raft/replication.c:1500-1502 (logRestore + r->last_stored = 0 before I/O)
 *   src/raft/replication.c:1421-1456 (installSnapshotCb discard path)
 *
 * Build & run (standalone against upstream src/raft/ only):
 *   cc -D_GNU_SOURCE -DRAFT_API= -Iinclude -Isrc -O1 -g \
 *      test/detsim/repro_install_snapshot_log_wipe.c \
 *      src/lib/sm.c src/raft/{byte,callbacks,client,configuration,convert,election,entry,err,flags,heap,log,membership,progress,raft,recv,recv_append_entries,recv_append_entries_result,recv_install_snapshot,recv_request_vote,recv_request_vote_result,recv_timeout_now,replication,snapshot,start,state,syscall,tick}.c \
 *      -luv -o /tmp/repro_install_snapshot_log_wipe && /tmp/repro_install_snapshot_log_wipe
 */

#include "raft.h"
#include "raft/log.h"
#include "raft/recv.h"

#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

void dqlite_fail(const char *expr, const char *file, unsigned int line,
                 const char *func)
{
    fprintf(stderr, "dqlite_fail: %s:%u %s: %s\n", file, line, func, expr);
    abort();
}

static struct raft_io_snapshot_put *pending_put = NULL;
static raft_io_snapshot_put_cb pending_put_cb = NULL;
static struct raft_io_send *pending_sends[8];
static raft_io_send_cb pending_send_cbs[8];
static struct raft_message last_sent;
static int n_sent = 0;

static int fail_snapshot_put_status = RAFT_NOSPACE;
static int fsm_restore_calls = 0;
static raft_time fake_now = 1000;

static int io_init(struct raft_io *io, raft_id id, const char *addr)
{ (void)io; (void)id; (void)addr; return 0; }
static void io_close(struct raft_io *io, raft_io_close_cb cb)
{ if (cb) cb(io); }
static int io_start(struct raft_io *io, unsigned msecs, raft_io_tick_cb tick,
                    raft_io_recv_cb recv)
{ (void)io; (void)msecs; (void)tick; (void)recv; return 0; }
static int io_bootstrap(struct raft_io *io, const struct raft_configuration *c)
{ (void)io; (void)c; return 0; }
static int io_recover(struct raft_io *io, const struct raft_configuration *c)
{ (void)io; (void)c; return 0; }
static int io_set_term(struct raft_io *io, raft_term term)
{ (void)io; (void)term; return 0; }
static int io_set_vote(struct raft_io *io, raft_id id)
{ (void)io; (void)id; return 0; }

static int io_load(struct raft_io *io, raft_term *term, raft_id *voted_for,
                   struct raft_snapshot **snap, raft_index *start_index,
                   struct raft_entry *entries[], size_t *n_entries)
{
    (void)io;
    *term = 2;
    *voted_for = 1;
    *snap = NULL;
    *start_index = 1;

    struct raft_configuration conf;
    raft_configuration_init(&conf);
    assert(raft_configuration_add(&conf, 1, "127.0.0.1:1", RAFT_VOTER) == 0);
    assert(raft_configuration_add(&conf, 2, "127.0.0.1:2", RAFT_VOTER) == 0);
    assert(raft_configuration_add(&conf, 3, "127.0.0.1:3", RAFT_VOTER) == 0);
    struct raft_buffer cbuf = {0};
    assert(raft_configuration_encode(&conf, &cbuf) == 0);
    raft_configuration_close(&conf);

    struct raft_entry *e = raft_calloc(3, sizeof(*e));
    e[0].term = 1; e[0].type = RAFT_CHANGE; e[0].buf = cbuf; e[0].batch = cbuf.base;
    for (int i = 1; i < 3; i++) {
        uint8_t *b = raft_malloc(4);
        memset(b, i, 4);
        e[i].term = 2; e[i].type = RAFT_COMMAND;
        e[i].buf.base = b; e[i].buf.len = 4; e[i].batch = b;
    }
    *entries = e;
    *n_entries = 3;
    return 0;
}

static int io_send(struct raft_io *io, struct raft_io_send *req,
                   const struct raft_message *msg, raft_io_send_cb cb)
{
    (void)io;
    last_sent = *msg;
    pending_sends[n_sent] = req;
    pending_send_cbs[n_sent] = cb;
    n_sent++;
    return 0;
}

static int io_append(struct raft_io *io, struct raft_io_append *req,
                     const struct raft_entry entries[], unsigned n,
                     raft_io_append_cb cb)
{ (void)io; (void)req; (void)entries; (void)n; (void)cb; return 0; }

static int io_truncate(struct raft_io *io, struct raft_io_truncate *req,
                       raft_index index)
{ (void)io; (void)index; raft_free(req); return 0; }

static int io_snapshot_put(struct raft_io *io, unsigned trailing,
                           struct raft_io_snapshot_put *req,
                           const struct raft_snapshot *snap,
                           raft_io_snapshot_put_cb cb)
{
    (void)io; (void)trailing; (void)snap;
    pending_put = req;
    pending_put_cb = cb;
    return 0;
}

static int io_snapshot_get(struct raft_io *io, struct raft_io_snapshot_get *req,
                           raft_io_snapshot_get_cb cb)
{ (void)io; (void)req; (void)cb; return RAFT_NOTFOUND; }

static raft_time io_time(struct raft_io *io) { (void)io; return fake_now; }
static int io_random(struct raft_io *io, int min, int max)
{ (void)io; (void)max; return min; }
static int io_async_work(struct raft_io *io, struct raft_io_async_work *req,
                         raft_io_async_work_cb cb)
{ (void)io; (void)req; (void)cb; return 0; }
static int io_timer_start(struct raft_io *io, struct raft_timer *req,
                          uint64_t t, uint64_t rep, raft_timer_cb cb)
{ (void)io; (void)req; (void)t; (void)rep; (void)cb; return 0; }
static int io_timer_stop(struct raft_io *io, struct raft_timer *req)
{ (void)io; (void)req; return 0; }

static int fsm_apply(struct raft_fsm *fsm, const struct raft_buffer *buf)
{ (void)fsm; (void)buf; return 0; }
static int fsm_snapshot(struct raft_fsm *fsm, struct raft_buffer *bufs[],
                        unsigned *n_bufs)
{ (void)fsm; (void)bufs; (void)n_bufs; return 0; }
static int fsm_restore(struct raft_fsm *fsm, struct raft_buffer *buf)
{ (void)fsm; (void)buf; fsm_restore_calls++; return 0; }

static struct raft_message make_install_snapshot(raft_term term,
                                                 raft_index last_index,
                                                 raft_term last_term)
{
    struct raft_message msg;
    memset(&msg, 0, sizeof(msg));
    msg.type = RAFT_IO_INSTALL_SNAPSHOT;
    msg.server_id = 1;
    msg.server_address = "127.0.0.1:1";
    msg.install_snapshot.term = term;
    msg.install_snapshot.last_index = last_index;
    msg.install_snapshot.last_term = last_term;
    msg.install_snapshot.conf_index = 1;
    raft_configuration_init(&msg.install_snapshot.conf);
    assert(raft_configuration_add(&msg.install_snapshot.conf, 1, "127.0.0.1:1", RAFT_VOTER) == 0);
    assert(raft_configuration_add(&msg.install_snapshot.conf, 2, "127.0.0.1:2", RAFT_VOTER) == 0);
    assert(raft_configuration_add(&msg.install_snapshot.conf, 3, "127.0.0.1:3", RAFT_VOTER) == 0);
    msg.install_snapshot.data.len = 16;
    msg.install_snapshot.data.base = raft_malloc(16);
    memset(msg.install_snapshot.data.base, 0xAB, 16);
    return msg;
}

int main(void)
{
    struct raft_io io = {
        .version = 3,
        .init = io_init,
        .close = io_close,
        .load = io_load,
        .start = io_start,
        .bootstrap = io_bootstrap,
        .recover = io_recover,
        .set_term = io_set_term,
        .set_vote = io_set_vote,
        .send = io_send,
        .append = io_append,
        .truncate = io_truncate,
        .snapshot_put = io_snapshot_put,
        .snapshot_get = io_snapshot_get,
        .time = io_time,
        .random = io_random,
        .async_work = io_async_work,
        .timer_start = io_timer_start,
        .timer_stop = io_timer_stop,
    };
    struct raft_fsm fsm = {
        .version = 1,
        .apply = fsm_apply,
        .snapshot = fsm_snapshot,
        .restore = fsm_restore,
    };
    struct raft r;
    assert(raft_init(&r, &io, &fsm, 2, "127.0.0.1:2") == 0);
    raft_set_election_timeout(&r, 300);
    raft_set_heartbeat_timeout(&r, 100);
    assert(raft_start(&r) == 0);
    r.commit_index = 3;
    r.last_applied = 3;

    printf("BEFORE: state=%d term=%llu commit=%llu applied=%llu stored=%llu log_snap=%llu log_last=%llu fsm_restores=%d\n",
           r.state, (unsigned long long)r.current_term,
           (unsigned long long)r.commit_index, (unsigned long long)r.last_applied,
           (unsigned long long)r.last_stored,
           (unsigned long long)r.log->snapshot.last_index,
           (unsigned long long)logLastIndex(r.log), fsm_restore_calls);

    /* 1. Deliver InstallSnapshot(index=10, term=2), fail snapshot_put asynchronously with RAFT_NOSPACE. */
    struct raft_message m1 = make_install_snapshot(2, 10, 2);
    recvCb(&io, &m1);
    assert(pending_put != NULL && pending_put_cb != NULL);
    pending_put_cb(pending_put, fail_snapshot_put_status);
    pending_put = NULL;

    printf("AFTER FAILED snapshot_put(RAFT_NOSPACE): commit=%llu applied=%llu stored=%llu log_snap=%llu log_last=%llu fsm_restores=%d last_reply_rejected=%llu\n",
           (unsigned long long)r.commit_index, (unsigned long long)r.last_applied,
           (unsigned long long)r.last_stored,
           (unsigned long long)r.log->snapshot.last_index,
           (unsigned long long)logLastIndex(r.log), fsm_restore_calls,
           (unsigned long long)last_sent.append_entries_result.rejected);

    /* 2. Leader retries the exact same InstallSnapshot(index=10, term=2) after disk recovers! */
    struct raft_message m2 = make_install_snapshot(2, 10, 2);
    recvCb(&io, &m2);

    printf("AFTER RETRY InstallSnapshot(10): stored=%llu log_snap=%llu fsm_restores=%d last_reply_rejected=%llu last_reply_last_log_index=%llu\n",
           (unsigned long long)r.last_stored,
           (unsigned long long)r.log->snapshot.last_index,
           fsm_restore_calls,
           (unsigned long long)last_sent.append_entries_result.rejected,
           (unsigned long long)last_sent.append_entries_result.last_log_index);

    int reproduced = (r.last_stored == 0 &&
                      r.log->snapshot.last_index == 10 &&
                      fsm_restore_calls == 0 &&
                      last_sent.append_entries_result.rejected == 0 &&
                      last_sent.append_entries_result.last_log_index == 10);
    printf("REPRODUCED=%d\n", reproduced);

    for (int i = 0; i < n_sent; i++) {
        pending_send_cbs[i](pending_sends[i], 0);
    }
    raft_close(&r, NULL);
    return reproduced ? 0 : 1;
}
