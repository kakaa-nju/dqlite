/*
 * Minimal standalone native C reproducer (ZERO DetSim dependency) for the
 * unmodified upstream dqlite src/raft/ term/vote memory-vs-disk desync bug:
 *
 *   src/raft/election.c:143-155 (electionStart)
 *   src/raft/convert.c:193-205  (convertToCandidate single-voter path)
 *
 * If io->set_term(term) succeeds (durably persisting (term, voted_for=0))
 * and io->set_vote(r->id) fails (e.g. RAFT_IOERR / RAFT_NOSPACE), neither
 * r->current_term nor r->voted_for is updated in memory, so the server
 * continues operating in term T-1 with stale voted_for while disk already
 * persisted term T.
 */

#include "raft.h"
#include "raft/convert.h"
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

static raft_term disk_term = 1;
static raft_id disk_vote = 1;
static int fail_next_set_vote = 1;
static raft_time fake_now = 1000;
static struct raft_message last_sent;
static struct raft_io_send *pending_sends[8];
static raft_io_send_cb pending_send_cbs[8];
static int n_sent = 0;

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
{
    (void)io;
    disk_term = term;
    disk_vote = 0;
    return 0;
}

static int io_set_vote(struct raft_io *io, raft_id id)
{
    (void)io;
    if (fail_next_set_vote) {
        fail_next_set_vote = 0;
        return RAFT_IOERR;
    }
    disk_vote = id;
    return 0;
}

static int io_load(struct raft_io *io, raft_term *term, raft_id *voted_for,
                   struct raft_snapshot **snap, raft_index *start_index,
                   struct raft_entry *entries[], size_t *n_entries)
{
    (void)io;
    *term = disk_term;
    *voted_for = disk_vote;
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

    struct raft_entry *e = raft_calloc(1, sizeof(*e));
    e[0].term = 1; e[0].type = RAFT_CHANGE; e[0].buf = cbuf; e[0].batch = cbuf.base;
    *entries = e;
    *n_entries = 1;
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
{ (void)io; (void)trailing; (void)req; (void)snap; (void)cb; return 0; }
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
{ (void)fsm; (void)buf; return 0; }

int main(void)
{
    struct raft_io io = {
        .version = 3,
        .init = io_init, .close = io_close, .load = io_load, .start = io_start,
        .bootstrap = io_bootstrap, .recover = io_recover,
        .set_term = io_set_term, .set_vote = io_set_vote,
        .send = io_send, .append = io_append, .truncate = io_truncate,
        .snapshot_put = io_snapshot_put, .snapshot_get = io_snapshot_get,
        .time = io_time, .random = io_random, .async_work = io_async_work,
        .timer_start = io_timer_start, .timer_stop = io_timer_stop,
    };
    struct raft_fsm fsm = {
        .version = 1, .apply = fsm_apply, .snapshot = fsm_snapshot,
        .restore = fsm_restore,
    };
    struct raft r;
    assert(raft_init(&r, &io, &fsm, 1, "127.0.0.1:1") == 0);
    raft_set_election_timeout(&r, 300);
    raft_set_heartbeat_timeout(&r, 100);
    raft_set_pre_vote(&r, false);
    assert(raft_start(&r) == 0);

    printf("BEFORE: mem=(term=%llu, vote=%llu) disk=(term=%llu, vote=%llu)\n",
           (unsigned long long)r.current_term, (unsigned long long)r.voted_for,
           (unsigned long long)disk_term, (unsigned long long)disk_vote);

    /* set_term(2) succeeds, set_vote(1) fails with RAFT_IOERR. */
    int rv = convertToCandidate(&r, false);
    printf("convertToCandidate rv=%d (%s)\n", rv, raft_strerror(rv));
    printf("AFTER:  mem=(term=%llu, vote=%llu) disk=(term=%llu, vote=%llu)\n",
           (unsigned long long)r.current_term, (unsigned long long)r.voted_for,
           (unsigned long long)disk_term, (unsigned long long)disk_vote);

    /* Node still responds with stale term=1 to a RequestVote(term=1) even though
     * term=2 was already durably persisted to disk! */
    struct raft_message rv_msg;
    memset(&rv_msg, 0, sizeof(rv_msg));
    rv_msg.type = RAFT_IO_REQUEST_VOTE;
    rv_msg.server_id = 2;
    rv_msg.server_address = "127.0.0.1:2";
    rv_msg.request_vote.term = 1;
    rv_msg.request_vote.candidate_id = 2;
    rv_msg.request_vote.last_log_index = 1;
    rv_msg.request_vote.last_log_term = 1;
    recvCb(&io, &rv_msg);

    printf("REPLY to RequestVote(term=1): reply.term=%llu (disk_term=%llu)\n",
           (unsigned long long)last_sent.request_vote_result.term,
           (unsigned long long)disk_term);

    int reproduced = (rv == RAFT_IOERR &&
                      disk_term == 2 && disk_vote == 0 &&
                      r.current_term == 1 && r.voted_for == 1 &&
                      last_sent.request_vote_result.term == 1);
    printf("REPRODUCED=%d\n", reproduced);

    for (int i = 0; i < n_sent; i++) {
        pending_send_cbs[i](pending_sends[i], 0);
    }
    raft_close(&r, NULL);
    return reproduced ? 0 : 1;
}
