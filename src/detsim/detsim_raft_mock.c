/*
 * Minimal in-memory Raft for deterministic DetSim runs.
 *
 * Single-node mode (no peer list) keeps the historical behaviour: the node is
 * always the sole leader.  In multi-server mode (fixed three nodes passed by
 * the DetSim node entry point) node 1 is the static initial leader, followers
 * store entries received over real (DetSim-modelled) TCP sockets and apply
 * committed entries through the normal dqlite FSM.  There is no on-disk log,
 * no snapshot compaction, no dynamic membership and no full election safety:
 * this is intentionally a test vehicle for inter-process interaction, not a
 * production Raft implementation.
 */

#include "raft.h"

#include "detsim_raft_mock.h"
#include "lib/addr.h"
#include "transport.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <uv.h>

/*
 * Read-only observation globals for the DetSim oracle plugin.  They are
 * updated by the adapted node at points where a protocol/SQLite invariant can
 * be checked from the next syscall boundary, without changing the behaviour
 * of the target.  They start at zero for every run and are never reset on a
 * checkpoint: a positive value is a sticky witness of the defect.
 */
volatile long detsim_oracle_null_type_error;
volatile long detsim_oracle_failed_exec_txn_write;
volatile long detsim_oracle_query_partial_error;
volatile long detsim_oracle_wal_out_of_order_write;
volatile long detsim_oracle_last_close_lock;
volatile long detsim_oracle_raft_applied_entries;
volatile long detsim_oracle_fsm_apply_error;
volatile long detsim_oracle_follower_apply_uncommitted;
volatile long detsim_oracle_raft_append_gap;
volatile long detsim_oracle_raft_term_regression;
volatile long detsim_oracle_duplicate_apply;
volatile long detsim_oracle_raft_log_conflict;
volatile long detsim_oracle_raft_leader_conflict;

/* The normal build provides this through assert.c when backtraces are
 * enabled. Keep assertions actionable in the standalone DetSim build too. */
void dqlite_fail(const char *assertion,
                 const char *file,
                 unsigned int line,
                 const char *function)
{
    fprintf(stderr, "dqlite assertion failed: %s: %u: %s: assertion `%s` failed\n",
            file, line, function, assertion);
    fflush(stderr);
    abort();
}

#define MOCK_MAX_PEERS 8
#define MOCK_RAFT_PORT_OFFSET 1000
#define MOCK_EXPECTED_SERVERS 3

enum mock_job_kind {
    MOCK_JOB_ASYNC_WORK,
    MOCK_JOB_APPLY_LOCAL,
    MOCK_JOB_TRANSFER_CB,
    MOCK_JOB_FAIL_APPLY,
    MOCK_JOB_FAIL_BARRIER,
};

struct mock_entry {
    struct mock_entry *next;
    raft_index index;
    raft_term term;
    bool is_barrier;
    unsigned char *data;
    uint32_t len;
    bool committed;
    bool applied;
    bool queued;
    /* A leader-side request associated with this entry (if any). */
    int req_kind; /* 1 = apply, 2 = barrier */
    struct raft_apply *apply_req;
    struct raft_barrier *barrier_req;
};

struct mock_job {
    struct mock_job *next;
    enum mock_job_kind kind;
    union {
        struct raft_io_async_work *async_work;
        struct mock_entry *entry;
        struct {
            struct raft_transfer *request;
            raft_transfer_cb cb;
        } transfer;
        struct raft_apply *fail_apply;
        struct raft_barrier *fail_barrier;
    };
};

struct mock_timer {
    uv_timer_t handle;
    struct raft_timer *request;
    uint64_t repeat;
};

struct mock_peer;

struct mock_conn {
    uv_tcp_t handle;
    uv_connect_t connect_req;
    struct mock_peer *peer; /* non-NULL only for leader -> follower */
    struct mock_conn *next;
    unsigned char *rbuf;
    size_t rlen;
    size_t rcap;
    bool connected;
    bool closing;
};

struct mock_peer {
    raft_id id;
    char host[64];
    uint16_t client_port;
    uint16_t raft_port;
    struct mock_conn *conn;
    raft_index match_index;
};

struct mock_raft_state {
    struct raft *owner;
    struct raft_io *io;
    uv_loop_t *loop;
    uv_idle_t idle;
    bool idle_initialized;
    bool idle_running;
    bool started;
    struct mock_job *jobs_head;
    struct mock_job *jobs_tail;
    raft_index last_index;
    raft_state_cb state_cb;
    raft_trace_cb trace_cb;
    void *trace_data;
    char errmsg[RAFT_ERRMSG_BUF_SIZE];

    /* Multi-server state. */
    bool multi;
    bool is_leader;
    raft_id leader_id;
    raft_term term;
    raft_id own_id;
    char own_host[64];
    uint16_t own_client_port;
    uint16_t own_raft_port;
    struct mock_peer peers[MOCK_MAX_PEERS];
    unsigned n_peers;
    struct mock_entry *entries_head;
    struct mock_entry *entries_tail;
    raft_index commit_index;
    int listen_rv;
    uv_tcp_t listener;
    bool listener_initialized;
    uv_timer_t retry_timer;
    bool retry_timer_initialized;
    struct mock_conn *conns;
};

static struct mock_raft_state mock;

static void mock_idle_cb(uv_idle_t *handle);
static void mock_retry_cb(uv_timer_t *handle);
static void mock_close_conn(struct mock_conn *conn);
static void mock_parse_frame(struct mock_conn *conn, const unsigned char *payload, size_t plen);
static void mock_ensure_connections(void);
static void mock_send_append(struct mock_peer *peer);
static void mock_fail_and_truncate(raft_index keep);

/* ------------------------------------------------------------------ */
/* Small utilities                                                     */
/* ------------------------------------------------------------------ */

static void mock_queue_job(struct mock_job *job)
{
    job->next = NULL;
    if (mock.jobs_tail != NULL) {
        mock.jobs_tail->next = job;
    } else {
        mock.jobs_head = job;
    }
    mock.jobs_tail = job;
    if (mock.idle_initialized && !mock.idle_running) {
        int rv = uv_idle_start(&mock.idle, mock_idle_cb);
        if (rv == 0) {
            mock.idle_running = true;
        }
    }
}

static void mock_put_u8(unsigned char **p, uint8_t v)
{
    (*p)[0] = v;
    *p += 1;
}

static void mock_put_u32(unsigned char **p, uint32_t v)
{
    (*p)[0] = (unsigned char)(v & 0xff);
    (*p)[1] = (unsigned char)((v >> 8) & 0xff);
    (*p)[2] = (unsigned char)((v >> 16) & 0xff);
    (*p)[3] = (unsigned char)((v >> 24) & 0xff);
    *p += 4;
}

static void mock_put_u64(unsigned char **p, uint64_t v)
{
    for (unsigned i = 0; i < 8; i++) {
        (*p)[i] = (unsigned char)((v >> (8 * i)) & 0xff);
    }
    *p += 8;
}

static uint32_t mock_get_u32(const unsigned char *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
           ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static uint64_t mock_get_u64(const unsigned char *p)
{
    uint64_t v = 0;
    for (unsigned i = 0; i < 8; i++) {
        v |= ((uint64_t)p[i]) << (8 * i);
    }
    return v;
}

static struct mock_entry *mock_find_entry(raft_index index)
{
    for (struct mock_entry *e = mock.entries_head; e != NULL; e = e->next) {
        if (e->index == index) {
            return e;
        }
    }
    return NULL;
}

static void mock_mark_committed(raft_index upto)
{
    for (struct mock_entry *e = mock.entries_head; e != NULL; e = e->next) {
        if (e->index > upto) {
            break;
        }
        e->committed = true;
    }
}

static void mock_queue_committed_applies(void)
{
    for (struct mock_entry *e = mock.entries_head; e != NULL; e = e->next) {
        if (e->index > mock.commit_index) {
            break;
        }
        if (e->applied || e->queued) {
            continue;
        }
        struct mock_job *job = raft_calloc(1, sizeof(*job));
        if (job == NULL) {
            return;
        }
        e->queued = true;
        job->kind = MOCK_JOB_APPLY_LOCAL;
        job->entry = e;
        mock_queue_job(job);
    }
}

static unsigned mock_majority(void)
{
    unsigned n = mock.n_peers > 0 ? mock.n_peers : 1;
    return n / 2 + 1;
}

/* ------------------------------------------------------------------ */
/* Apply / commit                                                      */
/* ------------------------------------------------------------------ */

static int mock_process_job(struct mock_job *job)
{
    struct raft *r = mock.owner;
    switch (job->kind) {
        case MOCK_JOB_ASYNC_WORK: {
            struct raft_io_async_work *req = job->async_work;
            int status = req->work(req);
            req->cb(req, status);
            return 0;
        }
        case MOCK_JOB_APPLY_LOCAL: {
            struct mock_entry *e = job->entry;
            int status = RAFT_OK;
            if (!e->committed) {
                detsim_oracle_follower_apply_uncommitted = 1;
            }
            if (e->applied) {
                detsim_oracle_duplicate_apply = 1;
            }
            if (!e->is_barrier && r->fsm != NULL && r->fsm->apply != NULL) {
                struct raft_buffer buf = {0};
                buf.base = e->data;
                buf.len = e->len;
                status = r->fsm->apply(r->fsm, &buf);
            } else if (!e->is_barrier && (r->fsm == NULL || r->fsm->apply == NULL)) {
                status = RAFT_ERROR;
            }
            /* Keep entry data in the in-memory log so a reconnecting or
             * lagging follower can still be caught up. */
            if (status != RAFT_OK) {
                detsim_oracle_fsm_apply_error = 1;
            }
            e->applied = true;
            detsim_oracle_raft_applied_entries++;
            if (getenv("DQLITE_DETSIM_RAFT_DEBUG") != NULL) {
                fprintf(stderr, "[detsim-raft] node=%llu applied index=%llu "
                        "barrier=%d status=%d\n",
                        (unsigned long long)mock.own_id,
                        (unsigned long long)e->index, e->is_barrier ? 1 : 0,
                        status);
                fflush(stderr);
            }
            r->last_applied = e->index;
            if (r->last_applied > r->commit_index) {
                r->commit_index = r->last_applied;
            }
            if (e->req_kind == 1 && e->apply_req != NULL) {
                struct raft_apply *req = e->apply_req;
                e->apply_req = NULL;
                e->req_kind = 0;
                req->cb(req, status);
            } else if (e->req_kind == 2 && e->barrier_req != NULL) {
                struct raft_barrier *req = e->barrier_req;
                e->barrier_req = NULL;
                e->req_kind = 0;
                req->cb(req, status);
            }
            return 0;
        }
        case MOCK_JOB_TRANSFER_CB: {
            if (job->transfer.request != NULL && job->transfer.cb != NULL) {
                job->transfer.cb(job->transfer.request);
            }
            return 0;
        }
        case MOCK_JOB_FAIL_APPLY: {
            if (job->fail_apply != NULL && job->fail_apply->cb != NULL) {
                job->fail_apply->cb(job->fail_apply, RAFT_NOTLEADER);
            }
            return 0;
        }
        case MOCK_JOB_FAIL_BARRIER: {
            if (job->fail_barrier != NULL && job->fail_barrier->cb != NULL) {
                job->fail_barrier->cb(job->fail_barrier, RAFT_NOTLEADER);
            }
            return 0;
        }
    }
    return RAFT_ERROR;
}

static void mock_idle_cb(uv_idle_t *handle)
{
    (void)handle;
    while (mock.jobs_head != NULL) {
        struct mock_job *job = mock.jobs_head;
        mock.jobs_head = job->next;
        if (mock.jobs_head == NULL) {
            mock.jobs_tail = NULL;
        }
        int rv = mock_process_job(job);
        (void)rv;
        raft_free(job);
    }
    if (mock.jobs_head == NULL && mock.idle_running) {
        uv_idle_stop(&mock.idle);
        mock.idle_running = false;
    }
}

static void mock_update_commit(void)
{
    if (!mock.multi) {
        mock.commit_index = mock.last_index;
        if (mock.owner != NULL) {
            mock.owner->commit_index = mock.commit_index;
        }
        mock_mark_committed(mock.commit_index);
        mock_queue_committed_applies();
        return;
    }
    if (!mock.is_leader) {
        return;
    }
    unsigned majority = mock_majority();
    raft_index new_commit = mock.commit_index;
    for (raft_index idx = mock.last_index; idx > mock.commit_index; idx--) {
        unsigned count = 1; /* leader itself has all entries */
        for (unsigned i = 0; i < mock.n_peers; i++) {
            if (mock.peers[i].id == mock.own_id) {
                continue;
            }
            if (mock.peers[i].match_index >= idx) {
                count++;
            }
        }
        if (count >= majority) {
            new_commit = idx;
            break;
        }
    }
    if (new_commit > mock.commit_index) {
        mock.commit_index = new_commit;
        if (mock.owner != NULL) {
            mock.owner->commit_index = new_commit;
        }
        mock_mark_committed(new_commit);
        mock_queue_committed_applies();
        /* Tell followers that the commit index advanced, even if there are no
         * new entries for them. */
        for (unsigned i = 0; i < mock.n_peers; i++) {
            if (mock.peers[i].id == mock.own_id) {
                continue;
            }
            if (mock.peers[i].conn != NULL && mock.peers[i].conn->connected) {
                mock_send_append(&mock.peers[i]);
            }
        }
    }
}

/* ------------------------------------------------------------------ */
/* TCP Raft transport                                                  */
/* ------------------------------------------------------------------ */

/* Write completion frees the framed payload and the write request. */
struct mock_write_state {
    uv_write_t req;
    unsigned char *frame;
};

static void mock_write_cb(uv_write_t *req, int status)
{
    struct mock_write_state *w = (struct mock_write_state *)req;
    (void)status;
    raft_free(w->frame);
    raft_free(w);
}

static void mock_send_frame(struct mock_conn *conn,
                            const unsigned char *payload,
                            size_t plen)
{
    if (conn == NULL || conn->closing || !conn->connected) {
        return;
    }
    size_t total = 4 + plen;
    unsigned char *frame = raft_malloc(total);
    if (frame == NULL) {
        return;
    }
    frame[0] = (unsigned char)(plen & 0xff);
    frame[1] = (unsigned char)((plen >> 8) & 0xff);
    frame[2] = (unsigned char)((plen >> 16) & 0xff);
    frame[3] = (unsigned char)((plen >> 24) & 0xff);
    memcpy(frame + 4, payload, plen);

    struct mock_write_state *w = raft_calloc(1, sizeof(*w));
    if (w == NULL) {
        raft_free(frame);
        return;
    }
    w->frame = frame;
    uv_buf_t buf = uv_buf_init((char *)frame, (unsigned int)total);
    int rv = uv_write(&w->req, (uv_stream_t *)&conn->handle, &buf, 1,
                      mock_write_cb);
    if (rv != 0) {
        raft_free(frame);
        raft_free(w);
        mock_close_conn(conn);
    }
}

static void mock_queue_connect_retry(void)
{
    if (!mock.multi || !mock.is_leader || !mock.loop) {
        return;
    }
    if (!mock.retry_timer_initialized) {
        if (uv_timer_init(mock.loop, &mock.retry_timer) != 0) {
            return;
        }
        mock.retry_timer.data = &mock;
        mock.retry_timer_initialized = true;
    }
    /* One-shot retry; no periodic heartbeat traffic is generated in the
     * deterministic model. */
    uv_timer_start(&mock.retry_timer, mock_retry_cb, 100, 0);
}

static void mock_retry_cb(uv_timer_t *handle)
{
    (void)handle;
    mock_ensure_connections();
    if (mock.is_leader) {
        bool any_missing = false;
        for (unsigned i = 0; i < mock.n_peers; i++) {
            if (mock.peers[i].id != mock.own_id && mock.peers[i].conn == NULL) {
                any_missing = true;
            }
        }
        if (any_missing) {
            mock_queue_connect_retry();
        }
    }
}

static void mock_conn_free(struct mock_conn *conn)
{
    if (conn == NULL) {
        return;
    }
    /* Unlink from global connection list. */
    struct mock_conn **pp = &mock.conns;
    while (*pp != NULL) {
        if (*pp == conn) {
            *pp = conn->next;
            break;
        }
        pp = &(*pp)->next;
    }
    if (conn->peer != NULL && conn->peer->conn == conn) {
        conn->peer->conn = NULL;
    }
    free(conn->rbuf);
    free(conn);
}

static void mock_conn_close_cb(uv_handle_t *handle)
{
    struct mock_conn *conn = (struct mock_conn *)handle->data;
    mock_conn_free(conn);
}

static void mock_close_conn(struct mock_conn *conn)
{
    if (conn == NULL || conn->closing) {
        return;
    }
    conn->closing = true;
    conn->connected = false;
    if (conn->peer != NULL && conn->peer->conn == conn) {
        conn->peer->conn = NULL;
    }
    if (!uv_is_closing((uv_handle_t *)&conn->handle)) {
        uv_close((uv_handle_t *)&conn->handle, mock_conn_close_cb);
    }
    if (mock.multi && mock.is_leader) {
        mock_queue_connect_retry();
    }
}

static void mock_conn_alloc_cb(uv_handle_t *handle,
                               size_t suggested_size,
                               uv_buf_t *buf)
{
    (void)handle;
    (void)suggested_size;
    buf->base = malloc(65536);
    buf->len = buf->base != NULL ? 65536 : 0;
}

static void mock_handle_append(const unsigned char *payload, size_t plen);

static void mock_conn_read_cb(uv_stream_t *stream,
                              ssize_t nread,
                              const uv_buf_t *buf)
{
    struct mock_conn *conn = (struct mock_conn *)stream->data;
    if (nread > 0) {
        if (conn->rlen + (size_t)nread > conn->rcap) {
            size_t ncap = conn->rcap == 0 ? 65536 : conn->rcap * 2;
            while (ncap < conn->rlen + (size_t)nread) {
                ncap *= 2;
            }
            unsigned char *nbuf = realloc(conn->rbuf, ncap);
            if (nbuf == NULL) {
                free(buf->base);
                mock_close_conn(conn);
                return;
            }
            conn->rbuf = nbuf;
            conn->rcap = ncap;
        }
        memcpy(conn->rbuf + conn->rlen, buf->base, (size_t)nread);
        conn->rlen += (size_t)nread;
        while (conn->rlen >= 4) {
            uint32_t plen = mock_get_u32(conn->rbuf);
            if (plen > 32u * 1024u * 1024u) {
                free(buf->base);
                mock_close_conn(conn);
                return;
            }
            if (conn->rlen < 4 + (size_t)plen) {
                break;
            }
            mock_parse_frame(conn, conn->rbuf + 4, plen);
            memmove(conn->rbuf, conn->rbuf + 4 + plen,
                    conn->rlen - 4 - plen);
            conn->rlen -= 4 + plen;
            if (conn->closing) {
                break;
            }
        }
    } else if (nread < 0) {
        mock_close_conn(conn);
    }
    free(buf->base);
}

static void mock_connect_cb(uv_connect_t *req, int status)
{
    struct mock_conn *conn = (struct mock_conn *)req->handle->data;
    if (conn == NULL) {
        return;
    }
    if (status != 0) {
        mock_close_conn(conn);
        return;
    }
    conn->connected = true;
    if (conn->peer != NULL) {
        conn->peer->conn = conn;
    }
    uv_read_start((uv_stream_t *)&conn->handle, mock_conn_alloc_cb,
                  mock_conn_read_cb);
    if (mock.is_leader && conn->peer != NULL) {
        mock_send_append(conn->peer);
    }
}

static void mock_accept_cb(uv_stream_t *server, int status)
{
    (void)server;
    if (status != 0) {
        return;
    }
    struct mock_conn *conn = calloc(1, sizeof(*conn));
    if (conn == NULL) {
        return;
    }
    conn->handle.data = conn;
    if (uv_tcp_init(mock.loop, &conn->handle) != 0) {
        free(conn);
        return;
    }
    if (uv_accept(server, (uv_stream_t *)&conn->handle) != 0) {
        mock_close_conn(conn);
        return;
    }
    conn->connected = true;
    conn->next = mock.conns;
    mock.conns = conn;
    uv_read_start((uv_stream_t *)&conn->handle, mock_conn_alloc_cb,
                  mock_conn_read_cb);
}

static void mock_start_connect(struct mock_peer *peer)
{
    if (peer->conn != NULL) {
        return;
    }
    struct mock_conn *conn = calloc(1, sizeof(*conn));
    if (conn == NULL) {
        return;
    }
    conn->peer = peer;
    conn->handle.data = conn;
    if (uv_tcp_init(mock.loop, &conn->handle) != 0) {
        free(conn);
        return;
    }
    struct sockaddr_in sa;
    memset(&sa, 0, sizeof(sa));
    if (uv_ip4_addr(peer->host, peer->raft_port, &sa) != 0) {
        mock_close_conn(conn);
        return;
    }
    conn->next = mock.conns;
    mock.conns = conn;
    peer->conn = conn;
    int rv = uv_tcp_connect(&conn->connect_req, &conn->handle,
                            (const struct sockaddr *)&sa, mock_connect_cb);
    if (rv != 0) {
        mock_close_conn(conn);
    }
}

static void mock_ensure_connections(void)
{
    if (!mock.multi || !mock.is_leader) {
        return;
    }
    for (unsigned i = 0; i < mock.n_peers; i++) {
        if (mock.peers[i].id == mock.own_id) {
            continue;
        }
        if (mock.peers[i].conn == NULL) {
            mock_start_connect(&mock.peers[i]);
        }
    }
}

/* Message type 1: AppendEntries-like frame. */
static void mock_send_append(struct mock_peer *peer)
{
    if (peer == NULL || peer->conn == NULL || !peer->conn->connected) {
        return;
    }
    raft_index first = peer->match_index + 1;
    if (first < 1) {
        first = 1;
    }
    /* Send entries after match_index, bounded per message. */
    unsigned n_entries = 0;
    size_t entries_bytes = 0;
    for (struct mock_entry *e = mock.entries_head; e != NULL; e = e->next) {
        if (e->index < first) {
            continue;
        }
        if (n_entries >= 32 || entries_bytes > 4u * 1024u * 1024u) {
            break;
        }
        n_entries++;
        entries_bytes += 21 + (size_t)e->len;
    }
    if (n_entries == 0 && first <= mock.last_index) {
        /* This can happen if the peer is behind but the entry list is weird;
         * still send a commit-only frame below. */
    }
    size_t plen = 1 + 8 + 8 + 8 + 8 + 8 + 4 + entries_bytes;
    unsigned char *payload = raft_malloc(plen);
    if (payload == NULL) {
        return;
    }
    unsigned char *p = payload;
    mock_put_u8(&p, 1);
    mock_put_u64(&p, (uint64_t)mock.term);
    mock_put_u64(&p, (uint64_t)mock.leader_id);
    mock_put_u64(&p, (uint64_t)(first > 1 ? first - 1 : 0));
    mock_put_u64(&p, (uint64_t)0); /* prev term: simplified, not checked */
    mock_put_u64(&p, (uint64_t)mock.commit_index);
    mock_put_u32(&p, n_entries);
    unsigned sent = 0;
    for (struct mock_entry *e = mock.entries_head; e != NULL; e = e->next) {
        if (e->index < first) {
            continue;
        }
        if (sent >= n_entries) {
            break;
        }
        mock_put_u64(&p, (uint64_t)e->index);
        mock_put_u64(&p, (uint64_t)e->term);
        mock_put_u8(&p, e->is_barrier ? 1 : 0);
        mock_put_u32(&p, e->len);
        if (e->len > 0) {
            memcpy(p, e->data, e->len);
            p += e->len;
        }
        sent++;
    }
    mock_send_frame(peer->conn, payload, (size_t)(p - payload));
    raft_free(payload);
}

/* Message type 2: ACK from follower. */
static void mock_send_ack(struct mock_conn *conn,
                          raft_term term,
                          raft_index match_index,
                          bool success)
{
    unsigned char payload[1 + 8 + 8 + 1];
    unsigned char *p = payload;
    mock_put_u8(&p, 2);
    mock_put_u64(&p, (uint64_t)term);
    mock_put_u64(&p, (uint64_t)match_index);
    mock_put_u8(&p, success ? 1 : 0);
    mock_send_frame(conn, payload, sizeof(payload));
}

static void mock_handle_append(const unsigned char *payload, size_t plen)
{
    if (plen < 1) {
        return;
    }
    if (payload[0] == 2) {
        /* ACK: leader updates peer match index and commits. */
        if (plen < 1 + 8 + 8 + 1 || !mock.multi || !mock.is_leader) {
            return;
        }
        raft_term term = (raft_term)mock_get_u64(payload + 1);
        raft_index match_index = (raft_index)mock_get_u64(payload + 9);
        bool success = payload[17] != 0;
        if (!success || term != mock.term) {
            return;
        }
        /* Find the source connection's peer. */
        struct mock_conn *conn = NULL;
        /* The caller gives us only payload; the connection is tracked by
         * matching match_index?  Instead ACK handling happens in
         * mock_handle_append_conn via a thread-local pointer (see below). */
        (void)conn;
        return;
    }
    if (payload[0] != 1) {
        return;
    }
    if (plen < 1 + 8 + 8 + 8 + 8 + 8 + 4) {
        return;
    }
    const unsigned char *p = payload + 1;
    raft_term term = (raft_term)mock_get_u64(p);
    p += 8;
    raft_id leader_id = (raft_id)mock_get_u64(p);
    p += 8;
    raft_index prev_index = (raft_index)mock_get_u64(p);
    p += 8;
    (void)mock_get_u64(p); /* prev_term */
    p += 8;
    raft_index leader_commit = (raft_index)mock_get_u64(p);
    p += 8;
    uint32_t n_entries = mock_get_u32(p);
    p += 4;

    if (term < mock.term) {
        detsim_oracle_raft_term_regression = 1;
        return;
    }
    if (leader_id != 0 && mock.is_leader &&
        (term > mock.term || leader_id != mock.own_id)) {
        unsigned short old_state = mock.owner != NULL ? mock.owner->state
                                                       : RAFT_LEADER;
        mock.term = term;
        mock.leader_id = leader_id;
        mock.is_leader = false;
        if (mock.owner != NULL) {
            mock.owner->current_term = term;
            mock.owner->state = RAFT_FOLLOWER;
            if (mock.state_cb != NULL && old_state != RAFT_FOLLOWER) {
                mock.state_cb(mock.owner, old_state, RAFT_FOLLOWER);
            }
        }
        if (mock.last_index > mock.commit_index) {
            mock_fail_and_truncate(mock.commit_index);
        }
    } else if (leader_id != 0 && !mock.is_leader &&
               term == mock.term && mock.leader_id != 0 &&
               leader_id != mock.leader_id) {
        detsim_oracle_raft_leader_conflict = 1;
    }
    if (term > mock.term) {
        mock.term = term;
        if (mock.owner != NULL) {
            mock.owner->current_term = term;
        }
    }
    if (leader_id != 0) {
        mock.leader_id = leader_id;
    }
    if (!mock.is_leader) {
        /* Static-leader follower: store all entries we do not have yet. */
        for (uint32_t i = 0; i < n_entries; i++) {
            if ((size_t)(p - payload) + 8 + 8 + 1 + 4 > plen) {
                break;
            }
            raft_index index = (raft_index)mock_get_u64(p);
            p += 8;
            raft_term eterm = (raft_term)mock_get_u64(p);
            p += 8;
            bool is_barrier = (*p++) != 0;
            uint32_t elen = mock_get_u32(p);
            p += 4;
            if ((size_t)(p - payload) + elen > plen) {
                break;
            }
            struct mock_entry *existing = mock_find_entry(index);
            if (existing == NULL && index != mock.last_index + 1) {
                detsim_oracle_raft_append_gap = 1;
                p += elen;
                continue;
            }
            if (existing != NULL) {
                if (existing->term != eterm ||
                    existing->is_barrier != is_barrier ||
                    existing->len != elen ||
                    (elen > 0 &&
                     (existing->data == NULL ||
                      memcmp(existing->data, p, elen) != 0))) {
                    detsim_oracle_raft_log_conflict = 1;
                }
            }
            if (existing == NULL && index == mock.last_index + 1) {
                struct mock_entry *e = raft_calloc(1, sizeof(*e));
                if (e == NULL) {
                    break;
                }
                e->index = index;
                e->term = eterm;
                e->is_barrier = is_barrier;
                e->len = elen;
                if (elen > 0) {
                    e->data = raft_malloc(elen);
                    if (e->data == NULL) {
                        raft_free(e);
                        break;
                    }
                    memcpy(e->data, p, elen);
                }
                if (mock.entries_tail != NULL) {
                    mock.entries_tail->next = e;
                } else {
                    mock.entries_head = e;
                }
                mock.entries_tail = e;
                mock.last_index = index;
                if (mock.owner != NULL) {
                    mock.owner->last_stored = index;
                }
            }
            p += elen;
        }
        if (leader_commit > mock.commit_index) {
            raft_index upto = leader_commit;
            if (upto > mock.last_index) {
                upto = mock.last_index;
            }
            if (upto > mock.commit_index) {
                mock.commit_index = upto;
                if (mock.owner != NULL) {
                    mock.owner->commit_index = upto;
                }
                mock_mark_committed(upto);
                mock_queue_committed_applies();
            }
        }
        /* ACK is sent by the connection-aware wrapper; see below. */
        (void)prev_index;
    }
}

/* The ACK path needs the receiving connection to send a reply.  We therefore
 * use a second, connection-aware dispatcher instead of the placeholder above. */
static struct mock_conn *mock_current_conn;

static void mock_handle_frame(struct mock_conn *conn,
                              const unsigned char *payload,
                              size_t plen)
{
    mock_current_conn = conn;
    if (plen >= 1 && payload[0] == 2) {
        if (plen < 18 || !mock.multi || !mock.is_leader) {
            return;
        }
        raft_term term = (raft_term)mock_get_u64(payload + 1);
        raft_index match_index = (raft_index)mock_get_u64(payload + 9);
        bool success = payload[17] != 0;
        if (!success || term != mock.term) {
            return;
        }
        struct mock_conn *source = mock_current_conn;
        struct mock_peer *peer = source != NULL ? source->peer : NULL;
        if (peer == NULL) {
            return;
        }
        if (match_index > peer->match_index) {
            peer->match_index = match_index;
        }
        raft_index old_commit = mock.commit_index;
        mock_update_commit();
        /* Only send again when unacknowledged entries remain; an ACK for an
         * already committed entry must not trigger an infinite ACK/Append
         * ping-pong.  mock_update_commit() already notifies peers when the
         * commit index advances. */
        if (peer->match_index < mock.last_index &&
            mock.commit_index == old_commit) {
            mock_send_append(peer);
        }
    } else if (plen >= 1 && payload[0] == 1) {
        struct mock_conn *source = mock_current_conn;
        mock_handle_append(payload, plen);
        if (source != NULL && !source->closing) {
            mock_send_ack(source, mock.term, mock.last_index, true);
        }
    } else if (plen >= 1 + 8 + 8 + 8 && payload[0] == 3) {
        /* Simplified transfer: the old leader asks this follower to take over.
         * The target already has all committed entries (checked by the old
         * leader before sending). */
        raft_term new_term = (raft_term)mock_get_u64(payload + 1);
        raft_id target = (raft_id)mock_get_u64(payload + 9);
        raft_index commit = (raft_index)mock_get_u64(payload + 17);
        if (mock.owner != NULL && target == mock.own_id &&
            !mock.is_leader) {
            unsigned short old_state = mock.owner->state;
            mock.term = new_term;
            mock.owner->current_term = new_term;
            mock.leader_id = target;
            mock.is_leader = true;
            mock.owner->state = RAFT_LEADER;
            /* Entries beyond the old leader's commit index may not be on all
             * nodes.  They were never committed, so discard them on takeover. */
            if (mock.last_index > commit) {
                mock_fail_and_truncate(commit);
            }
            if (commit > mock.commit_index) {
                raft_index upto = commit;
                if (upto > mock.last_index) {
                    upto = mock.last_index;
                }
                if (upto > mock.commit_index) {
                    mock.commit_index = upto;
                    mock.owner->commit_index = upto;
                    mock_mark_committed(upto);
                    mock_queue_committed_applies();
                }
            }
            for (unsigned i = 0; i < mock.n_peers; i++) {
                mock.peers[i].match_index =
                    mock.peers[i].id == mock.own_id ? mock.last_index : 0;
            }
            if (mock.state_cb != NULL && old_state != RAFT_LEADER) {
                mock.state_cb(mock.owner, old_state, RAFT_LEADER);
            }
            mock_ensure_connections();
            mock_queue_connect_retry();
        }
    }
    mock_current_conn = NULL;
}

/* Redefine the callback to call the connection-aware handler. */
static void mock_conn_dispatch(struct mock_conn *conn,
                               const unsigned char *payload,
                               size_t plen)
{
    mock_handle_frame(conn, payload, plen);
}

/* Replace parser call site by using this wrapper name. */
static void mock_parse_frame(struct mock_conn *conn,
                             const unsigned char *payload,
                             size_t plen)
{
    mock_conn_dispatch(conn, payload, plen);
}

/* ------------------------------------------------------------------ */
/* Job queue / init                                                    */
/* ------------------------------------------------------------------ */

static void mock_timer_close_cb(uv_handle_t *handle)
{
    free(handle->data);
}

static void mock_timer_cb(uv_timer_t *handle)
{
    struct mock_timer *timer = (struct mock_timer *)handle->data;
    struct raft_timer *req = timer->request;
    if (timer->repeat == 0) {
        uv_timer_stop(handle);
    }
    if (req != NULL && req->cb != NULL) {
        req->cb(req);
    }
}

int raft_uv_init(struct raft_io *io,
                 struct uv_loop_s *loop,
                 const char *dir,
                 struct raft_uv_transport *transport)
{
    (void)dir;
    (void)transport;
    memset(&mock, 0, sizeof(mock));
    mock.loop = loop;
    mock.io = io;
    io->version = 3;
    io->impl = loop;
    io->data = &mock;
    io->errmsg[0] = '\0';
    io->async_work = detsim_raft_async_work;
    mock.idle_initialized = false;
    mock.idle_running = false;
    mock.last_index = 0;
    mock.leader_id = 0;
    mock.own_id = 0;
    mock.multi = false;
    mock.is_leader = false;
    mock.term = 1;
    return 0;
}

static void mock_close_network(void)
{
    if (mock.retry_timer_initialized) {
        uv_timer_stop(&mock.retry_timer);
        if (!uv_is_closing((uv_handle_t *)&mock.retry_timer)) {
            uv_close((uv_handle_t *)&mock.retry_timer, NULL);
        }
        mock.retry_timer_initialized = false;
    }
    if (mock.listener_initialized) {
        uv_close((uv_handle_t *)&mock.listener, NULL);
        mock.listener_initialized = false;
    }
    struct mock_conn *conn = mock.conns;
    while (conn != NULL) {
        struct mock_conn *next = conn->next;
        if (!conn->closing) {
            conn->closing = true;
            conn->connected = false;
            uv_close((uv_handle_t *)&conn->handle, mock_conn_close_cb);
        }
        conn = next;
    }
    mock.conns = NULL;
}

void raft_uv_close(struct raft_io *io)
{
    (void)io;
    if (mock.idle_initialized) {
        if (mock.idle_running) {
            uv_idle_stop(&mock.idle);
            mock.idle_running = false;
        }
        if (!uv_is_closing((uv_handle_t *)&mock.idle)) {
            uv_close((uv_handle_t *)&mock.idle, NULL);
        }
        mock.idle_initialized = false;
    }
    mock_close_network();
}

void raft_uv_set_block_size(struct raft_io *io, size_t size)
{
    (void)io;
    (void)size;
}

void raft_uv_set_segment_size(struct raft_io *io, size_t size)
{
    (void)io;
    (void)size;
}

int raft_uv_set_snapshot_compression(struct raft_io *io, bool compressed)
{
    (void)io;
    (void)compressed;
    return 0;
}

void raft_uv_set_connect_retry_delay(struct raft_io *io, unsigned msecs)
{
    (void)io;
    (void)msecs;
}

void raft_uv_set_auto_recovery(struct raft_io *io, bool flag)
{
    (void)io;
    (void)flag;
}

int detsim_raft_async_work(struct raft_io *io,
                           struct raft_io_async_work *req,
                           raft_io_async_work_cb cb)
{
    (void)io;
    if (req == NULL || req->work == NULL || cb == NULL) {
        return RAFT_INVALID;
    }
    req->cb = cb;
    struct mock_job *job = raft_calloc(1, sizeof(*job));
    if (job == NULL) {
        return RAFT_NOMEM;
    }
    job->kind = MOCK_JOB_ASYNC_WORK;
    job->async_work = req;
    mock_queue_job(job);
    return RAFT_OK;
}

/* ------------------------------------------------------------------ */
/* Peer parsing / public setup                                         */
/* ------------------------------------------------------------------ */

static bool mock_parse_host_port(const char *text, char *host, size_t host_cap,
                                 uint16_t *port)
{
    const char *colon = strrchr(text, ':');
    if (colon == NULL || colon == text) {
        return false;
    }
    size_t hlen = (size_t)(colon - text);
    if (hlen >= host_cap) {
        return false;
    }
    memcpy(host, text, hlen);
    host[hlen] = '\0';
    long p = strtol(colon + 1, NULL, 10);
    if (p <= 0 || p > 65535) {
        return false;
    }
    *port = (uint16_t)p;
    return true;
}

void detsim_raft_set_peers(const char *spec)
{
    if (spec == NULL || spec[0] == '\0') {
        return;
    }
    char *copy = strdup(spec);
    if (copy == NULL) {
        return;
    }
    mock.n_peers = 0;
    char *save = NULL;
    for (char *item = strtok_r(copy, ",", &save); item != NULL;
         item = strtok_r(NULL, ",", &save)) {
        while (*item == ' ' || *item == '\t') {
            item++;
        }
        char *at = strchr(item, '@');
        char *addr = item;
        raft_id id = 0;
        if (at != NULL) {
            *at = '\0';
            id = (raft_id)strtoull(item, NULL, 10);
            addr = at + 1;
        }
        if (id == 0 || mock.n_peers >= MOCK_MAX_PEERS) {
            continue;
        }
        struct mock_peer *peer = &mock.peers[mock.n_peers];
        char host[64];
        uint16_t port = 0;
        if (!mock_parse_host_port(addr, host, sizeof(host), &port)) {
            continue;
        }
        memset(peer, 0, sizeof(*peer));
        peer->id = id;
        strncpy(peer->host, host, sizeof(peer->host) - 1);
        peer->client_port = port;
        if ((unsigned)port + MOCK_RAFT_PORT_OFFSET > 65535) {
            peer->raft_port = (uint16_t)(port - MOCK_RAFT_PORT_OFFSET);
        } else {
            peer->raft_port = (uint16_t)(port + MOCK_RAFT_PORT_OFFSET);
        }
        mock.n_peers++;
    }
    free(copy);
    if (mock.n_peers > 1) {
        mock.multi = true;
        mock.leader_id = 1;
        mock.term = 1;
    }
}

/* ------------------------------------------------------------------ */
/* Raft API                                                            */
/* ------------------------------------------------------------------ */

int raft_init(struct raft *r,
              struct raft_io *io,
              struct raft_fsm *fsm,
              raft_id id,
              const char *address)
{
    if (r == NULL || io == NULL || address == NULL || id == 0) {
        return RAFT_INVALID;
    }
    if (mock.owner != NULL && mock.owner != r) {
        return RAFT_CANTCHANGE;
    }
    if (mock.loop == NULL) {
        return RAFT_INVALID;
    }
    memset(r, 0, sizeof(*r));
    r->io = io;
    r->fsm = fsm;
    r->id = id;
    r->address = raft_malloc(strlen(address) + 1);
    if (r->address == NULL) {
        return RAFT_NOMEM;
    }
    strcpy(r->address, address);
    r->state = RAFT_UNAVAILABLE;
    r->current_term = 1;
    r->last_applied = 0;
    r->last_stored = 0;
    r->commit_index = 0;
    raft_configuration_init(&r->configuration);
    raft_configuration_init(&r->configuration_last_snapshot);
    int rv = raft_configuration_add(&r->configuration, id, address, RAFT_VOTER);
    if (rv != 0) {
        raft_free(r->address);
        r->address = NULL;
        return rv;
    }
    mock.owner = r;
    mock.own_id = id;
    mock.leader_id = id;
    mock.last_index = 0;
    mock.started = false;
    mock.state_cb = NULL;
    mock.trace_cb = NULL;
    mock.trace_data = NULL;
    mock.is_leader = false;
    mock.term = 1;
    if (!mock.idle_initialized) {
        rv = uv_idle_init(mock.loop, &mock.idle);
        if (rv != 0) {
            return RAFT_IOERR;
        }
        mock.idle.data = &mock;
        mock.idle_initialized = true;
    }
    return 0;
}

void raft_close(struct raft *r, raft_close_cb cb)
{
    if (r != NULL) {
        r->state = RAFT_UNAVAILABLE;
    }
    if (mock.owner == r) {
        mock.started = false;
    }
    if (cb != NULL) {
        cb(r);
    }
}

void raft_register_state_cb(struct raft *r, raft_state_cb cb)
{
    (void)r;
    mock.state_cb = cb;
}

void raft_register_trace_cb(struct raft *r, raft_trace_cb cb, void *data)
{
    (void)r;
    mock.trace_cb = cb;
    mock.trace_data = data;
}

int raft_bootstrap(struct raft *r, const struct raft_configuration *conf)
{
    if (r == NULL || conf == NULL) {
        return RAFT_INVALID;
    }
    raft_configuration_close(&r->configuration);
    raft_configuration_init(&r->configuration);
    for (unsigned i = 0; i < conf->n; i++) {
        int rv = raft_configuration_add(&r->configuration,
                                        conf->servers[i].id,
                                        conf->servers[i].address,
                                        conf->servers[i].role);
        if (rv != 0) {
            return rv;
        }
    }
    return 0;
}

int raft_recover(struct raft *r, const struct raft_configuration *conf)
{
    return raft_bootstrap(r, conf);
}

static void mock_start_listener(void)
{
    if (mock.listener_initialized) {
        return;
    }
    struct sockaddr_in sa;
    memset(&sa, 0, sizeof(sa));
    if (uv_ip4_addr(mock.own_host, mock.own_raft_port, &sa) != 0) {
        return;
    }
    if (uv_tcp_init(mock.loop, &mock.listener) != 0) {
        return;
    }
    mock.listener.data = &mock;
    if (uv_tcp_bind(&mock.listener, (const struct sockaddr *)&sa, 0) != 0) {
        uv_close((uv_handle_t *)&mock.listener, NULL);
        return;
    }
    int rv = uv_listen((uv_stream_t *)&mock.listener, 16, mock_accept_cb);
    if (rv != 0) {
        uv_close((uv_handle_t *)&mock.listener, NULL);
        return;
    }
    mock.listener_initialized = true;
}

int raft_start(struct raft *r)
{
    if (r == NULL || r != mock.owner || r->state != RAFT_UNAVAILABLE) {
        return RAFT_INVALID;
    }
    mock.started = true;
    mock.multi = mock.n_peers > 1;
    if (!mock.multi) {
        r->state = RAFT_LEADER;
        r->current_term = 1;
        mock.is_leader = true;
        mock.leader_id = r->id;
        mock.term = 1;
        mock.n_peers = 1;
        memset(&mock.peers[0], 0, sizeof(mock.peers[0]));
        mock.peers[0].id = r->id;
        strncpy(mock.peers[0].host, "127.0.0.1",
                sizeof(mock.peers[0].host) - 1);
        if (mock.state_cb != NULL) {
            mock.state_cb(r, RAFT_UNAVAILABLE, RAFT_LEADER);
        }
        return RAFT_OK;
    }

    /* Rebuild the configuration from the fixed peer list. */
    raft_configuration_close(&r->configuration);
    raft_configuration_init(&r->configuration);
    for (unsigned i = 0; i < mock.n_peers; i++) {
        char addr[96];
        snprintf(addr, sizeof(addr), "%s:%u", mock.peers[i].host,
                 mock.peers[i].client_port);
        int rv = raft_configuration_add(&r->configuration, mock.peers[i].id,
                                        addr, RAFT_VOTER);
        if (rv != 0) {
            return rv;
        }
    }
    /* Determine own host/port. */
    uint16_t own_port = 0;
    if (!mock_parse_host_port(r->address, mock.own_host,
                              sizeof(mock.own_host), &own_port)) {
        return RAFT_INVALID;
    }
    mock.own_client_port = own_port;
    mock.own_raft_port = (uint16_t)(own_port + MOCK_RAFT_PORT_OFFSET);
    if ((unsigned)own_port + MOCK_RAFT_PORT_OFFSET > 65535) {
        mock.own_raft_port = (uint16_t)(own_port - MOCK_RAFT_PORT_OFFSET);
    }
    mock.is_leader = (r->id == mock.leader_id);
    if (mock.is_leader) {
        r->state = RAFT_LEADER;
    } else {
        r->state = RAFT_FOLLOWER;
    }
    r->current_term = mock.term;
    mock.term = mock.term;
    if (mock.state_cb != NULL) {
        mock.state_cb(r, RAFT_UNAVAILABLE, r->state);
    }
    mock_start_listener();
    if (mock.is_leader) {
        mock_ensure_connections();
        mock_queue_connect_retry();
    }
    return RAFT_OK;
}

void raft_set_election_timeout(struct raft *r, unsigned msecs) { (void)r; (void)msecs; }
void raft_set_heartbeat_timeout(struct raft *r, unsigned msecs) { (void)r; (void)msecs; }
void raft_set_install_snapshot_timeout(struct raft *r, unsigned msecs) { (void)r; (void)msecs; }
void raft_set_snapshot_threshold(struct raft *r, unsigned n) { (void)r; (void)n; }
void raft_set_pre_vote(struct raft *r, bool enabled) { (void)r; (void)enabled; }
void raft_set_snapshot_trailing(struct raft *r, unsigned n) { (void)r; (void)n; }
void raft_set_snapshot_trailing_strategy(struct raft *r, int strategy) { (void)r; (void)strategy; }
void raft_set_max_catch_up_rounds(struct raft *r, unsigned n) { (void)r; (void)n; }
void raft_set_max_catch_up_round_duration(struct raft *r, unsigned msecs) { (void)r; (void)msecs; }

int raft_state(struct raft *r)
{
    return r == NULL ? RAFT_UNAVAILABLE : (int)r->state;
}

int raft_io_describe_last_entry(struct raft_io *io,
                                raft_index *index,
                                raft_term *term)
{
    (void)io;
    if (index != NULL) *index = mock.last_index;
    if (term != NULL) *term = mock.term;
    return 0;
}

static const char *mock_leader_address(void)
{
    for (unsigned i = 0; i < mock.n_peers; i++) {
        if (mock.peers[i].id == mock.leader_id) {
            static char addr[96];
            snprintf(addr, sizeof(addr), "%s:%u", mock.peers[i].host,
                     mock.peers[i].client_port);
            return addr;
        }
    }
    return NULL;
}

void raft_leader(struct raft *r, raft_id *id, const char **address)
{
    if (r == NULL || r->state == RAFT_UNAVAILABLE) {
        if (id != NULL) *id = 0;
        if (address != NULL) *address = NULL;
        return;
    }
    if (id != NULL) *id = mock.leader_id;
    if (address != NULL) {
        if (mock.leader_id == r->id) {
            *address = r->address;
        } else {
            *address = mock_leader_address();
        }
    }
}

raft_index raft_last_index(struct raft *r)
{
    (void)r;
    return mock.last_index;
}

raft_index raft_last_applied(struct raft *r)
{
    return r == NULL ? 0 : r->last_applied;
}

/* Discard entries after keep, failing any leader-side proposals that were
 * never committed.  Followers have no pending request on these entries. */
static void mock_fail_and_truncate(raft_index keep)
{
    struct mock_entry *e = mock.entries_head;
    struct mock_entry *prev = NULL;
    while (e != NULL && e->index <= keep) {
        prev = e;
        e = e->next;
    }
    if (prev != NULL) {
        prev->next = NULL;
    } else {
        mock.entries_head = NULL;
    }
    mock.entries_tail = prev;
    while (e != NULL) {
        struct mock_entry *next = e->next;
        if (e->req_kind == 1 && e->apply_req != NULL) {
            struct mock_job *job = raft_calloc(1, sizeof(*job));
            if (job != NULL) {
                job->kind = MOCK_JOB_FAIL_APPLY;
                job->fail_apply = e->apply_req;
                mock_queue_job(job);
            }
        } else if (e->req_kind == 2 && e->barrier_req != NULL) {
            struct mock_job *job = raft_calloc(1, sizeof(*job));
            if (job != NULL) {
                job->kind = MOCK_JOB_FAIL_BARRIER;
                job->fail_barrier = e->barrier_req;
                mock_queue_job(job);
            }
        }
        if (e->data != NULL) {
            raft_free(e->data);
        }
        raft_free(e);
        e = next;
    }
    mock.last_index = keep;
    if (mock.owner != NULL) {
        mock.owner->last_stored = keep;
    }
}

static struct mock_entry *mock_append_entry(bool is_barrier,
                                            unsigned char *data,
                                            uint32_t len,
                                            raft_term term)
{
    struct mock_entry *e = raft_calloc(1, sizeof(*e));
    if (e == NULL) {
        return NULL;
    }
    e->index = ++mock.last_index;
    e->term = term;
    e->is_barrier = is_barrier;
    e->data = data;
    e->len = len;
    if (mock.entries_tail != NULL) {
        mock.entries_tail->next = e;
    } else {
        mock.entries_head = e;
    }
    mock.entries_tail = e;
    if (mock.owner != NULL) {
        mock.owner->last_stored = e->index;
    }
    return e;
}

int raft_apply(struct raft *r,
               struct raft_apply *req,
               const struct raft_buffer bufs[],
               const unsigned n,
               raft_apply_cb cb)
{
    if (r == NULL || r != mock.owner || r->state != RAFT_LEADER) {
        return RAFT_NOTLEADER;
    }
    if (req == NULL || bufs == NULL || n != 1 || cb == NULL) {
        return RAFT_INVALID;
    }
    struct mock_entry *e = mock_append_entry(false,
                                             (unsigned char *)bufs[0].base,
                                             (uint32_t)bufs[0].len,
                                             mock.term);
    if (e == NULL) {
        return RAFT_NOMEM;
    }
    e->req_kind = 1;
    e->apply_req = req;
    req->index = e->index;
    req->cb = cb;
    mock_ensure_connections();
    for (unsigned i = 0; i < mock.n_peers; i++) {
        if (mock.peers[i].id != mock.own_id && mock.peers[i].conn != NULL &&
            mock.peers[i].conn->connected) {
            mock_send_append(&mock.peers[i]);
        }
    }
    mock_update_commit();
    if (!mock.multi) {
        /* single node commits immediately; same as above */
    }
    return RAFT_OK;
}

int raft_barrier(struct raft *r, struct raft_barrier *req, raft_barrier_cb cb)
{
    if (r == NULL || r != mock.owner || r->state != RAFT_LEADER) {
        return RAFT_NOTLEADER;
    }
    if (req == NULL || cb == NULL) {
        return RAFT_INVALID;
    }
    struct mock_entry *e = mock_append_entry(true, NULL, 0, mock.term);
    if (e == NULL) {
        return RAFT_NOMEM;
    }
    e->req_kind = 2;
    e->barrier_req = req;
    req->index = e->index;
    req->cb = cb;
    mock_ensure_connections();
    for (unsigned i = 0; i < mock.n_peers; i++) {
        if (mock.peers[i].id != mock.own_id && mock.peers[i].conn != NULL &&
            mock.peers[i].conn->connected) {
            mock_send_append(&mock.peers[i]);
        }
    }
    mock_update_commit();
    return RAFT_OK;
}

int raft_timer_start(struct raft *r,
                     struct raft_timer *req,
                     uint64_t timeout,
                     uint64_t repeat,
                     raft_timer_cb cb)
{
    if (r == NULL || r != mock.owner || req == NULL || cb == NULL) {
        return RAFT_INVALID;
    }
    if (req->handle != NULL) {
        raft_timer_stop(r, req);
    }
    struct mock_timer *timer = raft_calloc(1, sizeof(*timer));
    if (timer == NULL) {
        return RAFT_NOMEM;
    }
    int rv = uv_timer_init(mock.loop, &timer->handle);
    if (rv != 0) {
        raft_free(timer);
        return RAFT_IOERR;
    }
    timer->handle.data = timer;
    timer->request = req;
    timer->repeat = repeat;
    req->handle = timer;
    req->cb = cb;
    rv = uv_timer_start(&timer->handle, mock_timer_cb, timeout, repeat);
    if (rv != 0) {
        req->handle = NULL;
        struct mock_timer *to_free = timer;
        uv_close((uv_handle_t *)&to_free->handle, mock_timer_close_cb);
        return RAFT_IOERR;
    }
    return RAFT_OK;
}

int raft_timer_stop(struct raft *r, struct raft_timer *req)
{
    (void)r;
    if (req == NULL || req->handle == NULL) {
        return RAFT_OK;
    }
    struct mock_timer *timer = (struct mock_timer *)req->handle;
    req->handle = NULL;
    uv_timer_stop(&timer->handle);
    uv_close((uv_handle_t *)&timer->handle, mock_timer_close_cb);
    return RAFT_OK;
}

void raft_configuration_init(struct raft_configuration *c)
{
    if (c != NULL) {
        c->servers = NULL;
        c->n = 0;
    }
}

void raft_configuration_close(struct raft_configuration *c)
{
    if (c == NULL) return;
    for (unsigned i = 0; i < c->n; i++) {
        raft_free(c->servers[i].address);
    }
    raft_free(c->servers);
    c->servers = NULL;
    c->n = 0;
}

int raft_configuration_add(struct raft_configuration *c,
                           raft_id id,
                           const char *address,
                           int role)
{
    if (c == NULL || address == NULL || id == 0) return RAFT_INVALID;
    if (role != RAFT_VOTER && role != RAFT_STANDBY && role != RAFT_SPARE)
        return RAFT_BADROLE;
    for (unsigned i = 0; i < c->n; i++) {
        if (c->servers[i].id == id) return RAFT_DUPLICATEID;
        if (strcmp(c->servers[i].address, address) == 0)
            return RAFT_DUPLICATEADDRESS;
    }
    struct raft_server *servers = raft_realloc(
        c->servers, sizeof(*servers) * (size_t)(c->n + 1));
    if (servers == NULL) return RAFT_NOMEM;
    c->servers = servers;
    char *copy = raft_malloc(strlen(address) + 1);
    if (copy == NULL) return RAFT_NOMEM;
    strcpy(copy, address);
    c->servers[c->n].id = id;
    c->servers[c->n].address = copy;
    c->servers[c->n].role = role;
    c->n++;
    return RAFT_OK;
}

/* Membership changes are outside the simplified fixed three-server model. */
int raft_add(struct raft *r, struct raft_change *req, raft_id id,
             const char *address, raft_change_cb cb)
{
    (void)r; (void)req; (void)id; (void)address; (void)cb;
    return RAFT_NOTLEADER;
}

int raft_assign(struct raft *r, struct raft_change *req, raft_id id, int role,
                raft_change_cb cb)
{
    (void)r; (void)req; (void)id; (void)role; (void)cb;
    return RAFT_NOTLEADER;
}

int raft_remove(struct raft *r, struct raft_change *req, raft_id id,
                raft_change_cb cb)
{
    (void)r; (void)req; (void)id; (void)cb;
    return RAFT_NOTLEADER;
}

int raft_transfer(struct raft *r, struct raft_transfer *req, raft_id id,
                  raft_transfer_cb cb)
{
    if (r == NULL || r != mock.owner || req == NULL || cb == NULL ||
        r->state != RAFT_LEADER) {
        return RAFT_NOTLEADER;
    }
    if (!mock.multi) {
        return RAFT_NOTFOUND;
    }
    struct mock_peer *peer = NULL;
    if (id == 0) {
        for (unsigned i = 0; i < mock.n_peers; i++) {
            if (mock.peers[i].id != mock.own_id) {
                peer = &mock.peers[i];
                break;
            }
        }
    } else {
        for (unsigned i = 0; i < mock.n_peers; i++) {
            if (mock.peers[i].id == id) {
                peer = &mock.peers[i];
                break;
            }
        }
    }
    if (peer == NULL || peer->conn == NULL || !peer->conn->connected) {
        return RAFT_NOTFOUND;
    }
    /* The target must have every committed entry.  Uncommitted proposals on
     * the old leader are failed asynchronously below. */
    if (peer->match_index < mock.commit_index) {
        return RAFT_BUSY;
    }
    raft_term new_term = mock.term + 1;
    unsigned char payload[1 + 8 + 8 + 8];
    unsigned char *p = payload;
    mock_put_u8(&p, 3);
    mock_put_u64(&p, (uint64_t)new_term);
    mock_put_u64(&p, (uint64_t)peer->id);
    mock_put_u64(&p, (uint64_t)mock.commit_index);
    mock_send_frame(peer->conn, payload, sizeof(payload));

    unsigned short old_state = r->state;
    mock.term = new_term;
    r->current_term = new_term;
    mock.leader_id = peer->id;
    mock.is_leader = false;
    r->state = RAFT_FOLLOWER;
    if (mock.state_cb != NULL && old_state != RAFT_FOLLOWER) {
        mock.state_cb(r, old_state, RAFT_FOLLOWER);
    }
    /* A leader that steps down fails all uncommitted proposals; committed
     * entries stay and may still finish their local apply. */
    if (mock.last_index > mock.commit_index) {
        mock_fail_and_truncate(mock.commit_index);
    }
    struct mock_job *job = raft_calloc(1, sizeof(*job));
    if (job == NULL) {
        cb(req);
        return RAFT_OK;
    }
    req->cb = cb;
    job->kind = MOCK_JOB_TRANSFER_CB;
    job->transfer.request = req;
    job->transfer.cb = cb;
    mock_queue_job(job);
    return RAFT_OK;
}

void *raft_malloc(size_t size) { return malloc(size); }
void raft_free(void *ptr) { free(ptr); }
void *raft_calloc(size_t nmemb, size_t size) { return calloc(nmemb, size); }
void *raft_realloc(void *ptr, size_t size) { return realloc(ptr, size); }
void *raft_aligned_alloc(size_t alignment, size_t size)
{
    void *ptr = NULL;
    if (posix_memalign(&ptr, alignment, size) != 0) return NULL;
    return ptr;
}
void raft_aligned_free(size_t alignment, void *ptr)
{
    (void)alignment;
    free(ptr);
}

const char *raft_strerror(int errnum)
{
    switch (errnum) {
        case RAFT_OK: return "success";
        case RAFT_NOTLEADER: return "not leader";
        case RAFT_NOMEM: return "out of memory";
        case RAFT_INVALID: return "invalid argument";
        case RAFT_BUSY: return "busy";
        case RAFT_CANCELED: return "canceled";
        default: return "raft error";
    }
}

const char *raft_errmsg(struct raft *r)
{
    if (r != NULL && r->errmsg[0] != '\0') return r->errmsg;
    return mock.errmsg[0] ? mock.errmsg : "mock raft";
}

int raft_version_number(void) { return RAFT_VERSION_NUMBER; }

unsigned long long raft_digest(const char *text, unsigned long long n)
{
    unsigned long long hash = 1469598103934665603ULL;
    for (const unsigned char *p = (const unsigned char *)text; p && *p; p++) {
        hash ^= (unsigned long long)*p;
        hash *= 1099511628211ULL;
    }
    hash ^= n;
    hash *= 1099511628211ULL;
    return hash;
}

/*
 * The following transport entry points are kept for link compatibility with
 * dqlite's server initialisation.  Raft traffic itself uses the mini transport
 * above.
 */
int transportDefaultConnect(void *arg, const char *address, int *fd)
{
    (void)arg;
    char host[64];
    const char *colon = strrchr(address, ':');
    if (colon == NULL || (size_t)(colon - address) >= sizeof(host))
        return RAFT_NOCONNECTION;
    memcpy(host, address, (size_t)(colon - address));
    host[colon - address] = '\0';
    int port = atoi(colon + 1);
    if (port <= 0 || port > 65535) return RAFT_NOCONNECTION;
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, host, &addr.sin_addr) != 1)
        return RAFT_NOCONNECTION;
    int s = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (s < 0) return RAFT_NOCONNECTION;
    if (connect(s, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(s);
        return RAFT_NOCONNECTION;
    }
    *fd = s;
    return 0;
}

int raftProxyInit(struct raft_uv_transport *transport, struct uv_loop_s *loop)
{
    (void)transport;
    (void)loop;
    return 0;
}

void raftProxyClose(struct raft_uv_transport *transport) { (void)transport; }

void raftProxyAccept(struct raft_uv_transport *transport, raft_id id,
                     const char *address, struct uv_stream_s *stream)
{
    (void)transport; (void)id; (void)address; (void)stream;
}

void raftProxySetConnectFunc(struct raft_uv_transport *transport,
                             int (*f)(void *, const char *, int *), void *arg)
{
    (void)transport; (void)f; (void)arg;
}
