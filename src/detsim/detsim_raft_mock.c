/*
 * Minimal single-node Raft mock for deterministic DetSim runs.
 *
 * This file deliberately does not implement consensus, persistence, elections
 * or peer replication. The node is always the sole leader. Log entries are
 * accepted in order and committed/applied asynchronously from a libuv idle
 * callback, preserving the key callback contract used by dqlite's gateway and
 * leader state machines (raft_apply/raft_barrier/async_work never complete on
 * the caller's stack).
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

enum mock_job_kind {
    MOCK_JOB_ASYNC_WORK,
    MOCK_JOB_APPLY,
    MOCK_JOB_BARRIER,
};

struct mock_job {
    struct mock_job *next;
    enum mock_job_kind kind;
    union {
        struct raft_io_async_work *async_work;
        struct {
            struct raft_apply *request;
            struct raft_buffer buffer;
            raft_index index;
        } apply;
        struct {
            struct raft_barrier *request;
            raft_index index;
        } barrier;
    };
};

struct mock_timer {
    uv_timer_t handle;
    struct raft_timer *request;
    uint64_t repeat;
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
};

static struct mock_raft_state mock;

static void mock_idle_cb(uv_idle_t *handle);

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
        case MOCK_JOB_APPLY: {
            int status = RAFT_OK;
            if (r->fsm != NULL && r->fsm->apply != NULL) {
                status = r->fsm->apply(r->fsm, &job->apply.buffer);
            } else {
                status = RAFT_ERROR;
            }
            if (job->apply.buffer.base != NULL) {
                raft_free(job->apply.buffer.base);
            }
            mock.last_index = job->apply.index;
            r->last_applied = job->apply.index;
            r->commit_index = job->apply.index;
            r->last_stored = job->apply.index;
            job->apply.request->cb(job->apply.request, status);
            return 0;
        }
        case MOCK_JOB_BARRIER: {
            mock.last_index = job->barrier.index;
            r->last_applied = job->barrier.index;
            r->commit_index = job->barrier.index;
            r->last_stored = job->barrier.index;
            job->barrier.request->cb(job->barrier.request, RAFT_OK);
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
    return 0;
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
    /* raft_uv_init reset the mock immediately before raft_init. */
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
    mock.last_index = 0;
    mock.started = false;
    mock.state_cb = NULL;
    mock.trace_cb = NULL;
    mock.trace_data = NULL;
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

int raft_start(struct raft *r)
{
    if (r == NULL || r != mock.owner || r->state != RAFT_UNAVAILABLE) {
        return RAFT_INVALID;
    }
    r->state = RAFT_LEADER;
    r->current_term = 1;
    mock.started = true;
    if (mock.state_cb != NULL) {
        mock.state_cb(r, RAFT_UNAVAILABLE, RAFT_LEADER);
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
    if (term != NULL) *term = 1;
    return 0;
}

void raft_leader(struct raft *r, raft_id *id, const char **address)
{
    if (r != NULL && r->state == RAFT_LEADER) {
        if (id != NULL) *id = r->id;
        if (address != NULL) *address = r->address;
    } else {
        if (id != NULL) *id = 0;
        if (address != NULL) *address = NULL;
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
    struct mock_job *job = raft_calloc(1, sizeof(*job));
    if (job == NULL) {
        return RAFT_NOMEM;
    }
    raft_index index = ++mock.last_index;
    req->index = index;
    req->cb = cb;
    job->kind = MOCK_JOB_APPLY;
    job->apply.request = req;
    job->apply.buffer = bufs[0];
    job->apply.index = index;
    r->last_stored = index;
    mock_queue_job(job);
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
    struct mock_job *job = raft_calloc(1, sizeof(*job));
    if (job == NULL) {
        return RAFT_NOMEM;
    }
    raft_index index = ++mock.last_index;
    req->index = index;
    req->cb = cb;
    job->kind = MOCK_JOB_BARRIER;
    job->barrier.request = req;
    job->barrier.index = index;
    r->last_stored = index;
    mock_queue_job(job);
    return RAFT_OK;
}

static void mock_timer_close_cb(uv_handle_t *handle)
{
    raft_free(handle);
}

static void mock_timer_cb(uv_timer_t *handle)
{
    struct mock_timer *timer = (struct mock_timer *)handle;
    struct raft_timer *req = timer->request;
    if (timer->repeat == 0) {
        uv_timer_stop(handle);
    }
    if (req != NULL && req->cb != NULL) {
        req->cb(req);
    }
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

/* Membership changes are outside the minimal single-node mock. */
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
    (void)r; (void)req; (void)id; (void)cb;
    return RAFT_NOTFOUND;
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
 * Transport stubs. DetSim's single-node mock does not carry Raft RPCs; client
 * connections still use the ordinary dqlite gateway wire protocol.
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
