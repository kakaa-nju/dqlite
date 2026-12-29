/*
 * Synchronous-VFS + real-TCP libuv struct raft_io v3 adapter for DetSim.
 *
 * Drives the unmodified upstream src/raft/ state machine on a single libuv
 * event loop with:
 *   - Real POSIX file persistence inside <data_dir> (raft_meta, raft_log,
 *     raft_snap) so DetSim's VFS, CrashRestart (clean + powerloss), and
 *     Caller-PC fault injection work natively.
 *   - Real libuv TCP RPC transport on own_host:(client_port + 1000) using
 *     numeric IPv4 only (zero DNS, zero threads).
 *   - uv_idle FIFO trampoline for ALL async raft_io callbacks (never invokes
 *     callbacks synchronously inside append/send/snapshot_put/snapshot_get/
 *     truncate/async_work).
 */

#include "detsim_raft_io.h"

#include "../lib/assert.h"
#include "../lib/sm.h"
#include "../raft.h"
#include "../raft/configuration.h"
#include "../transport.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/random.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>
#include <uv.h>

/*
 * Read-only observation globals referenced by upstream hooks in src/leader.c,
 * src/query.c, and src/vfs.c. They are sticky witnesses (never reset).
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
volatile uint64_t detsim_oracle_persisted_term;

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

/* ------------------------------------------------------------------ */
/* On-disk format constants                                            */
/* ------------------------------------------------------------------ */

#define META_MAGIC   0x524D4554u /* "RMET" */
#define LOG_MAGIC    0x524C4F47u /* "RLOG" */
#define SNAP_MAGIC   0x52534E50u /* "RSNP" */
#define FORMAT_VER   1u

#define META_SIZE       28u  /* magic(4)+ver(4)+term(8)+vote(8)+crc(4) */
#define LOG_HEADER_SIZE 16u  /* magic(4)+ver(4)+start_index(8) */
#define LOG_REC_HDR     16u  /* term(8)+type(2)+pad(2)+len(4) */
#define SNAP_HDR_SIZE   48u  /* magic(4)+ver(4)+idx(8)+term(8)+cidx(8)+clen(4)+dlen(8)+crc(4) */

#define MAX_RPC_ADDR_LEN   256u
#define MAX_RPC_FRAME_LEN  (64u * 1024u * 1024u)
#define MAX_LOG_ENTRY_LEN  (64u * 1024u * 1024u)
#define MAX_SNAP_BYTES     (256u * 1024u * 1024u)

/* ------------------------------------------------------------------ */
/* Small state machine descriptors for raft_io_{append,truncate}.sm    */
/* ------------------------------------------------------------------ */

enum {
    DIO_SM_START = 0,
    DIO_SM_DONE,
    DIO_SM_FAIL,
    DIO_SM_NR
};

#define DIO_A(x) BITS(DIO_SM_##x)
static const struct sm_conf dio_sm_states[DIO_SM_NR] = {
    [DIO_SM_START] = {
        .name = "START",
        .allowed = DIO_A(DONE) | DIO_A(FAIL),
        .flags = SM_INITIAL,
    },
    [DIO_SM_DONE] = {
        .name = "DONE",
        .allowed = 0,
        .flags = SM_FINAL,
    },
    [DIO_SM_FAIL] = {
        .name = "FAIL",
        .allowed = 0,
        .flags = SM_FINAL | SM_FAILURE,
    },
};

static bool dio_sm_invariant(const struct sm *sm, int prev)
{
    (void)sm;
    (void)prev;
    return true;
}

/* ------------------------------------------------------------------ */
/* Data structures                                                     */
/* ------------------------------------------------------------------ */

enum dio_job_kind {
    DIO_JOB_APPEND = 1,
    DIO_JOB_TRUNCATE,
    DIO_JOB_SEND,
    DIO_JOB_SNAPSHOT_PUT,
    DIO_JOB_SNAPSHOT_GET,
    DIO_JOB_ASYNC_WORK,
    DIO_JOB_CLOSE,
};

struct dio_job {
    struct dio_job *next;
    enum dio_job_kind kind;
    int status;
    union {
        struct {
            struct raft_io_append *req;
            raft_io_append_cb cb;
        } append;
        struct {
            struct raft_io_truncate *req;
        } truncate;
        struct {
            struct raft_io_send *req;
            raft_io_send_cb cb;
        } send;
        struct {
            struct raft_io_snapshot_put *req;
            raft_io_snapshot_put_cb cb;
        } snap_put;
        struct {
            struct raft_io_snapshot_get *req;
            raft_io_snapshot_get_cb cb;
            struct raft_snapshot *snapshot;
        } snap_get;
        struct {
            struct raft_io_async_work *req;
            raft_io_async_work_cb cb;
        } async_work;
    };
};

struct dio_pending_send {
    struct dio_pending_send *next;
    uint8_t *frame;
    size_t len;
    struct raft_io_send *req;
    raft_io_send_cb cb;
};

struct dio_write_req {
    uv_write_t req;
    struct detsim_io *impl;
    uint8_t *frame;
    struct raft_io_send *send_req;
    raft_io_send_cb cb;
};

struct dio_conn {
    uv_tcp_t handle;
    uv_connect_t connect_req;
    struct detsim_io *impl;
    struct dio_peer *peer; /* non-NULL only for outgoing peer connections */
    struct dio_conn *next;
    uint8_t *rbuf;
    size_t rlen;
    size_t rcap;
    bool connecting;
    bool connected;
    bool closing;
};

struct dio_peer {
    struct dio_peer *next;
    char address[128];
    char host[64];
    uint16_t raft_port;
    struct dio_conn *conn;
    struct dio_pending_send *out_head;
    struct dio_pending_send *out_tail;
};

struct dio_timer {
    uv_timer_t handle;
    struct raft_timer *req;
    uint64_t repeat;
    bool closing;
};

struct detsim_io {
    struct raft_io *io;
    uv_loop_t *loop;
    char *dir;
    raft_id id;
    char *address;
    char own_host[64];
    uint16_t own_client_port;
    uint16_t own_raft_port;

    bool initialized;
    bool started;
    bool closing;
    bool closed;
    bool close_cb_fired;
    raft_io_close_cb close_cb;

    /* Idle FIFO trampoline */
    uv_idle_t idle;
    bool idle_init;
    bool idle_running;
    struct dio_job *jobs_head;
    struct dio_job *jobs_tail;

    /* Tick timer */
    uv_timer_t tick_timer;
    bool tick_init;
    raft_io_tick_cb tick_cb;
    raft_io_recv_cb recv_cb;

    /* TCP listener & connections */
    uv_tcp_t listener;
    bool listener_init;
    struct dio_conn *conns;
    struct dio_peer *peers;
    unsigned open_handles; /* tracks handles awaiting uv_close_cb */

    /* Persisted metadata cache */
    raft_term meta_term;
    raft_id meta_vote;
    bool meta_loaded;

    /* Persisted log index -> file byte offset mapping */
    int log_fd;
    raft_index log_start_index;
    uint64_t *log_offsets; /* length log_count + 1 */
    size_t log_count;
    size_t log_cap;
    bool log_has_torn_tail;
    uint64_t last_time_ms;
    uint64_t rng_fallback_ctr;
};

/* ------------------------------------------------------------------ */
/* Little-endian encoding & CRC32 helpers                              */
/* ------------------------------------------------------------------ */

static void put_u16(uint8_t **p, uint16_t v)
{
    (*p)[0] = (uint8_t)(v & 0xffu);
    (*p)[1] = (uint8_t)((v >> 8) & 0xffu);
    *p += 2;
}

static void put_u32(uint8_t **p, uint32_t v)
{
    (*p)[0] = (uint8_t)(v & 0xffu);
    (*p)[1] = (uint8_t)((v >> 8) & 0xffu);
    (*p)[2] = (uint8_t)((v >> 16) & 0xffu);
    (*p)[3] = (uint8_t)((v >> 24) & 0xffu);
    *p += 4;
}

static void put_u64(uint8_t **p, uint64_t v)
{
    for (unsigned i = 0; i < 8; i++) {
        (*p)[i] = (uint8_t)((v >> (8u * i)) & 0xffu);
    }
    *p += 8;
}

static uint16_t get_u16(const uint8_t **p)
{
    uint16_t v = (uint16_t)(*p)[0] | (uint16_t)((uint16_t)(*p)[1] << 8);
    *p += 2;
    return v;
}

static uint32_t get_u32(const uint8_t **p)
{
    uint32_t v = (uint32_t)(*p)[0] |
                 ((uint32_t)(*p)[1] << 8) |
                 ((uint32_t)(*p)[2] << 16) |
                 ((uint32_t)(*p)[3] << 24);
    *p += 4;
    return v;
}

static uint64_t get_u64(const uint8_t **p)
{
    uint64_t v = 0;
    for (unsigned i = 0; i < 8; i++) {
        v |= ((uint64_t)(*p)[i]) << (8u * i);
    }
    *p += 8;
    return v;
}

static uint32_t crc32_update(uint32_t crc, const uint8_t *data, size_t len)
{
    crc = ~crc;
    for (size_t i = 0; i < len; i++) {
        crc ^= (uint32_t)data[i];
        for (int b = 0; b < 8; b++) {
            if (crc & 1u) {
                crc = (crc >> 1) ^ 0xEDB88320u;
            } else {
                crc >>= 1;
            }
        }
    }
    return ~crc;
}

static int errno_to_raft(int err)
{
    if (err == ENOSPC) {
        return RAFT_NOSPACE;
    }
    if (err == ENOMEM) {
        return RAFT_NOMEM;
    }
    if (err == ENOENT) {
        return RAFT_NOTFOUND;
    }
    return RAFT_IOERR;
}

static void set_errmsg(struct raft_io *io, const char *fmt, ...)
{
    if (io == NULL) {
        return;
    }
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(io->errmsg, sizeof(io->errmsg), fmt, ap);
    va_end(ap);
}

/* ------------------------------------------------------------------ */
/* POSIX file I/O helpers (real syscalls for DetSim VFS/faulting)      */
/* ------------------------------------------------------------------ */

static int make_path(char *out, size_t cap, const char *dir, const char *name)
{
    int n = snprintf(out, cap, "%s/%s", dir, name);
    if (n < 0 || (size_t)n >= cap) {
        return RAFT_NAMETOOLONG;
    }
    return 0;
}

static int write_all_fd(int fd, const void *buf, size_t len)
{
    const uint8_t *p = (const uint8_t *)buf;
    size_t done = 0;
    while (done < len) {
        ssize_t n = write(fd, p + done, len - done);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -errno;
        }
        if (n == 0) {
            return -EIO;
        }
        done += (size_t)n;
    }
    return 0;
}

static int pwrite_all_fd(int fd, const void *buf, size_t len, uint64_t offset)
{
    const uint8_t *p = (const uint8_t *)buf;
    size_t done = 0;
    while (done < len) {
        ssize_t n = pwrite(fd, p + done, len - done, (off_t)(offset + done));
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -errno;
        }
        if (n == 0) {
            return -EIO;
        }
        done += (size_t)n;
    }
    return 0;
}

static ssize_t pread_exact_fd(int fd, void *buf, size_t len, uint64_t offset)
{
    uint8_t *p = (uint8_t *)buf;
    size_t done = 0;
    while (done < len) {
        ssize_t n = pread(fd, p + done, len - done, (off_t)(offset + done));
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -errno;
        }
        if (n == 0) {
            return (ssize_t)done; /* short read / EOF */
        }
        done += (size_t)n;
    }
    return (ssize_t)done;
}

static int sync_dir(const char *dir)
{
    int dfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd < 0) {
        return -errno;
    }
    int rc = 0;
    if (fsync(dfd) != 0) {
        rc = -errno;
    }
    close(dfd);
    return rc;
}

static int atomic_write_file(const char *dir,
                             const char *name,
                             const char *tmp_name,
                             const void *buf,
                             size_t len,
                             const void *buf2,
                             size_t len2,
                             const void *buf3,
                             size_t len3)
{
    char path[512];
    char tmp_path[512];
    int rv = make_path(path, sizeof(path), dir, name);
    if (rv != 0) {
        return rv;
    }
    rv = make_path(tmp_path, sizeof(tmp_path), dir, tmp_name);
    if (rv != 0) {
        return rv;
    }

    int fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        return errno_to_raft(errno);
    }

    int rc = write_all_fd(fd, buf, len);
    if (rc == 0 && len2 > 0) {
        rc = write_all_fd(fd, buf2, len2);
    }
    if (rc == 0 && len3 > 0) {
        rc = write_all_fd(fd, buf3, len3);
    }
    if (rc == 0 && fsync(fd) != 0) {
        rc = -errno;
    }
    if (close(fd) != 0 && rc == 0) {
        rc = -errno;
    }
    if (rc != 0) {
        unlink(tmp_path);
        return errno_to_raft(-rc);
    }
    if (rename(tmp_path, path) != 0) {
        int e = errno;
        unlink(tmp_path);
        return errno_to_raft(e);
    }
    rc = sync_dir(dir);
    if (rc != 0) {
        return errno_to_raft(-rc);
    }
    return 0;
}

static bool file_exists(const char *dir, const char *name)
{
    char path[512];
    if (make_path(path, sizeof(path), dir, name) != 0) {
        return false;
    }
    struct stat st;
    return stat(path, &st) == 0;
}

int detsim_io_has_state(const char *data_dir)
{
    if (data_dir == NULL) {
        return 0;
    }
    return (file_exists(data_dir, "raft_log") ||
            file_exists(data_dir, "raft_snap"))
               ? 1
               : 0;
}

static int persist_meta(struct detsim_io *impl, raft_term term, raft_id vote)
{
    uint8_t buf[META_SIZE];
    uint8_t *p = buf;
    put_u32(&p, META_MAGIC);
    put_u32(&p, FORMAT_VER);
    put_u64(&p, term);
    put_u64(&p, vote);
    uint32_t crc = crc32_update(0, buf, 24);
    put_u32(&p, crc);

    int rv = atomic_write_file(impl->dir, "raft_meta", "raft_meta.tmp",
                               buf, sizeof(buf), NULL, 0, NULL, 0);
    if (rv == 0) {
        impl->meta_term = term;
        impl->meta_vote = vote;
        impl->meta_loaded = true;
        detsim_oracle_persisted_term = term;
    }
    return rv;
}

static int read_meta(struct detsim_io *impl, raft_term *term, raft_id *vote)
{
    char path[512];
    int rv = make_path(path, sizeof(path), impl->dir, "raft_meta");
    if (rv != 0) {
        return rv;
    }
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        if (errno == ENOENT) {
            *term = 0;
            *vote = 0;
            return 0;
        }
        return errno_to_raft(errno);
    }
    uint8_t buf[META_SIZE];
    ssize_t n = pread_exact_fd(fd, buf, sizeof(buf), 0);
    close(fd);
    if (n < 0) {
        return errno_to_raft((int)(-n));
    }
    if ((size_t)n != sizeof(buf)) {
        set_errmsg(impl->io, "raft_meta truncated (%zd bytes)", n);
        return RAFT_IOERR;
    }
    const uint8_t *p = buf;
    uint32_t magic = get_u32(&p);
    uint32_t ver = get_u32(&p);
    uint64_t t = get_u64(&p);
    uint64_t v = get_u64(&p);
    uint32_t stored_crc = get_u32(&p);
    uint32_t calc_crc = crc32_update(0, buf, 24);
    if (magic != META_MAGIC || ver != FORMAT_VER || stored_crc != calc_crc) {
        set_errmsg(impl->io, "raft_meta corrupt");
        return RAFT_CORRUPT;
    }
    *term = t;
    *vote = v;
    return 0;
}

static int log_offsets_ensure(struct detsim_io *impl, size_t need_entries)
{
    size_t need = need_entries + 1;
    if (need <= impl->log_cap) {
        return 0;
    }
    size_t new_cap = impl->log_cap == 0 ? 64 : impl->log_cap;
    while (new_cap < need) {
        new_cap *= 2;
    }
    uint64_t *arr = realloc(impl->log_offsets, new_cap * sizeof(*arr));
    if (arr == NULL) {
        return RAFT_NOMEM;
    }
    impl->log_offsets = arr;
    impl->log_cap = new_cap;
    return 0;
}

static int ensure_log_fd(struct detsim_io *impl)
{
    if (impl->log_fd >= 0) {
        return 0;
    }
    char path[512];
    int rv = make_path(path, sizeof(path), impl->dir, "raft_log");
    if (rv != 0) {
        return rv;
    }
    int fd = open(path, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) {
        return errno_to_raft(errno);
    }
    impl->log_fd = fd;
    return 0;
}

static void close_log_fd(struct detsim_io *impl)
{
    if (impl->log_fd >= 0) {
        close(impl->log_fd);
        impl->log_fd = -1;
    }
}

static int read_snapshot_file(struct detsim_io *impl,
                              struct raft_snapshot **out_snap)
{
    char path[512];
    int rv = make_path(path, sizeof(path), impl->dir, "raft_snap");
    if (rv != 0) {
        return rv;
    }
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        if (errno == ENOENT) {
            *out_snap = NULL;
            return RAFT_NOTFOUND;
        }
        return errno_to_raft(errno);
    }

    uint8_t hdr[SNAP_HDR_SIZE];
    ssize_t n = pread_exact_fd(fd, hdr, sizeof(hdr), 0);
    if (n < 0) {
        close(fd);
        return errno_to_raft((int)(-n));
    }
    if ((size_t)n != sizeof(hdr)) {
        close(fd);
        return RAFT_CORRUPT;
    }

    const uint8_t *p = hdr;
    uint32_t magic = get_u32(&p);
    uint32_t ver = get_u32(&p);
    raft_index index = get_u64(&p);
    raft_term term = get_u64(&p);
    raft_index conf_index = get_u64(&p);
    uint32_t conf_len = get_u32(&p);
    uint64_t data_len = get_u64(&p);
    uint32_t stored_crc = get_u32(&p);

    if (magic != SNAP_MAGIC || ver != FORMAT_VER || index == 0 || term == 0 ||
        conf_len == 0 || data_len > MAX_SNAP_BYTES) {
        close(fd);
        return RAFT_CORRUPT;
    }

    uint8_t *conf_bytes = raft_malloc(conf_len);
    if (conf_bytes == NULL) {
        close(fd);
        return RAFT_NOMEM;
    }
    n = pread_exact_fd(fd, conf_bytes, conf_len, SNAP_HDR_SIZE);
    if (n < 0 || (size_t)n != conf_len) {
        raft_free(conf_bytes);
        close(fd);
        return (n < 0) ? errno_to_raft((int)(-n)) : RAFT_CORRUPT;
    }

    uint8_t *data_bytes = NULL;
    if (data_len > 0) {
        data_bytes = raft_malloc((size_t)data_len);
        if (data_bytes == NULL) {
            raft_free(conf_bytes);
            close(fd);
            return RAFT_NOMEM;
        }
        n = pread_exact_fd(fd, data_bytes, (size_t)data_len,
                           SNAP_HDR_SIZE + conf_len);
        if (n < 0 || (uint64_t)n != data_len) {
            raft_free(data_bytes);
            raft_free(conf_bytes);
            close(fd);
            return (n < 0) ? errno_to_raft((int)(-n)) : RAFT_CORRUPT;
        }
    }
    close(fd);

    uint32_t crc = crc32_update(0, hdr, 44);
    crc = crc32_update(crc, conf_bytes, conf_len);
    if (data_len > 0) {
        crc = crc32_update(crc, data_bytes, (size_t)data_len);
    }
    if (crc != stored_crc) {
        raft_free(data_bytes);
        raft_free(conf_bytes);
        return RAFT_CORRUPT;
    }

    struct raft_snapshot *snap = raft_calloc(1, sizeof(*snap));
    if (snap == NULL) {
        raft_free(data_bytes);
        raft_free(conf_bytes);
        return RAFT_NOMEM;
    }
    snap->index = index;
    snap->term = term;
    snap->configuration_index = conf_index;
    raft_configuration_init(&snap->configuration);

    struct raft_buffer cbuf = {.base = conf_bytes, .len = conf_len};
    rv = configurationDecode(&cbuf, &snap->configuration);
    raft_free(conf_bytes);
    if (rv != 0) {
        raft_configuration_close(&snap->configuration);
        raft_free(data_bytes);
        raft_free(snap);
        return rv;
    }

    snap->bufs = raft_malloc(sizeof(*snap->bufs));
    if (snap->bufs == NULL) {
        raft_configuration_close(&snap->configuration);
        raft_free(data_bytes);
        raft_free(snap);
        return RAFT_NOMEM;
    }
    snap->bufs[0].base = data_bytes;
    snap->bufs[0].len = (size_t)data_len;
    snap->n_bufs = 1;

    *out_snap = snap;
    return 0;
}

/* ------------------------------------------------------------------ */
/* uv_idle FIFO trampoline                                             */
/* ------------------------------------------------------------------ */

static void dio_idle_cb(uv_idle_t *handle);

static void dio_schedule_idle(struct detsim_io *impl)
{
    if (impl->idle_init && !impl->idle_running && impl->jobs_head != NULL) {
        if (uv_idle_start(&impl->idle, dio_idle_cb) == 0) {
            impl->idle_running = true;
        }
    }
}

static void dio_enqueue_job(struct detsim_io *impl, struct dio_job *job)
{
    job->next = NULL;
    if (impl->jobs_tail != NULL) {
        impl->jobs_tail->next = job;
    } else {
        impl->jobs_head = job;
    }
    impl->jobs_tail = job;
    dio_schedule_idle(impl);
}

static void dio_maybe_fire_close_cb(struct detsim_io *impl)
{
    if (!impl->closing || impl->close_cb_fired) {
        return;
    }
    if (impl->open_handles > 0 || impl->jobs_head != NULL) {
        return;
    }
    impl->close_cb_fired = true;
    impl->closed = true;
    close_log_fd(impl);
    if (impl->close_cb != NULL) {
        raft_io_close_cb cb = impl->close_cb;
        impl->close_cb = NULL;
        cb(impl->io);
    }
}

static void dio_handle_closed_cb(uv_handle_t *handle)
{
    struct detsim_io *impl = handle->data;
    if (impl != NULL && impl->open_handles > 0) {
        impl->open_handles--;
    }
    if (impl != NULL) {
        dio_maybe_fire_close_cb(impl);
    }
}

static void dio_run_job(struct detsim_io *impl, struct dio_job *job)
{
    switch (job->kind) {
        case DIO_JOB_APPEND: {
            struct raft_io_append *req = job->append.req;
            sm_done(&req->sm, DIO_SM_DONE, DIO_SM_FAIL, job->status);
            sm_fini(&req->sm);
            if (job->append.cb != NULL) {
                job->append.cb(req, job->status);
            }
            break;
        }
        case DIO_JOB_TRUNCATE: {
            struct raft_io_truncate *req = job->truncate.req;
            sm_done(&req->sm, DIO_SM_DONE, DIO_SM_FAIL, job->status);
            sm_fini(&req->sm);
            raft_free(req);
            break;
        }
        case DIO_JOB_SEND:
            if (job->send.cb != NULL) {
                job->send.cb(job->send.req, job->status);
            }
            break;
        case DIO_JOB_SNAPSHOT_PUT:
            if (job->snap_put.cb != NULL) {
                job->snap_put.cb(job->snap_put.req, job->status);
            }
            break;
        case DIO_JOB_SNAPSHOT_GET:
            if (job->snap_get.cb != NULL) {
                job->snap_get.cb(job->snap_get.req, job->snap_get.snapshot,
                                 job->status);
            } else if (job->snap_get.snapshot != NULL) {
                raft_configuration_close(&job->snap_get.snapshot->configuration);
                for (unsigned i = 0; i < job->snap_get.snapshot->n_bufs; i++) {
                    raft_free(job->snap_get.snapshot->bufs[i].base);
                }
                raft_free(job->snap_get.snapshot->bufs);
                raft_free(job->snap_get.snapshot);
            }
            break;
        case DIO_JOB_ASYNC_WORK: {
            int st = job->status;
            if (st == 0 && job->async_work.req->work != NULL) {
                st = job->async_work.req->work(job->async_work.req);
            }
            if (job->async_work.cb != NULL) {
                job->async_work.cb(job->async_work.req, st);
            }
            break;
        }
        case DIO_JOB_CLOSE:
            if (impl->idle_init) {
                if (impl->idle_running) {
                    uv_idle_stop(&impl->idle);
                    impl->idle_running = false;
                }
                impl->idle_init = false;
                impl->idle.data = impl;
                impl->open_handles++;
                uv_close((uv_handle_t *)&impl->idle, dio_handle_closed_cb);
            }
            dio_maybe_fire_close_cb(impl);
            break;
    }
}

static void dio_idle_cb(uv_idle_t *handle)
{
    struct detsim_io *impl = handle->data;

    /* Snapshot current queue length so newly enqueued jobs wait for the next
     * loop iteration (matching async trampoline semantics). */
    struct dio_job *batch = impl->jobs_head;
    impl->jobs_head = NULL;
    impl->jobs_tail = NULL;

    /* Stop idle when empty so DetSim never spins on empty idle callbacks. */
    if (impl->jobs_head == NULL && impl->idle_running) {
        uv_idle_stop(&impl->idle);
        impl->idle_running = false;
    }

    while (batch != NULL) {
        struct dio_job *job = batch;
        batch = batch->next;
        dio_run_job(impl, job);
        free(job);
    }

    /* If callbacks queued more work, restart idle. */
    if (!impl->closing && impl->jobs_head != NULL && !impl->idle_running &&
        impl->idle_init) {
        dio_schedule_idle(impl);
    } else if (impl->closing) {
        dio_maybe_fire_close_cb(impl);
    }
}

static int enqueue_simple_send_cb(struct detsim_io *impl,
                                  struct raft_io_send *req,
                                  raft_io_send_cb cb,
                                  int status)
{
    struct dio_job *job = calloc(1, sizeof(*job));
    if (job == NULL) {
        return RAFT_NOMEM;
    }
    job->kind = DIO_JOB_SEND;
    job->status = status;
    job->send.req = req;
    job->send.cb = cb;
    dio_enqueue_job(impl, job);
    return 0;
}

/* ------------------------------------------------------------------ */
/* Address parsing (numeric IPv4 only, zero DNS)                       */
/* ------------------------------------------------------------------ */

static bool parse_host_port(const char *address,
                            char *host,
                            size_t host_cap,
                            uint16_t *port)
{
    if (address == NULL) {
        return false;
    }
    const char *colon = strrchr(address, ':');
    if (colon == NULL) {
        return false;
    }
    size_t hlen = (size_t)(colon - address);
    if (hlen == 0 || hlen >= host_cap) {
        return false;
    }
    memcpy(host, address, hlen);
    host[hlen] = '\0';

    char *end = NULL;
    unsigned long p = strtoul(colon + 1, &end, 10);
    if (end == colon + 1 || *end != '\0' || p == 0 || p > 65535) {
        return false;
    }
    *port = (uint16_t)p;
    return true;
}

/* ------------------------------------------------------------------ */
/* Self-contained wire encoder / decoder for all Raft RPC types        */
/* Frame: [sender_id(8), addr_len(4), addr_bytes, msg_type(2),         */
/*         pad(2), payload_len(4), payload]                            */
/* ------------------------------------------------------------------ */

static int encode_raft_message(raft_id sender_id,
                               const char *sender_addr,
                               const struct raft_message *msg,
                               uint8_t **out_frame,
                               size_t *out_len)
{
    uint32_t addr_len = (uint32_t)strlen(sender_addr);
    if (addr_len > MAX_RPC_ADDR_LEN) {
        return RAFT_NAMETOOLONG;
    }

    size_t payload_len = 0;
    struct raft_buffer conf_buf = {0};

    switch (msg->type) {
        case RAFT_IO_REQUEST_VOTE:
            payload_len = 4 + 8 + 8 + 8 + 8 + 4; /* 40 */
            break;
        case RAFT_IO_REQUEST_VOTE_RESULT:
            payload_len = 4 + 8 + 4 + 4; /* 20 */
            break;
        case RAFT_IO_APPEND_ENTRIES: {
            const struct raft_append_entries *a = &msg->append_entries;
            payload_len = 4 + 8 + 8 + 8 + 8 + 4; /* 40 */
            for (unsigned i = 0; i < a->n_entries; i++) {
                payload_len += 16 + a->entries[i].buf.len;
            }
            break;
        }
        case RAFT_IO_APPEND_ENTRIES_RESULT:
            payload_len = 4 + 8 + 8 + 8 + 8; /* 36 */
            break;
        case RAFT_IO_INSTALL_SNAPSHOT: {
            const struct raft_install_snapshot *s = &msg->install_snapshot;
            int rv = raft_configuration_encode(&s->conf, &conf_buf);
            if (rv != 0) {
                return rv;
            }
            payload_len = 4 + 8 + 8 + 8 + 8 + 4 + conf_buf.len + 8 +
                          s->data.len + 4;
            break;
        }
        case RAFT_IO_INSTALL_SNAPSHOT_RESULT:
            payload_len = 4 + 4; /* 8 */
            break;
        case RAFT_IO_TIMEOUT_NOW:
            payload_len = 4 + 8 + 8 + 8; /* 28 */
            break;
        default:
            return RAFT_MALFORMED;
    }

    if (payload_len > MAX_RPC_FRAME_LEN) {
        raft_free(conf_buf.base);
        return RAFT_TOOBIG;
    }

    size_t frame_len = 8 + 4 + addr_len + 2 + 2 + 4 + payload_len;
    uint8_t *frame = malloc(frame_len);
    if (frame == NULL) {
        raft_free(conf_buf.base);
        return RAFT_NOMEM;
    }

    uint8_t *p = frame;
    put_u64(&p, sender_id);
    put_u32(&p, addr_len);
    memcpy(p, sender_addr, addr_len);
    p += addr_len;
    put_u16(&p, msg->type);
    put_u16(&p, 0);
    put_u32(&p, (uint32_t)payload_len);

    switch (msg->type) {
        case RAFT_IO_REQUEST_VOTE: {
            const struct raft_request_vote *v = &msg->request_vote;
            uint32_t flags = 0;
            if (v->disrupt_leader) flags |= 1u;
            if (v->pre_vote) flags |= 2u;
            put_u32(&p, (uint32_t)v->version);
            put_u64(&p, v->term);
            put_u64(&p, v->candidate_id);
            put_u64(&p, v->last_log_index);
            put_u64(&p, v->last_log_term);
            put_u32(&p, flags);
            break;
        }
        case RAFT_IO_REQUEST_VOTE_RESULT: {
            const struct raft_request_vote_result *r = &msg->request_vote_result;
            uint32_t flags = r->pre_vote ? 1u : 0u;
            put_u32(&p, (uint32_t)r->version);
            put_u64(&p, r->term);
            put_u32(&p, r->vote_granted ? 1u : 0u);
            put_u32(&p, flags);
            break;
        }
        case RAFT_IO_APPEND_ENTRIES: {
            const struct raft_append_entries *a = &msg->append_entries;
            put_u32(&p, (uint32_t)a->version);
            put_u64(&p, a->term);
            put_u64(&p, a->prev_log_index);
            put_u64(&p, a->prev_log_term);
            put_u64(&p, a->leader_commit);
            put_u32(&p, a->n_entries);
            for (unsigned i = 0; i < a->n_entries; i++) {
                const struct raft_entry *e = &a->entries[i];
                put_u64(&p, e->term);
                put_u16(&p, e->type);
                put_u16(&p, 0);
                put_u32(&p, (uint32_t)e->buf.len);
                if (e->buf.len > 0) {
                    memcpy(p, e->buf.base, e->buf.len);
                    p += e->buf.len;
                }
            }
            break;
        }
        case RAFT_IO_APPEND_ENTRIES_RESULT: {
            const struct raft_append_entries_result *r =
                &msg->append_entries_result;
            put_u32(&p, (uint32_t)r->version);
            put_u64(&p, r->term);
            put_u64(&p, r->rejected);
            put_u64(&p, r->last_log_index);
            put_u64(&p, r->features);
            break;
        }
        case RAFT_IO_INSTALL_SNAPSHOT: {
            const struct raft_install_snapshot *s = &msg->install_snapshot;
            put_u32(&p, (uint32_t)s->version);
            put_u64(&p, s->term);
            put_u64(&p, s->last_index);
            put_u64(&p, s->last_term);
            put_u64(&p, s->conf_index);
            put_u32(&p, (uint32_t)conf_buf.len);
            if (conf_buf.len > 0) {
                memcpy(p, conf_buf.base, conf_buf.len);
                p += conf_buf.len;
            }
            put_u64(&p, (uint64_t)s->data.len);
            if (s->data.len > 0) {
                memcpy(p, s->data.base, s->data.len);
                p += s->data.len;
            }
            put_u32(&p, (uint32_t)s->result);
            raft_free(conf_buf.base);
            break;
        }
        case RAFT_IO_INSTALL_SNAPSHOT_RESULT: {
            const struct raft_install_snapshot_result *r =
                &msg->install_snapshot_result;
            put_u32(&p, (uint32_t)r->version);
            put_u32(&p, (uint32_t)r->result);
            break;
        }
        case RAFT_IO_TIMEOUT_NOW: {
            const struct raft_timeout_now *t = &msg->timeout_now;
            put_u32(&p, (uint32_t)t->version);
            put_u64(&p, t->term);
            put_u64(&p, t->last_log_index);
            put_u64(&p, t->last_log_term);
            break;
        }
        default:
            free(frame);
            return RAFT_MALFORMED;
    }

    *out_frame = frame;
    *out_len = frame_len;
    return 0;
}

static int decode_raft_message(uint16_t type,
                               const uint8_t *payload,
                               size_t payload_len,
                               struct raft_message *msg)
{
    const uint8_t *p = payload;
    const uint8_t *end = payload + payload_len;
    memset(msg, 0, sizeof(*msg));
    msg->type = type;

    switch (type) {
        case RAFT_IO_REQUEST_VOTE: {
            if ((size_t)(end - p) != 40) return RAFT_MALFORMED;
            struct raft_request_vote *v = &msg->request_vote;
            v->version = (int)get_u32(&p);
            v->term = get_u64(&p);
            v->candidate_id = get_u64(&p);
            v->last_log_index = get_u64(&p);
            v->last_log_term = get_u64(&p);
            uint32_t flags = get_u32(&p);
            v->disrupt_leader = (flags & 1u) != 0;
            v->pre_vote = (flags & 2u) != 0;
            return 0;
        }
        case RAFT_IO_REQUEST_VOTE_RESULT: {
            if ((size_t)(end - p) != 20) return RAFT_MALFORMED;
            struct raft_request_vote_result *r = &msg->request_vote_result;
            r->version = (int)get_u32(&p);
            r->term = get_u64(&p);
            r->vote_granted = get_u32(&p) != 0;
            uint32_t flags = get_u32(&p);
            r->pre_vote = (flags & 1u) != 0;
            return 0;
        }
        case RAFT_IO_APPEND_ENTRIES: {
            if ((size_t)(end - p) < 40) return RAFT_MALFORMED;
            struct raft_append_entries *a = &msg->append_entries;
            a->version = (int)get_u32(&p);
            a->term = get_u64(&p);
            a->prev_log_index = get_u64(&p);
            a->prev_log_term = get_u64(&p);
            a->leader_commit = get_u64(&p);
            a->n_entries = get_u32(&p);
            if (a->n_entries == 0) {
                a->entries = NULL;
                return (p == end) ? 0 : RAFT_MALFORMED;
            }
            a->entries = raft_calloc(a->n_entries, sizeof(*a->entries));
            if (a->entries == NULL) {
                return RAFT_NOMEM;
            }
            for (unsigned i = 0; i < a->n_entries; i++) {
                if ((size_t)(end - p) < 16) goto ae_err;
                struct raft_entry *e = &a->entries[i];
                e->term = get_u64(&p);
                e->type = get_u16(&p);
                (void)get_u16(&p);
                uint32_t len = get_u32(&p);
                if (e->type != RAFT_COMMAND && e->type != RAFT_BARRIER &&
                    e->type != RAFT_CHANGE) {
                    goto ae_err;
                }
                if ((size_t)(end - p) < len) goto ae_err;
                e->buf.len = len;
                e->is_local = false;
                if (len > 0) {
                    uint8_t *buf = raft_malloc(len);
                    if (buf == NULL) {
                        for (unsigned j = 0; j < i; j++) {
                            raft_free(a->entries[j].batch);
                        }
                        raft_free(a->entries);
                        a->entries = NULL;
                        return RAFT_NOMEM;
                    }
                    memcpy(buf, p, len);
                    e->batch = buf;
                    e->buf.base = buf;
                    p += len;
                } else {
                    e->batch = NULL;
                    e->buf.base = NULL;
                }
            }
            if (p != end) goto ae_err;
            return 0;
        ae_err:
            for (unsigned i = 0; i < a->n_entries; i++) {
                raft_free(a->entries[i].batch);
            }
            raft_free(a->entries);
            a->entries = NULL;
            return RAFT_MALFORMED;
        }
        case RAFT_IO_APPEND_ENTRIES_RESULT: {
            if ((size_t)(end - p) != 36) return RAFT_MALFORMED;
            struct raft_append_entries_result *r = &msg->append_entries_result;
            r->version = (int)get_u32(&p);
            r->term = get_u64(&p);
            r->rejected = get_u64(&p);
            r->last_log_index = get_u64(&p);
            r->features = get_u64(&p);
            return 0;
        }
        case RAFT_IO_INSTALL_SNAPSHOT: {
            if ((size_t)(end - p) < 4 + 8 + 8 + 8 + 8 + 4) {
                return RAFT_MALFORMED;
            }
            struct raft_install_snapshot *s = &msg->install_snapshot;
            s->version = (int)get_u32(&p);
            s->term = get_u64(&p);
            s->last_index = get_u64(&p);
            s->last_term = get_u64(&p);
            s->conf_index = get_u64(&p);
            uint32_t conf_len = get_u32(&p);
            if ((size_t)(end - p) < (size_t)conf_len + 8 + 4) {
                return RAFT_MALFORMED;
            }
            raft_configuration_init(&s->conf);
            struct raft_buffer cbuf = {.base = (void *)p, .len = conf_len};
            int rv = configurationDecode(&cbuf, &s->conf);
            if (rv != 0) {
                raft_configuration_close(&s->conf);
                return rv;
            }
            p += conf_len;
            uint64_t data_len = get_u64(&p);
            if (data_len > MAX_SNAP_BYTES ||
                (size_t)(end - p) < (size_t)data_len + 4) {
                raft_configuration_close(&s->conf);
                return RAFT_MALFORMED;
            }
            s->data.len = (size_t)data_len;
            if (data_len > 0) {
                s->data.base = raft_malloc((size_t)data_len);
                if (s->data.base == NULL) {
                    raft_configuration_close(&s->conf);
                    return RAFT_NOMEM;
                }
                memcpy(s->data.base, p, (size_t)data_len);
                p += data_len;
            } else {
                s->data.base = NULL;
            }
            s->result = (enum raft_snapshot_result)get_u32(&p);
            if (p != end) {
                raft_free(s->data.base);
                raft_configuration_close(&s->conf);
                return RAFT_MALFORMED;
            }
            return 0;
        }
        case RAFT_IO_INSTALL_SNAPSHOT_RESULT: {
            if ((size_t)(end - p) != 8) return RAFT_MALFORMED;
            struct raft_install_snapshot_result *r =
                &msg->install_snapshot_result;
            r->version = (int)get_u32(&p);
            r->result = (enum raft_snapshot_result)get_u32(&p);
            return 0;
        }
        case RAFT_IO_TIMEOUT_NOW: {
            if ((size_t)(end - p) != 28) return RAFT_MALFORMED;
            struct raft_timeout_now *t = &msg->timeout_now;
            t->version = (int)get_u32(&p);
            t->term = get_u64(&p);
            t->last_log_index = get_u64(&p);
            t->last_log_term = get_u64(&p);
            return 0;
        }
        default:
            return RAFT_MALFORMED;
    }
}

/* ------------------------------------------------------------------ */
/* TCP connection management                                           */
/* ------------------------------------------------------------------ */

static void dio_fail_peer_queue(struct detsim_io *impl, struct dio_peer *peer)
{
    while (peer->out_head != NULL) {
        struct dio_pending_send *ps = peer->out_head;
        peer->out_head = ps->next;
        if (peer->out_head == NULL) {
            peer->out_tail = NULL;
        }
        free(ps->frame);
        (void)enqueue_simple_send_cb(impl, ps->req, ps->cb, RAFT_NOCONNECTION);
        free(ps);
    }
}

static void dio_conn_close_cb(uv_handle_t *handle)
{
    struct dio_conn *conn = handle->data;
    struct detsim_io *impl = conn->impl;

    /* Remove from impl->conns list */
    struct dio_conn **pp = &impl->conns;
    while (*pp != NULL) {
        if (*pp == conn) {
            *pp = conn->next;
            break;
        }
        pp = &(*pp)->next;
    }
    free(conn->rbuf);
    free(conn);

    if (impl->open_handles > 0) {
        impl->open_handles--;
    }
    dio_maybe_fire_close_cb(impl);
}

static void dio_close_conn(struct dio_conn *conn)
{
    if (conn == NULL || conn->closing) {
        return;
    }
    conn->closing = true;
    conn->connected = false;
    conn->connecting = false;
    if (conn->peer != NULL && conn->peer->conn == conn) {
        conn->peer->conn = NULL;
        dio_fail_peer_queue(conn->impl, conn->peer);
    }
    uv_read_stop((uv_stream_t *)&conn->handle);
    uv_close((uv_handle_t *)&conn->handle, dio_conn_close_cb);
}

static void dio_write_cb(uv_write_t *req, int status)
{
    struct dio_write_req *w = req->data;
    struct detsim_io *impl = w->impl;
    int raft_status = (status == 0) ? 0 : RAFT_NOCONNECTION;
    free(w->frame);
    (void)enqueue_simple_send_cb(impl, w->send_req, w->cb, raft_status);
    free(w);
}

static int dio_write_frame(struct detsim_io *impl,
                           struct dio_conn *conn,
                           uint8_t *frame,
                           size_t len,
                           struct raft_io_send *send_req,
                           raft_io_send_cb cb)
{
    struct dio_write_req *w = calloc(1, sizeof(*w));
    if (w == NULL) {
        free(frame);
        return RAFT_NOMEM;
    }
    w->req.data = w;
    w->impl = impl;
    w->frame = frame;
    w->send_req = send_req;
    w->cb = cb;

    uv_buf_t buf = uv_buf_init((char *)frame, (unsigned int)len);
    int rv = uv_write(&w->req, (uv_stream_t *)&conn->handle, &buf, 1,
                      dio_write_cb);
    if (rv != 0) {
        free(frame);
        free(w);
        dio_close_conn(conn);
        return enqueue_simple_send_cb(impl, send_req, cb, RAFT_NOCONNECTION);
    }
    return 0;
}

static void dio_flush_peer(struct detsim_io *impl, struct dio_peer *peer)
{
    while (peer->conn != NULL && peer->conn->connected &&
           !peer->conn->closing && peer->out_head != NULL) {
        struct dio_pending_send *ps = peer->out_head;
        peer->out_head = ps->next;
        if (peer->out_head == NULL) {
            peer->out_tail = NULL;
        }
        int rv = dio_write_frame(impl, peer->conn, ps->frame, ps->len,
                                 ps->req, ps->cb);
        free(ps);
        if (rv != 0) {
            break;
        }
    }
}

static void dio_alloc_cb(uv_handle_t *handle, size_t suggested, uv_buf_t *buf)
{
    struct dio_conn *conn = handle->data;
    if (suggested < 4096) {
        suggested = 4096;
    }
    size_t need = conn->rlen + suggested;
    if (need > conn->rcap) {
        size_t new_cap = conn->rcap == 0 ? 4096 : conn->rcap;
        while (new_cap < need) {
            new_cap *= 2;
        }
        uint8_t *nb = realloc(conn->rbuf, new_cap);
        if (nb == NULL) {
            buf->base = NULL;
            buf->len = 0;
            return;
        }
        conn->rbuf = nb;
        conn->rcap = new_cap;
    }
    buf->base = (char *)(conn->rbuf + conn->rlen);
    buf->len = conn->rcap - conn->rlen;
}

static void dio_dispatch_frames(struct dio_conn *conn)
{
    struct detsim_io *impl = conn->impl;
    size_t off = 0;

    while (!conn->closing && !impl->closing) {
        size_t avail = conn->rlen - off;
        if (avail < 12) {
            break;
        }
        const uint8_t *p = conn->rbuf + off;
        raft_id sender_id = get_u64(&p);
        uint32_t addr_len = get_u32(&p);
        if (addr_len > MAX_RPC_ADDR_LEN) {
            dio_close_conn(conn);
            return;
        }
        size_t hdr_len = 8 + 4 + addr_len + 2 + 2 + 4;
        if (avail < hdr_len) {
            break;
        }
        char addr[MAX_RPC_ADDR_LEN + 1];
        memcpy(addr, p, addr_len);
        addr[addr_len] = '\0';
        p += addr_len;
        uint16_t msg_type = get_u16(&p);
        (void)get_u16(&p);
        uint32_t payload_len = get_u32(&p);
        if (payload_len > MAX_RPC_FRAME_LEN) {
            dio_close_conn(conn);
            return;
        }
        size_t total_len = hdr_len + payload_len;
        if (avail < total_len) {
            break;
        }

        struct raft_message msg;
        int rv = decode_raft_message(msg_type, p, payload_len, &msg);
        off += total_len;
        if (rv == 0 && impl->recv_cb != NULL) {
            msg.server_id = sender_id;
            msg.server_address = addr;
            impl->recv_cb(impl->io, &msg);
        } else if (rv != 0) {
            set_errmsg(impl->io, "decode raft message type=%u failed: %d",
                       (unsigned)msg_type, rv);
        }
    }

    if (off > 0 && !conn->closing) {
        if (off < conn->rlen) {
            memmove(conn->rbuf, conn->rbuf + off, conn->rlen - off);
        }
        conn->rlen -= off;
    }
}

static void dio_read_cb(uv_stream_t *stream, ssize_t nread, const uv_buf_t *buf)
{
    (void)buf;
    struct dio_conn *conn = stream->data;
    if (nread < 0) {
        dio_close_conn(conn);
        return;
    }
    if (nread == 0) {
        return;
    }
    conn->rlen += (size_t)nread;
    dio_dispatch_frames(conn);
}

static void dio_connect_cb(uv_connect_t *req, int status)
{
    struct dio_conn *conn = req->data;
    struct detsim_io *impl = conn->impl;
    conn->connecting = false;

    if (conn->closing || impl->closing || status != 0) {
        dio_close_conn(conn);
        return;
    }
    conn->connected = true;
    int rv = uv_read_start((uv_stream_t *)&conn->handle, dio_alloc_cb,
                           dio_read_cb);
    if (rv != 0) {
        dio_close_conn(conn);
        return;
    }
    if (conn->peer != NULL) {
        dio_flush_peer(impl, conn->peer);
    }
}

static void dio_accept_cb(uv_stream_t *server, int status)
{
    struct detsim_io *impl = server->data;
    if (status != 0 || impl->closing) {
        return;
    }
    struct dio_conn *conn = calloc(1, sizeof(*conn));
    if (conn == NULL) {
        return;
    }
    conn->impl = impl;
    conn->handle.data = conn;
    if (uv_tcp_init(impl->loop, &conn->handle) != 0) {
        free(conn);
        return;
    }
    impl->open_handles++;
    conn->next = impl->conns;
    impl->conns = conn;

    if (uv_accept(server, (uv_stream_t *)&conn->handle) != 0) {
        dio_close_conn(conn);
        return;
    }
    (void)uv_tcp_nodelay(&conn->handle, 1);
    conn->connected = true;
    if (uv_read_start((uv_stream_t *)&conn->handle, dio_alloc_cb,
                      dio_read_cb) != 0) {
        dio_close_conn(conn);
    }
}

static struct dio_peer *dio_get_peer(struct detsim_io *impl,
                                     const char *address)
{
    for (struct dio_peer *p = impl->peers; p != NULL; p = p->next) {
        if (strcmp(p->address, address) == 0) {
            return p;
        }
    }
    char host[64];
    uint16_t client_port = 0;
    if (!parse_host_port(address, host, sizeof(host), &client_port)) {
        return NULL;
    }
    if ((unsigned)client_port + DETSIM_RAFT_PORT_OFFSET > 65535u) {
        return NULL;
    }
    struct dio_peer *peer = calloc(1, sizeof(*peer));
    if (peer == NULL) {
        return NULL;
    }
    snprintf(peer->address, sizeof(peer->address), "%s", address);
    snprintf(peer->host, sizeof(peer->host), "%s", host);
    peer->raft_port = (uint16_t)(client_port + DETSIM_RAFT_PORT_OFFSET);
    peer->next = impl->peers;
    impl->peers = peer;
    return peer;
}

static int dio_start_connect(struct detsim_io *impl, struct dio_peer *peer)
{
    struct sockaddr_in addr;
    int rv = uv_ip4_addr(peer->host, peer->raft_port, &addr);
    if (rv != 0) {
        return RAFT_NOCONNECTION;
    }
    struct dio_conn *conn = calloc(1, sizeof(*conn));
    if (conn == NULL) {
        return RAFT_NOMEM;
    }
    conn->impl = impl;
    conn->peer = peer;
    conn->handle.data = conn;
    conn->connect_req.data = conn;
    if (uv_tcp_init(impl->loop, &conn->handle) != 0) {
        free(conn);
        return RAFT_NOCONNECTION;
    }
    impl->open_handles++;
    conn->next = impl->conns;
    impl->conns = conn;
    peer->conn = conn;
    conn->connecting = true;
    (void)uv_tcp_nodelay(&conn->handle, 1);

    rv = uv_tcp_connect(&conn->connect_req, &conn->handle,
                        (const struct sockaddr *)&addr, dio_connect_cb);
    if (rv != 0) {
        dio_close_conn(conn);
        return RAFT_NOCONNECTION;
    }
    return 0;
}

/* ------------------------------------------------------------------ */
/* Timers                                                              */
/* ------------------------------------------------------------------ */

static void dio_tick_cb(uv_timer_t *handle)
{
    struct detsim_io *impl = handle->data;
    if (impl->closing || impl->tick_cb == NULL) {
        return;
    }
    impl->tick_cb(impl->io);
}

static void dio_raft_timer_cb(uv_timer_t *handle)
{
    struct dio_timer *t = handle->data;
    if (t->closing || t->req == NULL || t->req->cb == NULL) {
        return;
    }
    t->req->cb(t->req);
}

static void dio_raft_timer_close_cb(uv_handle_t *handle)
{
    struct dio_timer *t = handle->data;
    free(t);
}

/* ------------------------------------------------------------------ */
/* Global (non-static) raft_io vtable methods                          */
/* ------------------------------------------------------------------ */

int detsim_io_init(struct raft_io *io, raft_id id, const char *address)
{
    struct detsim_io *impl = io->impl;
    if (impl == NULL) {
        return RAFT_IOERR;
    }
    impl->id = id;
    free(impl->address);
    impl->address = strdup(address);
    if (impl->address == NULL) {
        return RAFT_NOMEM;
    }
    if (!parse_host_port(address, impl->own_host, sizeof(impl->own_host),
                         &impl->own_client_port)) {
        set_errmsg(io, "invalid server address: %s", address);
        return RAFT_INVALID;
    }
    if ((unsigned)impl->own_client_port + DETSIM_RAFT_PORT_OFFSET > 65535u) {
        set_errmsg(io, "raft port overflow for %s", address);
        return RAFT_INVALID;
    }
    impl->own_raft_port = (uint16_t)(impl->own_client_port +
                                     DETSIM_RAFT_PORT_OFFSET);

    if (!impl->idle_init) {
        int rv = uv_idle_init(impl->loop, &impl->idle);
        if (rv != 0) {
            return RAFT_IOERR;
        }
        impl->idle.data = impl;
        impl->idle_init = true;
    }
    if (!impl->tick_init) {
        int rv = uv_timer_init(impl->loop, &impl->tick_timer);
        if (rv != 0) {
            return RAFT_IOERR;
        }
        impl->tick_timer.data = impl;
        impl->tick_init = true;
    }
    impl->initialized = true;
    return 0;
}

void detsim_io_close(struct raft_io *io, raft_io_close_cb cb)
{
    struct detsim_io *impl = io->impl;
    if (impl == NULL || impl->closed) {
        if (cb != NULL) {
            cb(io);
        }
        return;
    }
    if (impl->closing) {
        return;
    }
    impl->closing = true;
    impl->close_cb = cb;

    if (impl->tick_init) {
        uv_timer_stop(&impl->tick_timer);
        impl->tick_init = false;
        impl->open_handles++;
        uv_close((uv_handle_t *)&impl->tick_timer, dio_handle_closed_cb);
    }
    if (impl->listener_init) {
        impl->listener_init = false;
        impl->open_handles++;
        uv_close((uv_handle_t *)&impl->listener, dio_handle_closed_cb);
    }
    for (struct dio_peer *p = impl->peers; p != NULL; p = p->next) {
        dio_fail_peer_queue(impl, p);
    }
    struct dio_conn *c = impl->conns;
    while (c != NULL) {
        struct dio_conn *next = c->next;
        dio_close_conn(c);
        c = next;
    }
    /* Cancel any already-queued jobs via idle, then close idle handle. */
    struct dio_job *job = impl->jobs_head;
    while (job != NULL) {
        if (job->kind != DIO_JOB_TRUNCATE && job->kind != DIO_JOB_CLOSE) {
            job->status = RAFT_CANCELED;
        }
        job = job->next;
    }
    struct dio_job *close_job = calloc(1, sizeof(*close_job));
    if (close_job != NULL) {
        close_job->kind = DIO_JOB_CLOSE;
        dio_enqueue_job(impl, close_job);
    } else if (impl->idle_init) {
        if (impl->idle_running) {
            uv_idle_stop(&impl->idle);
            impl->idle_running = false;
        }
        impl->idle_init = false;
        impl->open_handles++;
        uv_close((uv_handle_t *)&impl->idle, dio_handle_closed_cb);
    }
    dio_maybe_fire_close_cb(impl);
}

int detsim_io_bootstrap(struct raft_io *io,
                        const struct raft_configuration *conf)
{
    struct detsim_io *impl = io->impl;
    if (file_exists(impl->dir, "raft_log") ||
        file_exists(impl->dir, "raft_snap")) {
        return RAFT_CANTBOOTSTRAP;
    }

    struct raft_buffer cbuf = {0};
    int rv = raft_configuration_encode(conf, &cbuf);
    if (rv != 0) {
        return rv;
    }

    rv = persist_meta(impl, 1, 0);
    if (rv != 0) {
        raft_free(cbuf.base);
        return rv;
    }

    uint8_t lhdr[LOG_HEADER_SIZE];
    uint8_t *p = lhdr;
    put_u32(&p, LOG_MAGIC);
    put_u32(&p, FORMAT_VER);
    put_u64(&p, 1);

    uint8_t rhdr[LOG_REC_HDR];
    p = rhdr;
    put_u64(&p, 1); /* term 1 */
    put_u16(&p, RAFT_CHANGE);
    put_u16(&p, 0);
    put_u32(&p, (uint32_t)cbuf.len);

    rv = atomic_write_file(impl->dir, "raft_log", "raft_log.tmp",
                           lhdr, sizeof(lhdr),
                           rhdr, sizeof(rhdr),
                           cbuf.base, cbuf.len);
    size_t clen = cbuf.len;
    raft_free(cbuf.base);
    if (rv != 0) {
        return rv;
    }

    close_log_fd(impl);
    rv = log_offsets_ensure(impl, 1);
    if (rv != 0) {
        return rv;
    }
    impl->log_start_index = 1;
    impl->log_count = 1;
    impl->log_offsets[0] = LOG_HEADER_SIZE;
    impl->log_offsets[1] = LOG_HEADER_SIZE + LOG_REC_HDR + clen;
    impl->log_has_torn_tail = false;
    return 0;
}

int detsim_io_recover(struct raft_io *io, const struct raft_configuration *conf)
{
    (void)io;
    (void)conf;
    return RAFT_CANTCHANGE;
}

int detsim_io_load(struct raft_io *io,
                   raft_term *term,
                   raft_id *voted_for,
                   struct raft_snapshot **snapshot,
                   raft_index *start_index,
                   struct raft_entry *entries[],
                   size_t *n_entries)
{
    struct detsim_io *impl = io->impl;
    *snapshot = NULL;
    *entries = NULL;
    *n_entries = 0;
    *start_index = 1;

    raft_term t = 0;
    raft_id v = 0;
    int rv = read_meta(impl, &t, &v);
    if (rv != 0) {
        return rv;
    }
    impl->meta_term = t;
    impl->meta_vote = v;
    impl->meta_loaded = true;
    *term = t;
    *voted_for = v;

    struct raft_snapshot *snap = NULL;
    rv = read_snapshot_file(impl, &snap);
    if (rv == RAFT_NOTFOUND) {
        snap = NULL;
        rv = 0;
    } else if (rv != 0) {
        set_errmsg(io, "read raft_snap failed: %d", rv);
        return rv;
    }

    char path[512];
    rv = make_path(path, sizeof(path), impl->dir, "raft_log");
    if (rv != 0) {
        goto err_snap;
    }

    close_log_fd(impl);
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        if (errno == ENOENT) {
            *snapshot = snap;
            *start_index = (snap != NULL) ? snap->index + 1 : 1;
            impl->log_start_index = *start_index;
            impl->log_count = 0;
            if (log_offsets_ensure(impl, 0) == 0) {
                impl->log_offsets[0] = LOG_HEADER_SIZE;
            }
            impl->log_has_torn_tail = false;
            return 0;
        }
        rv = errno_to_raft(errno);
        goto err_snap;
    }

    struct stat st;
    if (fstat(fd, &st) != 0) {
        rv = errno_to_raft(errno);
        close(fd);
        goto err_snap;
    }
    uint64_t file_size = (uint64_t)st.st_size;
    if (file_size < LOG_HEADER_SIZE) {
        /* Empty or torn header on powerloss crash. */
        close(fd);
        *snapshot = snap;
        *start_index = (snap != NULL) ? snap->index + 1 : 1;
        impl->log_start_index = *start_index;
        impl->log_count = 0;
        if (log_offsets_ensure(impl, 0) == 0) {
            impl->log_offsets[0] = LOG_HEADER_SIZE;
        }
        impl->log_has_torn_tail = (file_size > 0);
        return 0;
    }

    uint8_t lhdr[LOG_HEADER_SIZE];
    ssize_t n = pread_exact_fd(fd, lhdr, sizeof(lhdr), 0);
    if (n < 0 || (size_t)n != sizeof(lhdr)) {
        rv = (n < 0) ? errno_to_raft((int)(-n)) : RAFT_CORRUPT;
        close(fd);
        goto err_snap;
    }
    const uint8_t *p = lhdr;
    uint32_t magic = get_u32(&p);
    uint32_t ver = get_u32(&p);
    raft_index log_start = get_u64(&p);
    if (magic != LOG_MAGIC || ver != FORMAT_VER || log_start == 0) {
        close(fd);
        rv = RAFT_CORRUPT;
        goto err_snap;
    }

    size_t cap = 64;
    size_t count = 0;
    struct raft_entry *arr = raft_calloc(cap, sizeof(*arr));
    if (arr == NULL) {
        close(fd);
        rv = RAFT_NOMEM;
        goto err_snap;
    }
    if (log_offsets_ensure(impl, cap) != 0) {
        raft_free(arr);
        close(fd);
        rv = RAFT_NOMEM;
        goto err_snap;
    }

    uint64_t off = LOG_HEADER_SIZE;
    bool torn = false;
    impl->log_offsets[0] = off;

    while (off < file_size) {
        if (file_size - off < LOG_REC_HDR) {
            torn = true;
            break;
        }
        uint8_t rhdr[LOG_REC_HDR];
        n = pread_exact_fd(fd, rhdr, sizeof(rhdr), off);
        if (n < 0) {
            rv = errno_to_raft((int)(-n));
            goto err_entries;
        }
        if ((size_t)n != sizeof(rhdr)) {
            torn = true;
            break;
        }
        const uint8_t *rp = rhdr;
        raft_term eterm = get_u64(&rp);
        uint16_t etype = get_u16(&rp);
        (void)get_u16(&rp);
        uint32_t elen = get_u32(&rp);

        if ((etype != RAFT_COMMAND && etype != RAFT_BARRIER &&
             etype != RAFT_CHANGE) ||
            elen > MAX_LOG_ENTRY_LEN ||
            file_size - off - LOG_REC_HDR < elen) {
            torn = true;
            break;
        }

        if (count == cap) {
            size_t ncap = cap * 2;
            struct raft_entry *narr = raft_realloc(arr, ncap * sizeof(*arr));
            if (narr == NULL) {
                rv = RAFT_NOMEM;
                goto err_entries;
            }
            arr = narr;
            cap = ncap;
            if (log_offsets_ensure(impl, cap) != 0) {
                rv = RAFT_NOMEM;
                goto err_entries;
            }
        }

        uint8_t *ebuf = NULL;
        if (elen > 0) {
            ebuf = raft_malloc(elen);
            if (ebuf == NULL) {
                rv = RAFT_NOMEM;
                goto err_entries;
            }
            n = pread_exact_fd(fd, ebuf, elen, off + LOG_REC_HDR);
            if (n < 0) {
                raft_free(ebuf);
                rv = errno_to_raft((int)(-n));
                goto err_entries;
            }
            if ((size_t)n != elen) {
                raft_free(ebuf);
                torn = true;
                break;
            }
        }

        arr[count].term = eterm;
        arr[count].type = etype;
        arr[count].is_local = false;
        arr[count].buf.base = ebuf;
        arr[count].buf.len = elen;
        arr[count].batch = ebuf;

        off += LOG_REC_HDR + elen;
        count++;
        impl->log_offsets[count] = off;
    }
    close(fd);

    /* Guard against crash between writing raft_snap and compacting raft_log. */
    if (snap != NULL &&
        (log_start > snap->index + 1 ||
         (count > 0 && log_start + count - 1 < snap->index))) {
        for (size_t i = 0; i < count; i++) {
            raft_free(arr[i].batch);
        }
        raft_free(arr);
        arr = NULL;
        count = 0;
        log_start = snap->index + 1;
        impl->log_offsets[0] = LOG_HEADER_SIZE;
        torn = true;
    }

    impl->log_start_index = log_start;
    impl->log_count = count;
    impl->log_has_torn_tail = torn;

    *snapshot = snap;
    *start_index = log_start;
    *entries = arr;
    *n_entries = count;
    if (count == 0) {
        raft_free(arr);
        *entries = NULL;
    }
    return 0;

err_entries:
    close(fd);
    for (size_t i = 0; i < count; i++) {
        raft_free(arr[i].batch);
    }
    raft_free(arr);
err_snap:
    if (snap != NULL) {
        raft_configuration_close(&snap->configuration);
        for (unsigned i = 0; i < snap->n_bufs; i++) {
            raft_free(snap->bufs[i].base);
        }
        raft_free(snap->bufs);
        raft_free(snap);
    }
    return rv;
}

int detsim_io_start(struct raft_io *io,
                    unsigned msecs,
                    raft_io_tick_cb tick,
                    raft_io_recv_cb recv)
{
    struct detsim_io *impl = io->impl;
    impl->tick_cb = tick;
    impl->recv_cb = recv;

    if (!impl->listener_init) {
        struct sockaddr_in addr;
        int rv = uv_ip4_addr(impl->own_host, impl->own_raft_port, &addr);
        if (rv != 0) {
            set_errmsg(io, "uv_ip4_addr(%s:%u): %s", impl->own_host,
                       (unsigned)impl->own_raft_port, uv_strerror(rv));
            return RAFT_IOERR;
        }
        rv = uv_tcp_init(impl->loop, &impl->listener);
        if (rv != 0) {
            set_errmsg(io, "uv_tcp_init: %s", uv_strerror(rv));
            return RAFT_IOERR;
        }
        impl->listener.data = impl;
        impl->listener_init = true;

        /* Enable SO_REUSEADDR via fd creation before bind. */
        int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd < 0) {
            set_errmsg(io, "socket: %s", strerror(errno));
            return RAFT_IOERR;
        }
        int reuse = 1;
        (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
        rv = uv_tcp_open(&impl->listener, fd);
        if (rv != 0) {
            close(fd);
            set_errmsg(io, "uv_tcp_open: %s", uv_strerror(rv));
            return RAFT_IOERR;
        }
        rv = uv_tcp_bind(&impl->listener, (const struct sockaddr *)&addr, 0);
        if (rv != 0) {
            set_errmsg(io, "uv_tcp_bind(%s:%u): %s", impl->own_host,
                       (unsigned)impl->own_raft_port, uv_strerror(rv));
            return RAFT_IOERR;
        }
        rv = uv_listen((uv_stream_t *)&impl->listener, 64, dio_accept_cb);
        if (rv != 0) {
            set_errmsg(io, "uv_listen(%s:%u): %s", impl->own_host,
                       (unsigned)impl->own_raft_port, uv_strerror(rv));
            return RAFT_IOERR;
        }
    }

    int rv = uv_timer_start(&impl->tick_timer, dio_tick_cb, msecs, msecs);
    if (rv != 0) {
        set_errmsg(io, "uv_timer_start: %s", uv_strerror(rv));
        return RAFT_IOERR;
    }
    impl->started = true;
    return 0;
}

int detsim_io_set_term(struct raft_io *io, raft_term term)
{
    struct detsim_io *impl = io->impl;
    int rv = persist_meta(impl, term, 0);
    if (rv != 0) {
        set_errmsg(io, "persist_meta(term=%" PRIu64 "): %d", term, rv);
    }
    return rv;
}

int detsim_io_set_vote(struct raft_io *io, raft_id server_id)
{
    struct detsim_io *impl = io->impl;
    int rv = persist_meta(impl, impl->meta_term, server_id);
    if (rv != 0) {
        set_errmsg(io, "persist_meta(vote=%" PRIu64 "): %d", server_id, rv);
    }
    return rv;
}

int detsim_io_append(struct raft_io *io,
                     struct raft_io_append *req,
                     const struct raft_entry entries[],
                     unsigned n,
                     raft_io_append_cb cb)
{
    struct detsim_io *impl = io->impl;
    sm_init(&req->sm, dio_sm_invariant, NULL, dio_sm_states, "dio-append",
            DIO_SM_START);
    req->cb = cb;

    int status = 0;
    int rv = ensure_log_fd(impl);
    if (rv != 0) {
        status = rv;
        goto queue_cb;
    }

    /* Ensure header exists if raft_log was just created. */
    if (impl->log_count == 0 && impl->log_start_index == 0) {
        impl->log_start_index = 1;
    }
    rv = log_offsets_ensure(impl, impl->log_count + n);
    if (rv != 0) {
        status = rv;
        goto queue_cb;
    }
    if (impl->log_count == 0) {
        uint8_t lhdr[LOG_HEADER_SIZE];
        uint8_t *p = lhdr;
        put_u32(&p, LOG_MAGIC);
        put_u32(&p, FORMAT_VER);
        put_u64(&p, impl->log_start_index);
        int wrc = pwrite_all_fd(impl->log_fd, lhdr, sizeof(lhdr), 0);
        if (wrc != 0) {
            status = errno_to_raft(-wrc);
            goto queue_cb;
        }
        impl->log_offsets[0] = LOG_HEADER_SIZE;
    }

    uint64_t write_off = impl->log_offsets[impl->log_count];
    if (impl->log_has_torn_tail) {
        if (ftruncate(impl->log_fd, (off_t)write_off) != 0) {
            status = errno_to_raft(errno);
            goto queue_cb;
        }
        impl->log_has_torn_tail = false;
    }

    uint64_t cur_off = write_off;
    for (unsigned i = 0; i < n; i++) {
        uint8_t rhdr[LOG_REC_HDR];
        uint8_t *p = rhdr;
        put_u64(&p, entries[i].term);
        put_u16(&p, entries[i].type);
        put_u16(&p, 0);
        put_u32(&p, (uint32_t)entries[i].buf.len);

        int wrc = pwrite_all_fd(impl->log_fd, rhdr, sizeof(rhdr), cur_off);
        if (wrc != 0) {
            status = errno_to_raft(-wrc);
            goto queue_cb;
        }
        cur_off += LOG_REC_HDR;
        if (entries[i].buf.len > 0) {
            wrc = pwrite_all_fd(impl->log_fd, entries[i].buf.base,
                                entries[i].buf.len, cur_off);
            if (wrc != 0) {
                status = errno_to_raft(-wrc);
                goto queue_cb;
            }
            cur_off += entries[i].buf.len;
        }
    }

    if (fsync(impl->log_fd) != 0) {
        status = errno_to_raft(errno);
        goto queue_cb;
    }

    cur_off = write_off;
    for (unsigned i = 0; i < n; i++) {
        cur_off += LOG_REC_HDR + entries[i].buf.len;
        impl->log_offsets[impl->log_count + 1 + i] = cur_off;
    }
    impl->log_count += n;

queue_cb:
    if (status != 0) {
        set_errmsg(io, "detsim_io_append failed: %d", status);
    }
    struct dio_job *job = calloc(1, sizeof(*job));
    if (job == NULL) {
        sm_fail(&req->sm, DIO_SM_FAIL, RAFT_NOMEM);
        sm_fini(&req->sm);
        return RAFT_NOMEM;
    }
    job->kind = DIO_JOB_APPEND;
    job->status = status;
    job->append.req = req;
    job->append.cb = cb;
    dio_enqueue_job(impl, job);
    return 0;
}

int detsim_io_truncate(struct raft_io *io,
                       struct raft_io_truncate *req,
                       raft_index index)
{
    struct detsim_io *impl = io->impl;
    sm_init(&req->sm, dio_sm_invariant, NULL, dio_sm_states, "dio-trunc",
            DIO_SM_START);

    int rv = ensure_log_fd(impl);
    if (rv != 0) {
        set_errmsg(io, "truncate open log failed: %d", rv);
        sm_fail(&req->sm, DIO_SM_FAIL, rv);
        return rv;
    }

    size_t keep = 0;
    uint64_t new_off = LOG_HEADER_SIZE;
    if (index > impl->log_start_index) {
        size_t rel = (size_t)(index - impl->log_start_index);
        if (rel < impl->log_count) {
            keep = rel;
            new_off = impl->log_offsets[keep];
        } else {
            keep = impl->log_count;
            new_off = impl->log_offsets[keep];
        }
    }

    if (ftruncate(impl->log_fd, (off_t)new_off) != 0) {
        rv = errno_to_raft(errno);
        set_errmsg(io, "truncate ftruncate failed: %d", rv);
        sm_fail(&req->sm, DIO_SM_FAIL, rv);
        return rv;
    }
    if (fsync(impl->log_fd) != 0) {
        rv = errno_to_raft(errno);
        set_errmsg(io, "truncate fsync failed: %d", rv);
        sm_fail(&req->sm, DIO_SM_FAIL, rv);
        return rv;
    }

    impl->log_count = keep;
    impl->log_offsets[keep] = new_off;
    impl->log_has_torn_tail = false;

    /* Defer sm_done + sm_fini + raft_free(req) to uv_idle so caller's
     * sm_relate(append_sm, &req->sm) immediately after return is valid. */
    struct dio_job *job = calloc(1, sizeof(*job));
    if (job == NULL) {
        sm_fail(&req->sm, DIO_SM_FAIL, RAFT_NOMEM);
        return RAFT_NOMEM;
    }
    job->kind = DIO_JOB_TRUNCATE;
    job->status = 0;
    job->truncate.req = req;
    dio_enqueue_job(impl, job);
    return 0;
}

static int compact_log_after_snapshot(struct detsim_io *impl,
                                      raft_index snap_index,
                                      unsigned trailing)
{
    raft_index log_end = (impl->log_count > 0)
                             ? (impl->log_start_index + impl->log_count - 1)
                             : (impl->log_start_index > 0
                                    ? impl->log_start_index - 1
                                    : 0);
    raft_index new_start = snap_index + 1;
    if (trailing > 0) {
        raft_index target = (snap_index + 1 > trailing)
                                ? (snap_index + 1 - trailing)
                                : 1;
        if (target < impl->log_start_index) {
            target = impl->log_start_index;
        }
        if (target <= snap_index + 1) {
            new_start = target;
        }
    }

    /* If existing log does not cover new_start..log_end, write empty log. */
    size_t keep_count = 0;
    uint64_t copy_from = LOG_HEADER_SIZE;
    uint64_t copy_len = 0;
    size_t rel = 0;
    if (impl->log_count > 0 && new_start >= impl->log_start_index &&
        new_start <= log_end) {
        rel = (size_t)(new_start - impl->log_start_index);
        keep_count = impl->log_count - rel;
        copy_from = impl->log_offsets[rel];
        copy_len = impl->log_offsets[impl->log_count] - copy_from;
    } else if (impl->log_count > 0 && new_start > log_end) {
        new_start = snap_index + 1;
    }

    uint8_t *tail_bytes = NULL;
    if (copy_len > 0) {
        int rv = ensure_log_fd(impl);
        if (rv != 0) {
            return rv;
        }
        tail_bytes = malloc((size_t)copy_len);
        if (tail_bytes == NULL) {
            return RAFT_NOMEM;
        }
        ssize_t n = pread_exact_fd(impl->log_fd, tail_bytes, (size_t)copy_len,
                                   copy_from);
        if (n < 0 || (uint64_t)n != copy_len) {
            free(tail_bytes);
            return (n < 0) ? errno_to_raft((int)(-n)) : RAFT_IOERR;
        }
    }

    uint8_t lhdr[LOG_HEADER_SIZE];
    uint8_t *p = lhdr;
    put_u32(&p, LOG_MAGIC);
    put_u32(&p, FORMAT_VER);
    put_u64(&p, new_start);

    /* Close log_fd before atomic rename over raft_log so DetSim's virtual
     * filesystem does not reject replacing an open path. */
    close_log_fd(impl);
    int rv = atomic_write_file(impl->dir, "raft_log", "raft_log.tmp",
                               lhdr, sizeof(lhdr),
                               tail_bytes, (size_t)copy_len,
                               NULL, 0);
    free(tail_bytes);
    if (rv != 0) {
        return rv;
    }

    rv = log_offsets_ensure(impl, keep_count);
    if (rv != 0) {
        return rv;
    }
    uint64_t shift = copy_from - LOG_HEADER_SIZE;
    for (size_t i = 0; i <= keep_count; i++) {
        impl->log_offsets[i] =
            (keep_count == 0) ? LOG_HEADER_SIZE
                              : (impl->log_offsets[rel + i] - shift);
    }
    impl->log_start_index = new_start;
    impl->log_count = keep_count;
    impl->log_has_torn_tail = false;
    return 0;
}

int detsim_io_snapshot_put(struct raft_io *io,
                           unsigned trailing,
                           struct raft_io_snapshot_put *req,
                           const struct raft_snapshot *snapshot,
                           raft_io_snapshot_put_cb cb)
{
    struct detsim_io *impl = io->impl;
    req->cb = cb;

    int status = 0;
    struct raft_buffer cbuf = {0};
    uint8_t *data = NULL;
    size_t data_len = 0;

    int rv = raft_configuration_encode(&snapshot->configuration, &cbuf);
    if (rv != 0) {
        status = rv;
        goto queue_cb;
    }

    for (unsigned i = 0; i < snapshot->n_bufs; i++) {
        data_len += snapshot->bufs[i].len;
    }
    if (data_len > 0) {
        data = malloc(data_len);
        if (data == NULL) {
            status = RAFT_NOMEM;
            goto cleanup;
        }
        size_t pos = 0;
        for (unsigned i = 0; i < snapshot->n_bufs; i++) {
            if (snapshot->bufs[i].len > 0) {
                memcpy(data + pos, snapshot->bufs[i].base,
                       snapshot->bufs[i].len);
                pos += snapshot->bufs[i].len;
            }
        }
    }

    uint8_t hdr[SNAP_HDR_SIZE];
    uint8_t *p = hdr;
    put_u32(&p, SNAP_MAGIC);
    put_u32(&p, FORMAT_VER);
    put_u64(&p, snapshot->index);
    put_u64(&p, snapshot->term);
    put_u64(&p, snapshot->configuration_index);
    put_u32(&p, (uint32_t)cbuf.len);
    put_u64(&p, (uint64_t)data_len);
    uint32_t crc = crc32_update(0, hdr, 44);
    crc = crc32_update(crc, (const uint8_t *)cbuf.base, cbuf.len);
    if (data_len > 0) {
        crc = crc32_update(crc, data, data_len);
    }
    put_u32(&p, crc);

    status = atomic_write_file(impl->dir, "raft_snap", "raft_snap.tmp",
                               hdr, sizeof(hdr),
                               cbuf.base, cbuf.len,
                               data, data_len);
    if (status == 0) {
        status = compact_log_after_snapshot(impl, snapshot->index, trailing);
    }

cleanup:
    free(data);
    raft_free(cbuf.base);

queue_cb:
    if (status != 0) {
        set_errmsg(io, "detsim_io_snapshot_put failed: %d", status);
    }
    struct dio_job *job = calloc(1, sizeof(*job));
    if (job == NULL) {
        return RAFT_NOMEM;
    }
    job->kind = DIO_JOB_SNAPSHOT_PUT;
    job->status = status;
    job->snap_put.req = req;
    job->snap_put.cb = cb;
    dio_enqueue_job(impl, job);
    return 0;
}

int detsim_io_snapshot_get(struct raft_io *io,
                           struct raft_io_snapshot_get *req,
                           raft_io_snapshot_get_cb cb)
{
    struct detsim_io *impl = io->impl;
    req->cb = cb;

    struct raft_snapshot *snap = NULL;
    int status = read_snapshot_file(impl, &snap);

    struct dio_job *job = calloc(1, sizeof(*job));
    if (job == NULL) {
        if (snap != NULL) {
            raft_configuration_close(&snap->configuration);
            for (unsigned i = 0; i < snap->n_bufs; i++) {
                raft_free(snap->bufs[i].base);
            }
            raft_free(snap->bufs);
            raft_free(snap);
        }
        return RAFT_NOMEM;
    }
    job->kind = DIO_JOB_SNAPSHOT_GET;
    job->status = status;
    job->snap_get.req = req;
    job->snap_get.cb = cb;
    job->snap_get.snapshot = snap;
    dio_enqueue_job(impl, job);
    return 0;
}

int detsim_io_send(struct raft_io *io,
                   struct raft_io_send *req,
                   const struct raft_message *message,
                   raft_io_send_cb cb)
{
    struct detsim_io *impl = io->impl;
    req->cb = cb;

    if (impl->closing) {
        return enqueue_simple_send_cb(impl, req, cb, RAFT_CANCELED);
    }

    struct dio_peer *peer = dio_get_peer(impl, message->server_address);
    if (peer == NULL) {
        return enqueue_simple_send_cb(impl, req, cb, RAFT_NOCONNECTION);
    }

    uint8_t *frame = NULL;
    size_t frame_len = 0;
    int rv = encode_raft_message(impl->id, impl->address, message,
                                 &frame, &frame_len);
    if (rv != 0) {
        return enqueue_simple_send_cb(impl, req, cb, rv);
    }

    if (peer->conn != NULL && peer->conn->connected && !peer->conn->closing) {
        return dio_write_frame(impl, peer->conn, frame, frame_len, req, cb);
    }

    struct dio_pending_send *ps = calloc(1, sizeof(*ps));
    if (ps == NULL) {
        free(frame);
        return RAFT_NOMEM;
    }
    ps->frame = frame;
    ps->len = frame_len;
    ps->req = req;
    ps->cb = cb;
    if (peer->out_tail != NULL) {
        peer->out_tail->next = ps;
    } else {
        peer->out_head = ps;
    }
    peer->out_tail = ps;

    if (peer->conn == NULL) {
        rv = dio_start_connect(impl, peer);
        if (rv != 0) {
            dio_fail_peer_queue(impl, peer);
        }
    }
    return 0;
}

raft_time detsim_io_time(struct raft_io *io)
{
    struct detsim_io *impl = io->impl;
    struct timeval tv;
    if (gettimeofday(&tv, NULL) != 0) {
        return impl->last_time_ms;
    }
    uint64_t ms = (uint64_t)tv.tv_sec * 1000ULL + (uint64_t)(tv.tv_usec / 1000);
    if (ms < impl->last_time_ms) {
        return impl->last_time_ms;
    }
    impl->last_time_ms = ms;
    return ms;
}

int detsim_io_random(struct raft_io *io, int min, int max)
{
    struct detsim_io *impl = io->impl;
    if (max <= min) {
        return min;
    }
    uint32_t r = 0;
    ssize_t n = getrandom(&r, sizeof(r), 0);
    if (n != (ssize_t)sizeof(r)) {
        impl->rng_fallback_ctr = impl->rng_fallback_ctr * 6364136223846793005ULL +
                                 1442695040888963407ULL;
        r = (uint32_t)(impl->rng_fallback_ctr >> 32) ^ (uint32_t)impl->id;
    }
    uint32_t span = (uint32_t)(max - min);
    return min + (int)(r % span);
}

int detsim_io_async_work(struct raft_io *io,
                         struct raft_io_async_work *req,
                         raft_io_async_work_cb cb)
{
    struct detsim_io *impl = io->impl;
    req->cb = cb;

    struct dio_job *job = calloc(1, sizeof(*job));
    if (job == NULL) {
        return RAFT_NOMEM;
    }
    job->kind = DIO_JOB_ASYNC_WORK;
    job->status = 0;
    job->async_work.req = req;
    job->async_work.cb = cb;
    dio_enqueue_job(impl, job);
    return 0;
}

int detsim_io_timer_start(struct raft_io *io,
                          struct raft_timer *req,
                          uint64_t timeout,
                          uint64_t repeat,
                          raft_timer_cb cb)
{
    struct detsim_io *impl = io->impl;
    struct dio_timer *t = calloc(1, sizeof(*t));
    if (t == NULL) {
        return RAFT_NOMEM;
    }
    t->req = req;
    t->repeat = repeat;
    t->handle.data = t;
    int rv = uv_timer_init(impl->loop, &t->handle);
    if (rv != 0) {
        free(t);
        return RAFT_IOERR;
    }
    req->cb = cb;
    req->handle = t;
    rv = uv_timer_start(&t->handle, dio_raft_timer_cb, timeout, repeat);
    if (rv != 0) {
        t->closing = true;
        uv_close((uv_handle_t *)&t->handle, dio_raft_timer_close_cb);
        req->handle = NULL;
        return RAFT_IOERR;
    }
    return 0;
}

int detsim_io_timer_stop(struct raft_io *io, struct raft_timer *req)
{
    (void)io;
    struct dio_timer *t = req->handle;
    if (t == NULL || t->closing) {
        return 0;
    }
    t->closing = true;
    t->req = NULL;
    req->handle = NULL;
    uv_timer_stop(&t->handle);
    uv_close((uv_handle_t *)&t->handle, dio_raft_timer_close_cb);
    return 0;
}

/* ------------------------------------------------------------------ */
/* Upstream raft_uv_* & dqlite proxy entry points                      */
/* ------------------------------------------------------------------ */

int raft_uv_init(struct raft_io *io,
                 struct uv_loop_s *loop,
                 const char *dir,
                 struct raft_uv_transport *transport)
{
    (void)transport;
    struct detsim_io *impl = calloc(1, sizeof(*impl));
    if (impl == NULL) {
        return RAFT_NOMEM;
    }
    impl->io = io;
    impl->loop = loop;
    impl->log_fd = -1;
    impl->dir = strdup(dir);
    if (impl->dir == NULL) {
        free(impl);
        return RAFT_NOMEM;
    }

    memset(io, 0, sizeof(*io));
    io->version = 3;
    io->impl = impl;
    io->init = detsim_io_init;
    io->close = detsim_io_close;
    io->load = detsim_io_load;
    io->start = detsim_io_start;
    io->bootstrap = detsim_io_bootstrap;
    io->recover = detsim_io_recover;
    io->set_term = detsim_io_set_term;
    io->set_vote = detsim_io_set_vote;
    io->send = detsim_io_send;
    io->append = detsim_io_append;
    io->truncate = detsim_io_truncate;
    io->snapshot_put = detsim_io_snapshot_put;
    io->snapshot_get = detsim_io_snapshot_get;
    io->time = detsim_io_time;
    io->random = detsim_io_random;
    io->async_work = detsim_io_async_work;
    io->timer_start = detsim_io_timer_start;
    io->timer_stop = detsim_io_timer_stop;
    return 0;
}

void raft_uv_close(struct raft_io *io)
{
    struct detsim_io *impl = io->impl;
    if (impl == NULL) {
        return;
    }
    close_log_fd(impl);
    while (impl->peers != NULL) {
        struct dio_peer *p = impl->peers;
        impl->peers = p->next;
        free(p);
    }
    free(impl->log_offsets);
    free(impl->address);
    free(impl->dir);
    free(impl);
    io->impl = NULL;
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

/* dqlite transport entry points */
int transportDefaultConnect(void *arg, const char *address, int *fd)
{
    (void)arg;
    char host[64];
    uint16_t port = 0;
    if (!parse_host_port(address, host, sizeof(host), &port)) {
        return RAFT_NOCONNECTION;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, host, &addr.sin_addr) != 1) {
        return RAFT_NOCONNECTION;
    }
    int s = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (s < 0) {
        return RAFT_NOCONNECTION;
    }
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

void raftProxyClose(struct raft_uv_transport *transport)
{
    (void)transport;
}

void raftProxyAccept(struct raft_uv_transport *transport,
                     raft_id id,
                     const char *address,
                     struct uv_stream_s *stream)
{
    (void)transport;
    (void)id;
    (void)address;
    (void)stream;
}

void raftProxySetConnectFunc(struct raft_uv_transport *transport,
                             int (*f)(void *, const char *, int *),
                             void *arg)
{
    (void)transport;
    (void)f;
    (void)arg;
}
