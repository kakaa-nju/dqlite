/*
 * Single-threaded synchronous-VFS + real-TCP libuv raft_io backend for
 * running unmodified upstream src/raft/ under DetSim.
 */

#ifndef DQLITE_DETSIM_RAFT_IO_H_
#define DQLITE_DETSIM_RAFT_IO_H_

#include "../raft.h"

#include <uv.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Fixed port offset added to a server's dqlite client port for Raft RPCs. */
#define DETSIM_RAFT_PORT_OFFSET 1000

/*
 * Global (non-static, non-inline) raft_io vtable entry points so DetSim
 * Caller-PC ChoosePoint filters can target them cleanly.
 */
int detsim_io_init(struct raft_io *io, raft_id id, const char *address);
void detsim_io_close(struct raft_io *io, raft_io_close_cb cb);
int detsim_io_load(struct raft_io *io,
                   raft_term *term,
                   raft_id *voted_for,
                   struct raft_snapshot **snapshot,
                   raft_index *start_index,
                   struct raft_entry *entries[],
                   size_t *n_entries);
int detsim_io_start(struct raft_io *io,
                    unsigned msecs,
                    raft_io_tick_cb tick,
                    raft_io_recv_cb recv);
int detsim_io_bootstrap(struct raft_io *io,
                        const struct raft_configuration *conf);
int detsim_io_recover(struct raft_io *io,
                      const struct raft_configuration *conf);
int detsim_io_set_term(struct raft_io *io, raft_term term);
int detsim_io_set_vote(struct raft_io *io, raft_id server_id);
int detsim_io_send(struct raft_io *io,
                   struct raft_io_send *req,
                   const struct raft_message *message,
                   raft_io_send_cb cb);
int detsim_io_append(struct raft_io *io,
                     struct raft_io_append *req,
                     const struct raft_entry entries[],
                     unsigned n,
                     raft_io_append_cb cb);
int detsim_io_truncate(struct raft_io *io,
                       struct raft_io_truncate *req,
                       raft_index index);
int detsim_io_snapshot_put(struct raft_io *io,
                           unsigned trailing,
                           struct raft_io_snapshot_put *req,
                           const struct raft_snapshot *snapshot,
                           raft_io_snapshot_put_cb cb);
int detsim_io_snapshot_get(struct raft_io *io,
                           struct raft_io_snapshot_get *req,
                           raft_io_snapshot_get_cb cb);
raft_time detsim_io_time(struct raft_io *io);
int detsim_io_random(struct raft_io *io, int min, int max);
int detsim_io_async_work(struct raft_io *io,
                         struct raft_io_async_work *req,
                         raft_io_async_work_cb cb);
int detsim_io_timer_start(struct raft_io *io,
                          struct raft_timer *req,
                          uint64_t timeout,
                          uint64_t repeat,
                          raft_timer_cb cb);
int detsim_io_timer_stop(struct raft_io *io, struct raft_timer *req);

/* Check whether persisted Raft state (<data_dir>/raft_log or raft_snap) exists. */
int detsim_io_has_state(const char *data_dir);

#ifdef __cplusplus
}
#endif

#endif /* DQLITE_DETSIM_RAFT_IO_H_ */
