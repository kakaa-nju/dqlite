/* Internal interface for the DetSim single-node Raft mock. */

#ifndef DQLITE_DETSIM_RAFT_MOCK_H_
#define DQLITE_DETSIM_RAFT_MOCK_H_

#include "raft.h"

#include <uv.h>

int detsim_raft_async_work(struct raft_io *io,
                           struct raft_io_async_work *req,
                           raft_io_async_work_cb cb);

/* Fixed peer list in the form "id@host:port,id@host:port,..." where the
 * port is each node's dqlite client listen port.  Raft RPC uses port+1000. */
void detsim_raft_set_peers(const char *spec);

#endif /* DQLITE_DETSIM_RAFT_MOCK_H_ */
