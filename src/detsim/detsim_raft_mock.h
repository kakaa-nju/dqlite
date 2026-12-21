/* Internal interface for the DetSim single-node Raft mock. */

#ifndef DQLITE_DETSIM_RAFT_MOCK_H_
#define DQLITE_DETSIM_RAFT_MOCK_H_

#include "raft.h"

#include <uv.h>

int detsim_raft_async_work(struct raft_io *io,
                           struct raft_io_async_work *req,
                           raft_io_async_work_cb cb);

#endif /* DQLITE_DETSIM_RAFT_MOCK_H_ */
