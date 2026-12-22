/*
 * Single-threaded dqlite node entry point for DetSim.
 *
 * Usage: dqlite-detsim-node <id> <address> <data-dir> [peer-list]
 *
 * Unlike dqlite_node_start(), this entry point does not acquire a directory
 * lock and does not create a thread. The ordinary libuv loop runs on the main
 * thread, while the minimal Raft implementation supplies leader/apply
 * semantics.  With a peer list this is a fixed three-server in-memory Raft
 * cluster (node 1 is the static initial leader).
 */

#include "dqlite.h"
#include "server.h"
#include "tracing.h"
#include "detsim_raft_mock.h"

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

int main(int argc, char **argv)
{
    if (argc != 4 && argc != 5) {
        fprintf(stderr,
                "usage: %s <id> <address> <data-dir> [peer-list]\n", argv[0]);
        return 2;
    }
    /* DetSim does not model io_uring. libuv 1.48 probes it by default and
     * would otherwise fail or take a different event-loop path. */
    setenv("UV_USE_IO_URING", "0", 1);
    dqliteTracingMaybeEnable(true);
    errno = 0;
    char *end = NULL;
    unsigned long long id = strtoull(argv[1], &end, 10);
    if (errno != 0 || end == argv[1] || *end != '\0' || id == 0) {
        fprintf(stderr, "invalid node id: %s\n", argv[1]);
        return 2;
    }
    dqlite_node *node = NULL;
    int rv = dqlite_node_create((dqlite_node_id)id, argv[2], argv[3], &node);
    if (rv != DQLITE_OK) {
        fprintf(stderr, "dqlite_node_create failed: %d\n", rv);
        return 1;
    }
    rv = dqlite_node_set_bind_address(node, argv[2]);
    if (rv != DQLITE_OK) {
        fprintf(stderr, "dqlite_node_set_bind_address failed: %d\n", rv);
        dqlite_node_destroy(node);
        return 1;
    }
    /* dqlite's config leaves busy_timeout at zero unless the application sets
     * it. Multi-client writes legitimately wait behind db->active_leader, so
     * configure a finite busy window as dqlite's own concurrency tests do.
     * Under DetSim this timer only expires when virtual time is advanced. */
    rv = dqlite_node_set_busy_timeout(node, 10000);
    if (rv != DQLITE_OK) {
        fprintf(stderr, "dqlite_node_set_busy_timeout failed: %d\n", rv);
        dqlite_node_destroy(node);
        return 1;
    }
    if (argc == 5) {
        detsim_raft_set_peers(argv[4]);
        fprintf(stderr, "dqlite-detsim-node peers: %s\n", argv[4]);
    }
    fprintf(stderr, "dqlite-detsim-node listening on %s (id=%llu)\n",
            dqlite_node_get_bind_address(node), id);
    fflush(stderr);
    rv = dqlite__run(node);
    if (rv != 0) {
        fprintf(stderr, "dqlite__run failed: %d\n", rv);
        return 1;
    }
    return 0;
}
