/*
 * Single-threaded real-Raft dqlite node entry point for DetSim.
 *
 * Usage:
 *   dqlite-detsim-node-raft <id> <addr> <data_dir> <peers>
 *       [--snapshot-threshold N] [--snapshot-trailing N]
 *       [--election-ms N] [--heartbeat-ms N]
 *
 * Runs unmodified upstream src/raft/ on the main thread's libuv loop using
 * the synchronous-VFS + real-TCP raft_io backend in detsim_raft_io.c.
 */

#include "dqlite.h"
#include "server.h"
#include "tracing.h"
#include "detsim_raft_io.h"

#include <errno.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

/* Exposed for DetSim inspection/oracle scripts. */
struct dqlite_node *detsim_active_node = NULL;

static int parse_u32_arg(const char *s, unsigned *out)
{
    errno = 0;
    char *end = NULL;
    unsigned long v = strtoul(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || v == 0 || v > 0xffffffffUL) {
        return -1;
    }
    *out = (unsigned)v;
    return 0;
}

static int parse_u32_allow_zero(const char *s, unsigned *out)
{
    errno = 0;
    char *end = NULL;
    unsigned long v = strtoul(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || v > 0xffffffffUL) {
        return -1;
    }
    *out = (unsigned)v;
    return 0;
}

static int ensure_data_dir(const char *dir)
{
    if (dir == NULL || dir[0] == '\0') {
        return -1;
    }
    char *buf = strdup(dir);
    if (buf == NULL) {
        return -1;
    }
    for (char *p = buf + 1; *p != '\0'; p++) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(buf, 0755) != 0 && errno != EEXIST) {
                free(buf);
                return -1;
            }
            *p = '/';
        }
    }
    int rc = (mkdir(buf, 0755) == 0 || errno == EEXIST) ? 0 : -1;
    free(buf);
    return rc;
}

static int parse_and_bootstrap(struct dqlite_node *node, const char *peers_spec)
{
    struct raft_configuration conf;
    raft_configuration_init(&conf);

    char *copy = strdup(peers_spec);
    if (copy == NULL) {
        raft_configuration_close(&conf);
        return RAFT_NOMEM;
    }

    int rv = 0;
    unsigned count = 0;
    char *save = NULL;
    for (char *tok = strtok_r(copy, ",", &save); tok != NULL;
         tok = strtok_r(NULL, ",", &save)) {
        char *at = strchr(tok, '@');
        if (at == NULL) {
            fprintf(stderr, "invalid peer entry (expected id@host:port): %s\n",
                    tok);
            rv = RAFT_INVALID;
            break;
        }
        *at = '\0';
        const char *id_str = tok;
        const char *addr_str = at + 1;
        errno = 0;
        char *end = NULL;
        unsigned long long pid = strtoull(id_str, &end, 10);
        if (errno != 0 || end == id_str || *end != '\0' || pid == 0 ||
            addr_str[0] == '\0') {
            fprintf(stderr, "invalid peer id/addr: %s@%s\n", id_str, addr_str);
            rv = RAFT_INVALID;
            break;
        }
        rv = raft_configuration_add(&conf, (raft_id)pid, addr_str, RAFT_VOTER);
        if (rv != 0) {
            fprintf(stderr, "raft_configuration_add failed: %d\n", rv);
            break;
        }
        count++;
    }
    free(copy);

    if (rv == 0 && count == 0) {
        fprintf(stderr, "empty peer list\n");
        rv = RAFT_INVALID;
    }
    if (rv == 0) {
        rv = raft_bootstrap(&node->raft, &conf);
        if (rv == RAFT_CANTBOOTSTRAP) {
            rv = 0;
        }
    }
    raft_configuration_close(&conf);
    return rv;
}

static void usage(const char *prog)
{
    fprintf(stderr,
            "usage: %s <id> <addr> <data_dir> <peers> "
            "[--snapshot-threshold N] [--snapshot-trailing N] "
            "[--election-ms N] [--heartbeat-ms N]\n",
            prog);
}

int main(int argc, char **argv)
{
    if (argc < 5) {
        usage(argv[0]);
        return 2;
    }

    unsigned election_ms = 300;
    unsigned heartbeat_ms = 100;
    unsigned snapshot_threshold = 1024;
    unsigned snapshot_trailing = 8192;

    for (int i = 5; i < argc; i++) {
        if (strcmp(argv[i], "--snapshot-threshold") == 0 && i + 1 < argc) {
            if (parse_u32_arg(argv[++i], &snapshot_threshold) != 0) {
                fprintf(stderr, "invalid --snapshot-threshold\n");
                return 2;
            }
        } else if (strcmp(argv[i], "--snapshot-trailing") == 0 && i + 1 < argc) {
            if (parse_u32_allow_zero(argv[++i], &snapshot_trailing) != 0) {
                fprintf(stderr, "invalid --snapshot-trailing\n");
                return 2;
            }
        } else if (strcmp(argv[i], "--election-ms") == 0 && i + 1 < argc) {
            if (parse_u32_arg(argv[++i], &election_ms) != 0) {
                fprintf(stderr, "invalid --election-ms\n");
                return 2;
            }
        } else if (strcmp(argv[i], "--heartbeat-ms") == 0 && i + 1 < argc) {
            if (parse_u32_arg(argv[++i], &heartbeat_ms) != 0) {
                fprintf(stderr, "invalid --heartbeat-ms\n");
                return 2;
            }
        } else {
            fprintf(stderr, "unknown or incomplete option: %s\n", argv[i]);
            usage(argv[0]);
            return 2;
        }
    }

    if (heartbeat_ms >= election_ms) {
        fprintf(stderr, "heartbeat-ms (%u) must be < election-ms (%u)\n",
                heartbeat_ms, election_ms);
        return 2;
    }

    /* DetSim does not model io_uring. */
    setenv("UV_USE_IO_URING", "0", 1);
    signal(SIGPIPE, SIG_IGN);
    dqliteTracingMaybeEnable(true);

    errno = 0;
    char *end = NULL;
    unsigned long long id = strtoull(argv[1], &end, 10);
    if (errno != 0 || end == argv[1] || *end != '\0' || id == 0) {
        fprintf(stderr, "invalid node id: %s\n", argv[1]);
        return 2;
    }
    const char *addr = argv[2];
    const char *data_dir = argv[3];
    const char *peers = argv[4];

    if (ensure_data_dir(data_dir) != 0) {
        fprintf(stderr, "mkdir(%s) failed: %s\n", data_dir, strerror(errno));
        return 1;
    }

    dqlite_node *node = NULL;
    int rv = dqlite_node_create((dqlite_node_id)id, addr, data_dir, &node);
    if (rv != DQLITE_OK) {
        fprintf(stderr, "dqlite_node_create failed: %d\n", rv);
        return 1;
    }
    detsim_active_node = node;

    rv = dqlite_node_set_bind_address(node, addr);
    if (rv != DQLITE_OK) {
        fprintf(stderr, "dqlite_node_set_bind_address(%s) failed: %d\n",
                addr, rv);
        detsim_active_node = NULL;
        dqlite_node_destroy(node);
        return 1;
    }

    rv = dqlite_node_set_busy_timeout(node, 10000);
    if (rv != DQLITE_OK) {
        fprintf(stderr, "dqlite_node_set_busy_timeout failed: %d\n", rv);
        detsim_active_node = NULL;
        dqlite_node_destroy(node);
        return 1;
    }

    raft_set_election_timeout(&node->raft, election_ms);
    raft_set_heartbeat_timeout(&node->raft, heartbeat_ms);
    raft_set_snapshot_threshold(&node->raft, snapshot_threshold);
    raft_set_snapshot_trailing(&node->raft, snapshot_trailing);

    if (!detsim_io_has_state(data_dir)) {
        rv = parse_and_bootstrap(node, peers);
        if (rv != 0) {
            fprintf(stderr, "bootstrap failed: %d\n", rv);
            detsim_active_node = NULL;
            dqlite_node_destroy(node);
            return 1;
        }
        fprintf(stderr, "dqlite-detsim-node-raft bootstrapped id=%llu peers=%s\n",
                id, peers);
    } else {
        fprintf(stderr, "dqlite-detsim-node-raft reloading persisted state id=%llu\n",
                id);
    }

    fprintf(stderr,
            "dqlite-detsim-node-raft listening on %s (id=%llu, election=%u, heartbeat=%u, snap_thresh=%u, snap_trail=%u)\n",
            dqlite_node_get_bind_address(node), id, election_ms, heartbeat_ms,
            snapshot_threshold, snapshot_trailing);
    fflush(stderr);

    rv = dqlite__run(node);
    detsim_active_node = NULL;
    if (rv != 0) {
        fprintf(stderr, "dqlite__run failed: %d (%s)\n", rv,
                dqlite_node_errmsg(node));
        return 1;
    }
    return 0;
}
