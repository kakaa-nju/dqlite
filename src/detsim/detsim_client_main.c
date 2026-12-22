/*
 * Small blocking client used to exercise a dqlite node under DetSim.
 *
 * Usage:
 *   dqlite-detsim-client <address>                 simple transaction probe
 *   dqlite-detsim-client <address> prepared        prepared statements
 *   dqlite-detsim-client <address> stream          fragmented row stream
 *   dqlite-detsim-client <address> multi A|B       two-client concurrency
 *   dqlite-detsim-client <address> snapshot        snapshot/resume probe
 *
 * All modes use the real dqlite wire protocol.
 */

#include "client/protocol.h"
#include "protocol.h"
#include "transport.h"

#include <errno.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static bool retry_connect = false;

static int open_db(struct client_proto *client, const char *address)
{
    int rv = -1;
    /* Multi-server configurations may start a client before the leader's
     * listener is ready; they pass --retry so the client behaves like a real
     * client with a retry loop.  Single-server probes keep fail-fast semantics
     * so their small state space stays small. */
    int max_attempts = retry_connect ? 200 : 1;
    for (int attempt = 0; attempt < max_attempts; attempt++) {
        rv = clientOpen(client, address, 1);
        if (rv == 0) break;
        if (attempt + 1 < max_attempts) usleep(1000);
    }
    if (rv != 0) {
        fprintf(stderr, "clientOpen failed: %d\n", rv);
        return rv;
    }
    rv = clientSendHandshake(client, NULL);
    if (rv == 0) rv = clientSendOpen(client, "test", NULL);
    if (rv == 0) rv = clientRecvDb(client, NULL);
    if (rv != 0) {
        fprintf(stderr, "handshake/open failed: %d (%" PRIu64 ": %s)\n", rv,
                client->errcode,
                client->errmsg != NULL ? client->errmsg : "");
    }
    return rv;
}

static void report_error(const char *where, struct client_proto *client, int rv)
{
    fprintf(stderr, "%s failed: %d (%" PRIu64 ": %s)\n", where, rv,
            client->errcode, client->errmsg != NULL ? client->errmsg : "");
}

static int send_sql(struct client_proto *client, const char *sql,
                    uint64_t *rows_affected)
{
    int rv = clientSendExecSQL(client, sql, NULL, 0, NULL);
    if (rv != 0) return rv;
    return clientRecvResult(client, NULL, rows_affected, NULL);
}

static int exec_sql(struct client_proto *client, const char *sql,
                    uint64_t *rows_affected)
{
    int rv = send_sql(client, sql, rows_affected);
    if (rv != 0) report_error("exec", client, rv);
    return rv;
}

static int query_count_sum(struct client_proto *client, const char *sql,
                           int64_t *count, int64_t *sum)
{
    int rv = clientSendQuerySQL(client, sql, NULL, 0, NULL);
    if (rv != 0) return rv;
    bool done = false;
    bool found = false;
    do {
        struct rows rows = {0};
        rv = clientRecvRows(client, &rows, &done, NULL);
        if (rv != 0) {
            clientCloseRows(&rows);
            return rv;
        }
        for (struct row *row = rows.next; row != NULL; row = row->next) {
            if (row->values[0].type != SQLITE_INTEGER ||
                (sum != NULL && row->values[1].type != SQLITE_INTEGER)) {
                clientCloseRows(&rows);
                return DQLITE_CLIENT_PROTO_ERROR;
            }
            if (!found) {
                *count = row->values[0].integer;
                if (sum != NULL) *sum = row->values[1].integer;
                found = true;
            }
        }
        clientCloseRows(&rows);
    } while (!done);
    return found ? 0 : DQLITE_CLIENT_PROTO_ERROR;
}

static int simple_mode(struct client_proto *client)
{
    uint64_t affected = 0;
    int rv = exec_sql(client,
                      "CREATE TABLE detsim_t (id INTEGER, name TEXT)",
                      &affected);
    if (rv == 0)
        rv = exec_sql(client, "INSERT INTO detsim_t VALUES (1, 'hello')",
                      &affected);
    if (rv == 0)
        rv = exec_sql(client, "INSERT INTO detsim_t VALUES (2, 'world')",
                      &affected);
    if (rv != 0) return rv;

    rv = clientSendQuerySQL(client,
                            "SELECT id, name FROM detsim_t ORDER BY id",
                            NULL, 0, NULL);
    if (rv != 0) return rv;
    unsigned total_rows = 0;
    bool done = false;
    do {
        struct rows rows = {0};
        rv = clientRecvRows(client, &rows, &done, NULL);
        if (rv != 0) {
            clientCloseRows(&rows);
            return rv;
        }
        for (struct row *row = rows.next; row != NULL; row = row->next) {
            total_rows++;
            if (row->values[0].type != SQLITE_INTEGER ||
                row->values[1].type != SQLITE_TEXT) {
                clientCloseRows(&rows);
                return DQLITE_CLIENT_PROTO_ERROR;
            }
            fprintf(stdout, "row %" PRId64 " %s\n", row->values[0].integer,
                    row->values[1].text);
        }
        clientCloseRows(&rows);
    } while (!done);
    if (total_rows != 2) {
        fprintf(stderr, "expected 2 rows, got %u\n", total_rows);
        return DQLITE_CLIENT_PROTO_ERROR;
    }
    puts("DQLITE_DETSIM_OK");
    return 0;
}

static int prepared_mode(struct client_proto *client)
{
    uint64_t affected = 0;
    int rv = exec_sql(client,
                      "CREATE TABLE prep (id INTEGER PRIMARY KEY, name TEXT)",
                      &affected);
    if (rv != 0) return rv;

    uint32_t insert_stmt = 0;
    rv = clientSendPrepare(client,
                           "INSERT INTO prep (id, name) VALUES (?, ?)", NULL);
    if (rv == 0)
        rv = clientRecvStmt(client, &insert_stmt, NULL, NULL, NULL);
    if (rv != 0) {
        report_error("prepare insert", client, rv);
        return rv;
    }
    struct value params[2] = {0};
    params[0].type = SQLITE_INTEGER;
    params[0].integer = 1;
    params[1].type = SQLITE_TEXT;
    params[1].text = "alpha";
    rv = clientSendExec(client, insert_stmt, params, 2, NULL);
    if (rv == 0) rv = clientRecvResult(client, NULL, &affected, NULL);
    if (rv == 0) {
        params[0].integer = 2;
        params[1].text = "beta";
        rv = clientSendExec(client, insert_stmt, params, 2, NULL);
        if (rv == 0) rv = clientRecvResult(client, NULL, &affected, NULL);
    }
    if (rv == 0) rv = clientSendFinalize(client, insert_stmt, NULL);
    if (rv == 0) rv = clientRecvEmpty(client, NULL);
    if (rv != 0) {
        report_error("prepared insert", client, rv);
        return rv;
    }

    uint32_t select_stmt = 0;
    rv = clientSendPrepare(client,
                           "SELECT name FROM prep WHERE id = ?", NULL);
    if (rv == 0)
        rv = clientRecvStmt(client, &select_stmt, NULL, NULL, NULL);
    if (rv != 0) {
        report_error("prepare select", client, rv);
        return rv;
    }
    struct value id_param = {0};
    id_param.type = SQLITE_INTEGER;
    id_param.integer = 2;
    rv = clientSendQuery(client, select_stmt, &id_param, 1, NULL);
    if (rv == 0) {
        bool done = false;
        bool saw_beta = false;
        do {
            struct rows rows = {0};
            rv = clientRecvRows(client, &rows, &done, NULL);
            if (rv != 0) {
                clientCloseRows(&rows);
                break;
            }
            for (struct row *row = rows.next; row != NULL; row = row->next) {
                if (row->values[0].type != SQLITE_TEXT) {
                    rv = DQLITE_CLIENT_PROTO_ERROR;
                } else if (strcmp(row->values[0].text, "beta") == 0) {
                    saw_beta = true;
                }
            }
            clientCloseRows(&rows);
        } while (!done && rv == 0);
        if (rv == 0 && !saw_beta) rv = DQLITE_CLIENT_PROTO_ERROR;
    }
    if (rv == 0) rv = clientSendFinalize(client, select_stmt, NULL);
    if (rv == 0) rv = clientRecvEmpty(client, NULL);
    if (rv != 0) {
        report_error("prepared select", client, rv);
        return rv;
    }
    puts("PREPARED_OK");
    return 0;
}

static int stream_mode(struct client_proto *client)
{
    const char *sql =
        "WITH RECURSIVE seq(x) AS ("
        "VALUES(1) UNION ALL SELECT x+1 FROM seq WHERE x < 300"
        ") SELECT x, printf('row-%04d', x) FROM seq";
    int rv = clientSendQuerySQL(client, sql, NULL, 0, NULL);
    if (rv != 0) {
        report_error("stream query send", client, rv);
        return rv;
    }
    unsigned batches = 0;
    unsigned rows_total = 0;
    bool done = false;
    do {
        struct rows rows = {0};
        rv = clientRecvRows(client, &rows, &done, NULL);
        if (rv != 0) {
            report_error("stream query recv", client, rv);
            clientCloseRows(&rows);
            return rv;
        }
        batches++;
        for (struct row *row = rows.next; row != NULL; row = row->next) {
            rows_total++;
            if (row->values[0].type != SQLITE_INTEGER ||
                row->values[1].type != SQLITE_TEXT) {
                clientCloseRows(&rows);
                return DQLITE_CLIENT_PROTO_ERROR;
            }
            char expected[32];
            snprintf(expected, sizeof(expected), "row-%04u", rows_total);
            if (row->values[0].integer != (int64_t)rows_total ||
                strcmp(row->values[1].text, expected) != 0) {
                fprintf(stderr, "unexpected stream row %u: %" PRId64 " %s\n",
                        rows_total, row->values[0].integer,
                        row->values[1].text);
                clientCloseRows(&rows);
                return DQLITE_CLIENT_PROTO_ERROR;
            }
        }
        clientCloseRows(&rows);
    } while (!done);
    if (batches <= 1 || rows_total != 300) {
        fprintf(stderr, "stream incomplete: batches=%u rows=%u\n", batches,
                rows_total);
        return DQLITE_CLIENT_PROTO_ERROR;
    }
    printf("STREAM_BATCHES=%u STREAM_ROWS=%u\n", batches, rows_total);
    puts("STREAM_OK");
    return 0;
}

static int multi_mode(struct client_proto *client, const char *role)
{
    const int base = role[0] == 'A' ? 1 : 2;
    const char *owner = role[0] == 'A' ? "A" : "B";
    uint64_t affected = 0;
    int rv = 0;
    if (role[0] == 'A') {
        rv = exec_sql(client,
                      "CREATE TABLE IF NOT EXISTS mt (id INTEGER PRIMARY KEY, "
                      "owner TEXT)",
                      &affected);
        if (rv != 0) return rv;
    } else {
        /* Do not race concurrent DDL: wait for A's committed schema. */
        int64_t tables = 0;
        for (int attempt = 0; attempt < 200; attempt++) {
            rv = query_count_sum(
                client,
                "SELECT COUNT(*), 0 FROM sqlite_master WHERE type='table' "
                "AND name='mt'",
                &tables, NULL);
            if (rv != 0) {
                report_error("multi schema wait", client, rv);
                return rv;
            }
            if (tables == 1) break;
        }
        if (tables != 1) return DQLITE_CLIENT_PROTO_ERROR;
    }
    for (int i = 0; i < 3; i++) {
        char sql[96];
        snprintf(sql, sizeof(sql), "INSERT INTO mt (id, owner) VALUES (%d, '%s')",
                 base + 2 * i, owner);
        rv = exec_sql(client, sql, &affected);
        if (rv != 0) return rv;
    }

    int64_t count = 0;
    int64_t sum = 0;
    for (int attempt = 0; attempt < 80; attempt++) {
        rv = query_count_sum(client,
                             "SELECT COUNT(*), COALESCE(SUM(id), 0) FROM mt",
                             &count, &sum);
        if (rv != 0) {
            report_error("multi verify", client, rv);
            return rv;
        }
        if (count == 6 && sum == 21) break;
    }
    if (count != 6 || sum != 21) {
        fprintf(stderr, "multi visibility mismatch: count=%" PRId64
                        " sum=%" PRId64 "\n",
                count, sum);
        return DQLITE_CLIENT_PROTO_ERROR;
    }
    printf("MULTI_%s_OK count=%" PRId64 " sum=%" PRId64 "\n", owner, count,
           sum);
    return 0;
}

static int nulls_mode(struct client_proto *client)
{
    uint64_t affected = 0;
    int rv = exec_sql(client,
                      "CREATE TABLE nulls (i INTEGER, t TEXT, r REAL, b BLOB, "
                      "flag BOOLEAN, dt DATETIME, d DATE, ts TIMESTAMP)",
                      &affected);
    if (rv == 0)
        rv = exec_sql(client,
                      "INSERT INTO nulls VALUES "
                      "(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
                      &affected);
    if (rv == 0)
        rv = exec_sql(client,
                      "INSERT INTO nulls VALUES "
                      "(0, '', 0.0, x'00', 0, '', '', '')",
                      &affected);
    if (rv != 0) return rv;
    rv = clientSendQuerySQL(client, "SELECT * FROM nulls ORDER BY rowid",
                            NULL, 0, NULL);
    if (rv != 0) return rv;
    unsigned row_index = 0;
    bool done = false;
    do {
        struct rows rows = {0};
        rv = clientRecvRows(client, &rows, &done, NULL);
        if (rv != 0) {
            clientCloseRows(&rows);
            return rv;
        }
        for (struct row *row = rows.next; row != NULL; row = row->next) {
            row_index++;
            if (row_index == 1) {
                for (unsigned i = 0; i < 8; i++) {
                    if (row->values[i].type != SQLITE_NULL) {
                        fprintf(stderr, "NULLS_FAIL row=1 col=%u type=%d\n", i,
                                row->values[i].type);
                        clientCloseRows(&rows);
                        return DQLITE_CLIENT_PROTO_ERROR;
                    }
                }
            } else if (row_index == 2) {
                if (row->values[4].type != DQLITE_BOOLEAN ||
                    row->values[5].type != DQLITE_ISO8601 ||
                    row->values[6].type != DQLITE_ISO8601 ||
                    row->values[7].type != DQLITE_ISO8601) {
                    fprintf(stderr,
                            "NULLS_FAIL typed row: flag=%d datetime=%d date=%d "
                            "timestamp=%d\n",
                            row->values[4].type, row->values[5].type,
                            row->values[6].type, row->values[7].type);
                    clientCloseRows(&rows);
                    return DQLITE_CLIENT_PROTO_ERROR;
                }
            }
        }
        clientCloseRows(&rows);
    } while (!done);
    if (row_index != 2) return DQLITE_CLIENT_PROTO_ERROR;
    puts("NULLS_OK");
    return 0;
}

static int returning_mode(struct client_proto *client)
{
    uint64_t affected = 0;
    int rv = exec_sql(client,
                      "CREATE TABLE ret (id INTEGER PRIMARY KEY, n INTEGER)",
                      &affected);
    if (rv != 0) return rv;
    uint64_t dummy = 0;
    rv = clientSendExecSQL(
        client, "INSERT INTO ret (id, n) VALUES (1, 10) RETURNING n", NULL, 0,
        NULL);
    if (rv != 0) return rv;
    rv = clientRecvResult(client, NULL, &dummy, NULL);
    if (rv != DQLITE_CLIENT_PROTO_RECEIVED_FAILURE ||
        client->errcode != SQLITE_ERROR ||
        client->errmsg == NULL ||
        strstr(client->errmsg, "rows yielded") == NULL) {
        fprintf(stderr, "RETURNING_FAIL response rv=%d code=%" PRIu64 " msg=%s\n",
                rv, client->errcode,
                client->errmsg != NULL ? client->errmsg : "");
        return DQLITE_CLIENT_PROTO_ERROR;
    }
    int64_t count = 0, sum = 0;
    rv = query_count_sum(
        client, "SELECT COUNT(*), COALESCE(SUM(n), 0) FROM ret", &count, &sum);
    if (rv != 0) {
        report_error("returning verify", client, rv);
        return rv;
    }
    if (count != 0 || sum != 0) {
        fprintf(stderr,
                "RETURNING_FAIL rejected write took effect: count=%" PRId64
                " sum=%" PRId64 "\n",
                count, sum);
        return DQLITE_CLIENT_PROTO_ERROR;
    }
    rv = exec_sql(client, "INSERT INTO ret (id, n) VALUES (2, 20)", &affected);
    if (rv != 0) return rv;
    rv = query_count_sum(
        client, "SELECT COUNT(*), COALESCE(SUM(n), 0) FROM ret", &count, &sum);
    if (rv != 0) return rv;
    if (count != 1 || sum != 20) {
        fprintf(stderr,
                "RETURNING_FAIL connection unusable: count=%" PRId64
                " sum=%" PRId64 "\n",
                count, sum);
        return DQLITE_CLIENT_PROTO_ERROR;
    }
    puts("RETURNING_OK");
    return 0;
}

/*
 * Script mode: read a deterministic SQL workload from a file.
 *
 *   E <sql>   execute, require success
 *   X <sql>   execute, require a failure response (connection remains usable)
 *   Q <sql>   query and drain the row stream, require success
 *
 * Blank lines and '#' comments are ignored.  This gives the hunter a way to
 * feed fresh SQL/txn/constraint workloads without rebuilding the client.
 */
static int script_exec_line(struct client_proto *client, char *line,
                            unsigned *steps)
{
    size_t len = strlen(line);
    while (len > 0 &&
           (line[len - 1] == '\n' || line[len - 1] == '\r' ||
            line[len - 1] == ' ' || line[len - 1] == '\t')) {
        line[--len] = '\0';
    }
    char *p = line;
    while (*p == ' ' || *p == '\t') p++;
    if (*p == '\0' || *p == '#') return 0;
    if (strlen(p) < 3 || p[1] != ' ') return 0;
    const char kind = p[0];
    const char *sql = p + 2;
    int rv = 0;
    if (kind == 'E' || kind == 'X') {
        uint64_t affected = 0;
        rv = send_sql(client, sql, &affected);
        if (kind == 'E' && rv != 0) {
            report_error("script exec", client, rv);
            return rv;
        }
        if (kind == 'X') {
            if (rv == 0) {
                fprintf(stderr, "script expected failure: %s\n", sql);
                return DQLITE_CLIENT_PROTO_ERROR;
            }
            rv = 0; /* expected error response; next request must work */
        }
    } else if (kind == 'Q' || kind == 'Y') {
        rv = clientSendQuerySQL(client, sql, NULL, 0, NULL);
        if (rv == 0) {
            bool done = false;
            do {
                struct rows rows = {0};
                rv = clientRecvRows(client, &rows, &done, NULL);
                clientCloseRows(&rows);
            } while (rv == 0 && !done);
        }
        if (kind == 'Q') {
            if (rv != 0) {
                report_error("script query", client, rv);
                return rv;
            }
        } else {
            /* Y is a query expected to fail (e.g. INSERT ... RETURNING on a
             * UNIQUE conflict); the connection must remain usable. */
            if (rv == 0) {
                fprintf(stderr, "script expected query failure: %s\n", sql);
                return DQLITE_CLIENT_PROTO_ERROR;
            }
            if (rv != DQLITE_CLIENT_PROTO_RECEIVED_FAILURE) {
                report_error("script query failure", client, rv);
                return rv;
            }
            rv = 0;
        }
    } else {
        fprintf(stderr, "script: bad line kind '%c'\n", kind);
        return 2;
    }
    (*steps)++;
    return 0;
}

/*
 * Script mode accepts either a file path or "inline:<lines separated by |>".
 * Inline is needed under DetSim: its virtual filesystem does not expose an
 * arbitrary host /tmp path to the tracee, while argv strings do reach it.
 */
static int script_mode(struct client_proto *client, const char *source)
{
    unsigned steps = 0;
    int rv = 0;
    if (strncmp(source, "inline:", 7) == 0) {
        char *buffer = strdup(source + 7);
        if (buffer == NULL) return 1;
        char *save = NULL;
        for (char *line = strtok_r(buffer, "|", &save); line != NULL;
             line = strtok_r(NULL, "|", &save)) {
            rv = script_exec_line(client, line, &steps);
            if (rv != 0) break;
        }
        free(buffer);
    } else {
        FILE *f = fopen(source, "r");
        if (f == NULL) {
            fprintf(stderr, "script open failed: %s: %s\n", source,
                    strerror(errno));
            return 1;
        }
        char line[4096];
        while (fgets(line, sizeof(line), f) != NULL) {
            rv = script_exec_line(client, line, &steps);
            if (rv != 0) break;
        }
        fclose(f);
    }
    if (rv != 0) return rv;
    printf("SCRIPT_OK steps=%u\n", steps);
    return 0;
}

/* Two clients run different inline scripts against the same table.  A creates
 * the schema; B waits for it (as in multi_mode) and then both execute their
 * workloads concurrently, exercising leader serialization and queueing. */
static int multi_script_mode(struct client_proto *client, const char *role,
                             const char *source)
{
    uint64_t affected = 0;
    int rv = 0;
    if (role[0] == 'A') {
        rv = exec_sql(client,
                      "CREATE TABLE IF NOT EXISTS mt (id INTEGER PRIMARY KEY, "
                      "owner TEXT, v INTEGER UNIQUE, t TEXT, flag BOOLEAN, "
                      "dt DATETIME)",
                      &affected);
        if (rv != 0) return rv;
    } else {
        int64_t tables = 0;
        for (int attempt = 0; attempt < 200; attempt++) {
            rv = query_count_sum(
                client,
                "SELECT COUNT(*), 0 FROM sqlite_master WHERE type='table' "
                "AND name='mt'",
                &tables, NULL);
            if (rv != 0) {
                report_error("multi_script schema wait", client, rv);
                return rv;
            }
            if (tables == 1) break;
        }
        if (tables != 1) return DQLITE_CLIENT_PROTO_ERROR;
    }
    return script_mode(client, source);
}

/* Transfer leadership from the connected leader to target id, discover the
 * new leader through the old connection, reconnect there and verify that a
 * committed row survived the handover. */
static int transfer_mode(struct client_proto *client, uint64_t target_id)
{
    uint64_t affected = 0;
    int rv = exec_sql(client,
                      "CREATE TABLE IF NOT EXISTS failover_t "
                      "(id INTEGER PRIMARY KEY, v TEXT)",
                      &affected);
    if (rv == 0)
        rv = exec_sql(client, "INSERT OR REPLACE INTO failover_t VALUES (1, 'old')",
                      &affected);
    if (rv != 0) return rv;

    rv = clientSendTransfer(client, target_id, NULL);
    if (rv == 0) rv = clientRecvEmpty(client, NULL);
    if (rv != 0) {
        report_error("transfer", client, rv);
        return rv;
    }

    rv = clientSendLeader(client, NULL);
    uint64_t new_id = 0;
    char *new_addr = NULL;
    if (rv == 0) rv = clientRecvServer(client, &new_id, &new_addr, NULL);
    if (rv != 0 || new_addr == NULL) {
        fprintf(stderr, "transfer leader discovery failed: rv=%d\n", rv);
        free(new_addr);
        return rv != 0 ? rv : DQLITE_CLIENT_PROTO_ERROR;
    }
    char addr_copy[128];
    snprintf(addr_copy, sizeof(addr_copy), "%s", new_addr);
    free(new_addr);

    clientClose(client);
    rv = open_db(client, addr_copy);
    if (rv != 0) return rv;
    rv = exec_sql(client, "INSERT OR REPLACE INTO failover_t VALUES (2, 'new')",
                  &affected);
    if (rv != 0) return rv;
    rv = clientSendQuerySQL(
        client, "SELECT id, v FROM failover_t ORDER BY id", NULL, 0, NULL);
    if (rv != 0) return rv;
    int64_t seen = 0;
    bool done = false;
    do {
        struct rows rows = {0};
        rv = clientRecvRows(client, &rows, &done, NULL);
        if (rv != 0) {
            clientCloseRows(&rows);
            return rv;
        }
        for (struct row *row = rows.next; row != NULL; row = row->next) {
            if (row->values[0].type != SQLITE_INTEGER ||
                row->values[1].type != SQLITE_TEXT) {
                clientCloseRows(&rows);
                return DQLITE_CLIENT_PROTO_ERROR;
            }
            seen++;
        }
        clientCloseRows(&rows);
    } while (!done);
    if (seen != 2) {
        fprintf(stderr, "failover row count mismatch: %" PRId64 "\n", seen);
        return DQLITE_CLIENT_PROTO_ERROR;
    }
    printf("FAILOVER_OK leader_id=%" PRIu64 "\n", new_id);
    return 0;
}

static int snapshot_mode(struct client_proto *client)
{
    uint64_t affected = 0;
    int rv = exec_sql(client,
                      "CREATE TABLE IF NOT EXISTS snap (id INTEGER PRIMARY KEY, "
                      "val TEXT)",
                      &affected);
    if (rv == 0)
        rv = exec_sql(client, "INSERT OR REPLACE INTO snap VALUES (1, 'one')",
                      &affected);
    if (rv == 0)
        rv = exec_sql(client, "INSERT OR REPLACE INTO snap VALUES (2, 'two')",
                      &affected);
    if (rv != 0) return rv;
    int64_t count = 0, sum = 0;
    rv = query_count_sum(client,
                         "SELECT COUNT(*), COALESCE(SUM(id), 0) FROM snap",
                         &count, &sum);
    if (rv != 0) {
        report_error("snapshot phase1 verify", client, rv);
        return rv;
    }
    if (count != 2 || sum != 3) return DQLITE_CLIENT_PROTO_ERROR;
    const char marker1[] = "SNAP_PHASE1_OK\n";
    (void)!write(1, marker1, sizeof(marker1) - 1);

    /* Let DetSim stop here and snapshot both tracees. Virtual time is advanced
     * with `si timeout` after loading the snapshot, resuming this call. */
    struct timespec delay = {.tv_sec = 1, .tv_nsec = 0};
    while (nanosleep(&delay, &delay) != 0 && errno == EINTR) {
    }

    rv = exec_sql(client, "INSERT OR REPLACE INTO snap VALUES (3, 'three')",
                  &affected);
    if (rv != 0) return rv;
    rv = clientSendQuerySQL(client, "SELECT id, val FROM snap ORDER BY id",
                            NULL, 0, NULL);
    if (rv != 0) return rv;
    unsigned rows_total = 0;
    bool done = false;
    do {
        struct rows rows = {0};
        rv = clientRecvRows(client, &rows, &done, NULL);
        if (rv != 0) {
            clientCloseRows(&rows);
            return rv;
        }
        for (struct row *row = rows.next; row != NULL; row = row->next) {
            rows_total++;
            const char *expected = rows_total == 1 ? "one"
                                  : rows_total == 2 ? "two"
                                                    : "three";
            if (row->values[0].type != SQLITE_INTEGER ||
                row->values[1].type != SQLITE_TEXT ||
                row->values[0].integer != (int64_t)rows_total ||
                strcmp(row->values[1].text, expected) != 0) {
                clientCloseRows(&rows);
                return DQLITE_CLIENT_PROTO_ERROR;
            }
        }
        clientCloseRows(&rows);
    } while (!done);
    if (rows_total != 3) return DQLITE_CLIENT_PROTO_ERROR;
    puts("SNAP_PHASE2_OK");
    return 0;
}

int main(int argc, char **argv)
{
    if (argc < 2) {
        fprintf(stderr, "usage: %s <address> [simple|prepared|stream|multi A|B|snapshot|nulls|returning|script <file|inline:...>|multi_script A|B <inline:...>|transfer <id>]\n",
                argv[0]);
        return 2;
    }
    setenv("UV_USE_IO_URING", "0", 1);
    for (int i = 3; i < argc; i++) {
        if (strcmp(argv[i], "--retry") == 0) {
            retry_connect = true;
        }
    }
    const char *mode = argc >= 3 ? argv[2] : "simple";
    struct client_proto client = {
        .connect = transportDefaultConnect,
        .connect_arg = NULL,
        .fd = -1,
    };
    int rv = open_db(&client, argv[1]);
    if (rv == 0) {
        if (strcmp(mode, "simple") == 0) {
            rv = simple_mode(&client);
        } else if (strcmp(mode, "prepared") == 0) {
            rv = prepared_mode(&client);
        } else if (strcmp(mode, "stream") == 0) {
            rv = stream_mode(&client);
        } else if (strcmp(mode, "nulls") == 0) {
            rv = nulls_mode(&client);
        } else if (strcmp(mode, "returning") == 0) {
            rv = returning_mode(&client);
        } else if (strcmp(mode, "script") == 0) {
            if (argc < 4) {
                fprintf(stderr, "script mode requires a SQL file path or inline:...\n");
                rv = 2;
            } else {
                rv = script_mode(&client, argv[3]);
            }
        } else if (strcmp(mode, "multi_script") == 0) {
            if (argc < 5 ||
                (argv[3][0] != 'A' && argv[3][0] != 'B')) {
                fprintf(stderr,
                        "multi_script mode requires role A/B and inline:...\n");
                rv = 2;
            } else {
                rv = multi_script_mode(&client, argv[3], argv[4]);
            }
        } else if (strcmp(mode, "multi") == 0) {
            if (argc < 4 || (argv[3][0] != 'A' && argv[3][0] != 'B')) {
                fprintf(stderr, "multi mode requires role A or B\n");
                rv = 2;
            } else {
                rv = multi_mode(&client, argv[3]);
            }
        } else if (strcmp(mode, "transfer") == 0) {
            if (argc < 4) {
                fprintf(stderr, "transfer mode requires target server id\n");
                rv = 2;
            } else {
                rv = transfer_mode(&client, strtoull(argv[3], NULL, 10));
            }
        } else if (strcmp(mode, "snapshot") == 0) {
            rv = snapshot_mode(&client);
        } else {
            fprintf(stderr, "unknown mode: %s\n", mode);
            rv = 2;
        }
    }
    clientClose(&client);
    return rv == 0 ? 0 : 1;
}
