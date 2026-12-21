/*
 * Small blocking client used to exercise a dqlite node under DetSim.
 *
 * Usage: dqlite-detsim-client <address>
 *
 * It opens the "test" database, creates a table, inserts a row and queries it
 * back using the real dqlite wire protocol. It prints DQLITE_DETSIM_OK on
 * success.
 */

#include "client/protocol.h"
#include "transport.h"

#include <inttypes.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int send_sql(struct client_proto *client, const char *sql,
                    uint64_t *rows_affected)
{
    int rv = clientSendExecSQL(client, sql, NULL, 0, NULL);
    if (rv != 0) return rv;
    return clientRecvResult(client, NULL, rows_affected, NULL);
}

int main(int argc, char **argv)
{
    if (argc != 2) {
        fprintf(stderr, "usage: %s <address>\n", argv[0]);
        return 2;
    }
    setenv("UV_USE_IO_URING", "0", 1);
    struct client_proto client = {
        .connect = transportDefaultConnect,
        .connect_arg = NULL,
        .fd = -1,
    };
    int rv = clientOpen(&client, argv[1], 1);
    if (rv != 0) {
        fprintf(stderr, "clientOpen failed: %d\n", rv);
        return 1;
    }
    rv = clientSendHandshake(&client, NULL);
    if (rv != 0) {
        fprintf(stderr, "handshake failed: %d\n", rv);
        clientClose(&client);
        return 1;
    }
    rv = clientSendOpen(&client, "test", NULL);
    if (rv == 0) rv = clientRecvDb(&client, NULL);
    if (rv != 0) {
        fprintf(stderr, "open failed: %d (%" PRIu64 ": %s)\n", rv,
                client.errcode, client.errmsg != NULL ? client.errmsg : "");
        clientClose(&client);
        return 1;
    }

    uint64_t affected = 0;
    rv = send_sql(&client, "CREATE TABLE detsim_t (id INTEGER, name TEXT)",
                  &affected);
    if (rv == 0) {
        rv = send_sql(&client, "INSERT INTO detsim_t VALUES (1, 'hello')",
                      &affected);
    }
    if (rv == 0) {
        rv = send_sql(&client, "INSERT INTO detsim_t VALUES (2, 'world')",
                      &affected);
    }
    if (rv != 0) {
        fprintf(stderr, "write failed: %d (%" PRIu64 ": %s)\n", rv,
                client.errcode, client.errmsg != NULL ? client.errmsg : "");
        clientClose(&client);
        return 1;
    }

    rv = clientSendQuerySQL(&client,
                            "SELECT id, name FROM detsim_t ORDER BY id",
                            NULL, 0, NULL);
    if (rv != 0) {
        fprintf(stderr, "query send failed: %d\n", rv);
        clientClose(&client);
        return 1;
    }
    unsigned total_rows = 0;
    bool done = false;
    do {
        struct rows rows = {0};
        rv = clientRecvRows(&client, &rows, &done, NULL);
        if (rv != 0) {
            fprintf(stderr, "query recv failed: %d (%" PRIu64 ": %s)\n", rv,
                    client.errcode,
                    client.errmsg != NULL ? client.errmsg : "");
            clientCloseRows(&rows);
            clientClose(&client);
            return 1;
        }
        for (struct row *row = rows.next; row != NULL; row = row->next) {
            total_rows++;
            if (row->values[0].type != SQLITE_INTEGER ||
                row->values[1].type != SQLITE_TEXT) {
                fprintf(stderr, "unexpected result column type\n");
                clientCloseRows(&rows);
                clientClose(&client);
                return 1;
            }
            fprintf(stdout, "row %" PRId64 " %s\n", row->values[0].integer,
                    row->values[1].text);
        }
        clientCloseRows(&rows);
    } while (!done);

    clientClose(&client);
    if (total_rows != 2) {
        fprintf(stderr, "expected 2 rows, got %u\n", total_rows);
        return 1;
    }
    puts("DQLITE_DETSIM_OK");
    return 0;
}
