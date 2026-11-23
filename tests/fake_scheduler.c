/* Tiny stand-in scheduler so the client can be tested before A's real one exists.
 * It does not schedule anything: it just answers every command with canned text. */
#include "discovery.h"
#include "log.h"
#include "net.h"
#include "protocol.h"
#include <poll.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static int next_id = 1;

static void serve(int fd) {
    char user[MAX_USERNAME_LEN + 1] = "?";
    int sent_idle_event = 0;
    for (;;) {
        struct pollfd p = {fd, POLLIN, 0};
        if (!sent_idle_event) {                    /* unsolicited event while the user is idle */
            if (poll(&p, 1, 4000) == 0) {
                send_msgf(fd, MSG_EVENT, "WARNING: Worker 1001 SUSPECTED (missed heartbeat).");
                sent_idle_event = 1;
                continue;
            }
        }
        msg_t m;
        if (recv_msg(fd, &m) < 0) return;
        log_line("SCHEDULER", "got message type %d from %s: %.60s", m.type, user, m.payload);
        int id;
        switch (m.type) {
        case MSG_HELLO_CLIENT:
            if (!protocol_valid_username(m.payload)) {
                send_msg(fd, MSG_ERROR, "Invalid username", 16);
            } else {
                snprintf(user, sizeof user, "%s", m.payload);
                send_msg(fd, MSG_HELLO_OK, "", 0);
            }
            break;
        case MSG_NODES_REQ:
            send_msgf(fd, MSG_NODES_RESP,
                      "--- Cluster Status ---\n"
                      "ID     Status     Cores (Free/Total)  RAM (Free/Total)    GPU (Free/Total)  Jobs\n"
                      "1001   ALIVE      4 / 4               2048 / 2048         1 / 1             0\n"
                      "----------------------");
            break;
        case MSG_SUBMIT:
            id = next_id++;
            if (id % 4 == 0) { send_msg(fd, MSG_SUBMIT_REJECT, "QUEUE_FULL", 10); next_id--; break; }
            send_msgf(fd, MSG_SUBMIT_OK, "%d", id);
            send_msgf(fd, MSG_EVENT, "Job %d RUNNING on Worker 1001.", id);
            break;
        case MSG_STATUS_REQ:
            send_msgf(fd, MSG_STATUS_RESP,
                      "[Job %s] Status: RUNNING\n[Job %s] User: %s\n[Job %s] Assigned to: Worker 1001",
                      m.payload, m.payload, user, m.payload);
            break;
        case MSG_CANCEL_REQ:
            send_msgf(fd, MSG_CANCEL_RESP, "Cancel request sent for Job %s.", m.payload);
            send_msgf(fd, MSG_EVENT, "Job %s RUNNING -> CANCELLED (requested by you).", m.payload);
            break;
        case MSG_LOGS_REQ: {
            int follow = 0;
            sscanf(m.payload, "%d %d", &id, &follow);
            if (!follow) {
                send_msgf(fd, MSG_LOGS_DATA, "output so far\n");
                send_msgf(fd, MSG_LOGS_END, "%d 0", id);
                break;
            }
            int stopped = 0;
            for (int i = 1; i <= 5 && !stopped; i++) {
                send_msgf(fd, MSG_LOGS_DATA, "line %d", i);   /* no trailing newline on purpose */
                if (i < 5) send_msgf(fd, MSG_LOGS_DATA, "\n");
                struct pollfd q = {fd, POLLIN, 0};
                if (poll(&q, 1, 1000) > 0) {
                    msg_t s;
                    if (recv_msg(fd, &s) < 0) { msg_free(&m); return; }
                    if (s.type == MSG_LOGS_STOP) stopped = 1;
                    msg_free(&s);
                }
            }
            if (!stopped) send_msgf(fd, MSG_LOGS_END, "%d 1", id);
            break;
        }
        default:
            break;
        }
        msg_free(&m);
    }
}

static void *client_thread(void *arg) {
    int fd = *(int *)arg;
    free(arg);
    log_line("SCHEDULER", "Client connected.");
    serve(fd);
    close(fd);
    log_line("SCHEDULER", "Client disconnected.");
    return NULL;
}

int main(int argc, char **argv) {
    int port = argc > 1 ? atoi(argv[1]) : 8080;
    int dport = argc > 2 ? atoi(argv[2]) : DEFAULT_DISCOVERY_PORT;
    net_init();
    int ls = tcp_listen(port);
    if (ls < 0) { perror("listen"); return 1; }
    if (discovery_start_responder(dport, port) < 0) { perror("discovery bind"); return 1; }
    log_line("SCHEDULER", "Fake scheduler on port %d. Listening for incoming connections...", port);
    for (;;) {
        int fd = accept(ls, NULL, NULL);
        if (fd < 0) continue;
        int *arg = malloc(sizeof *arg);
        if (!arg) { close(fd); continue; }
        *arg = fd;
        pthread_t th;
        if (pthread_create(&th, NULL, client_thread, arg) != 0) {
            free(arg);
            close(fd);
            continue;
        }
        pthread_detach(th);
    }
}
