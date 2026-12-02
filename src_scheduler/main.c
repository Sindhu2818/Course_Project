/* Scheduler entry point: argument parsing and startup (§2A).
 *
 *   ./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
 */
#include "scheduler.h"
#include "discovery.h"
#include "log.h"
#include "net.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <time.h>
#include <unistd.h>

sched_config_t g_cfg = { .listen_fd = -1 };

long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}

const char *algo_name(sched_algo_t a) {
    return a == ALGO_PRIORITY ? "PRIORITY" : "FIFO";
}

static void usage(const char *prog) {
    fprintf(stderr, "Usage: %s <port> <FIFO|PRIORITY> [-discovery-port <port>]\n", prog);
}

/* 1..65535, whole string must be a number */
static int parse_port(const char *s, int *out) {
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (errno || end == s || *end || v < 1 || v > 65535) return -1;
    *out = (int)v;
    return 0;
}

static int parse_args(int argc, char **argv) {
    if (argc < 3) { usage(argv[0]); return -1; }

    if (parse_port(argv[1], &g_cfg.port) < 0) {
        fprintf(stderr, "Invalid port '%s' (expected 1-65535).\n", argv[1]);
        return -1;
    }

    if (!strcasecmp(argv[2], "FIFO"))          g_cfg.algo = ALGO_FIFO;
    else if (!strcasecmp(argv[2], "PRIORITY")) g_cfg.algo = ALGO_PRIORITY;
    else {
        fprintf(stderr, "Unknown scheduling algorithm '%s' (expected FIFO or PRIORITY).\n", argv[2]);
        return -1;
    }

    g_cfg.discovery_port = DEFAULT_DISCOVERY_PORT;
    for (int i = 3; i < argc; i++) {
        if (!strcmp(argv[i], "-discovery-port")) {
            if (i + 1 >= argc || parse_port(argv[i + 1], &g_cfg.discovery_port) < 0) {
                fprintf(stderr, "-discovery-port needs a port number (1-65535).\n");
                return -1;
            }
            i++;
        } else {
            fprintf(stderr, "Unknown argument '%s'.\n", argv[i]);
            usage(argv[0]);
            return -1;
        }
    }
    return 0;
}

int main(int argc, char **argv) {
    if (parse_args(argc, argv) < 0) return 1;

    net_init();
    jobs_init();
    workers_init();
    crons_init();

    /* Bind TCP before announcing anything, so a busy port fails cleanly. */
    g_cfg.listen_fd = tcp_listen(g_cfg.port);
    if (g_cfg.listen_fd < 0) {
        fprintf(stderr, "Cannot listen on TCP port %d: %s\n", g_cfg.port, strerror(errno));
        return 1;
    }

    log_line("SCHEDULER", "Started on port %d. Algorithm: %s", g_cfg.port, algo_name(g_cfg.algo));

    if (discovery_start_responder(g_cfg.discovery_port, g_cfg.port) < 0) {
        /* Workers and clients can still use their fallback address. */
        log_line("SCHEDULER", "WARNING: discovery responder failed to bind UDP port %d; "
                 "workers and clients must use the fallback address.", g_cfg.discovery_port);
    }

    log_line("SCHEDULER", "Listening for incoming connections...");

    int rc = sched_run();

    close(g_cfg.listen_fd);
    crons_free_all();
    jobs_free_all();
    workers_free_all();
    return rc;
}
