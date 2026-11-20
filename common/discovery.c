#include "discovery.h"
#include "log.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define DISCOVER_REQ        "OSN_DISCOVER"
#define DISCOVER_REPLY      "OSN_SCHEDULER"
#define DISCOVER_ATTEMPTS   3
#define DISCOVER_TIMEOUT_MS 2000

static long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}

int discover_scheduler_ex(int disc_port, char *ip_out, size_t ip_len, int *tcp_port_out,
                          const volatile sig_atomic_t *stop) {
    if (disc_port <= 0 || disc_port > 65535) return -1;
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return -1;
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &yes, sizeof yes);
    int flg = fcntl(fd, F_GETFL, 0);
    if (flg >= 0) fcntl(fd, F_SETFL, flg | O_NONBLOCK);

    struct sockaddr_in bcast, loop;
    memset(&bcast, 0, sizeof bcast);
    bcast.sin_family = AF_INET;
    bcast.sin_port = htons((uint16_t)disc_port);
    bcast.sin_addr.s_addr = htonl(INADDR_BROADCAST);
    loop = bcast;
    loop.sin_addr.s_addr = htonl(INADDR_LOOPBACK);   /* makes same-machine testing reliable */

    for (int attempt = 0; attempt < DISCOVER_ATTEMPTS; attempt++) {
        if (stop && *stop) break;
        (void)sendto(fd, DISCOVER_REQ, strlen(DISCOVER_REQ), 0, (struct sockaddr *)&bcast, sizeof bcast);
        (void)sendto(fd, DISCOVER_REQ, strlen(DISCOVER_REQ), 0, (struct sockaddr *)&loop, sizeof loop);

        long deadline = now_ms() + DISCOVER_TIMEOUT_MS;
        for (;;) {
            if (stop && *stop) { close(fd); return -1; }
            long left = deadline - now_ms();
            if (left <= 0) break;
            struct pollfd p = {fd, POLLIN, 0};
            int r = poll(&p, 1, (int)left);
            if (r < 0) {
                if (errno == EINTR) continue;
                break;
            }
            if (r == 0) break;

            char buf[128];
            struct sockaddr_in from;
            socklen_t fl = sizeof from;
            ssize_t n = recvfrom(fd, buf, sizeof buf - 1, 0, (struct sockaddr *)&from, &fl);
            if (n <= 0) continue;
            buf[n] = '\0';
            int port;
            char extra;
            if (sscanf(buf, DISCOVER_REPLY " %d %c", &port, &extra) == 1 && port > 0 && port < 65536) {
                inet_ntop(AF_INET, &from.sin_addr, ip_out, (socklen_t)ip_len);
                *tcp_port_out = port;
                close(fd);
                return 0;
            }
        }
    }
    close(fd);
    return -1;
}

int discover_scheduler(int disc_port, char *ip_out, size_t ip_len, int *tcp_port_out) {
    return discover_scheduler_ex(disc_port, ip_out, ip_len, tcp_port_out, NULL);
}

typedef struct { int fd; int tcp_port; } responder_ctx_t;

static void *responder_main(void *arg) {
    responder_ctx_t ctx = *(responder_ctx_t *)arg;
    free(arg);
    for (;;) {
        char buf[128];
        struct sockaddr_in from;
        socklen_t fl = sizeof from;
        ssize_t n = recvfrom(ctx.fd, buf, sizeof buf - 1, 0, (struct sockaddr *)&from, &fl);
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }
        buf[n] = '\0';
        if (strncmp(buf, DISCOVER_REQ, strlen(DISCOVER_REQ)) != 0) continue;
        char reply[64];
        int len = snprintf(reply, sizeof reply, "%s %d", DISCOVER_REPLY, ctx.tcp_port);
        sendto(ctx.fd, reply, (size_t)len, 0, (struct sockaddr *)&from, fl);
        char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &from.sin_addr, ip, sizeof ip);
        log_line("SCHEDULER", "Discovery request from %s answered (TCP port %d)", ip, ctx.tcp_port);
    }
    close(ctx.fd);
    return NULL;
}

int discovery_start_responder(int disc_port, int tcp_port) {
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return -1;
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
#ifdef SO_REUSEPORT
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof yes);
#endif
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons((uint16_t)disc_port);
    if (bind(fd, (struct sockaddr *)&a, sizeof a) < 0) {
        close(fd);
        return -1;
    }
    responder_ctx_t *ctx = malloc(sizeof *ctx);
    if (!ctx) { close(fd); return -1; }
    ctx->fd = fd;
    ctx->tcp_port = tcp_port;
    pthread_t th;
    if (pthread_create(&th, NULL, responder_main, ctx) != 0) {
        free(ctx);
        close(fd);
        return -1;
    }
    pthread_detach(th);
    log_line("SCHEDULER", "Discovery responder listening on UDP port %d.", disc_port);
    return 0;
}
