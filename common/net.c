#include "net.h"
#include "protocol.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static long net_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}

int net_set_nonblock(int fd, int enable) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    if (enable) flags |= O_NONBLOCK;
    else        flags &= ~O_NONBLOCK;
    return fcntl(fd, F_SETFL, flags);
}

void net_init(void) { signal(SIGPIPE, SIG_IGN); }

int tcp_listen(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons((uint16_t)port);
    if (bind(fd, (struct sockaddr *)&a, sizeof a) < 0 || listen(fd, 128) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

int tcp_connect_timeout(const char *host, int port, int timeout_ms,
                        const volatile sig_atomic_t *stop) {
    if (!host || port <= 0 || port > 65535) return -1;
    char ps[16];
    snprintf(ps, sizeof ps, "%d", port);
    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, ps, &hints, &res) != 0) return -1;

    int fd = -1;
    for (struct addrinfo *p = res; p; p = p->ai_next) {
        if (stop && *stop) break;
        fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (fd < 0) continue;

        if (timeout_ms > 0) {
            if (net_set_nonblock(fd, 1) < 0) { close(fd); fd = -1; continue; }
            int rc = connect(fd, p->ai_addr, p->ai_addrlen);
            if (rc < 0 && errno == EINPROGRESS) {
                long deadline = net_now_ms() + timeout_ms;
                for (;;) {
                    if (stop && *stop) { rc = -1; break; }
                    long left = deadline - net_now_ms();
                    if (left <= 0) { rc = -1; break; }
                    struct pollfd pf = {fd, POLLOUT, 0};
                    int pr = poll(&pf, 1, (int)left);
                    if (pr < 0) {
                        if (errno == EINTR) continue;
                        rc = -1;
                        break;
                    }
                    if (pr == 0) { rc = -1; break; }
                    int err = 0;
                    socklen_t elen = sizeof err;
                    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &elen) == 0 && err == 0)
                        rc = 0;
                    else
                        rc = -1;
                    break;
                }
            }
            if (rc == 0 && net_set_nonblock(fd, 0) == 0) {
                int yes = 1;
                setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &yes, sizeof yes);
                break;
            }
            close(fd);
            fd = -1;
        } else {
            if (connect(fd, p->ai_addr, p->ai_addrlen) == 0) {
                int yes = 1;
                setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &yes, sizeof yes);
                break;
            }
            close(fd);
            fd = -1;
        }
    }
    freeaddrinfo(res);
    return fd;
}

int tcp_connect(const char *host, int port) {
    return tcp_connect_timeout(host, port, 5000, NULL);
}

int send_all(int fd, const void *buf, size_t n) {
    const char *p = buf;
    while (n > 0) {
        ssize_t w = send(fd, p, n, 0);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += w;
        n -= (size_t)w;
    }
    return 0;
}

int recv_all(int fd, void *buf, size_t n) {
    char *p = buf;
    while (n > 0) {
        ssize_t r = recv(fd, p, n, 0);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) return -1;   /* peer closed */
        p += r;
        n -= (size_t)r;
    }
    return 0;
}

/* Header and payload go out in ONE send_all. If two threads write to the same
 * socket, the caller must hold a per-socket mutex around send_msg(). */
int send_msg(int fd, uint16_t type, const void *payload, uint32_t len) {
    if (len > MAX_FRAME_PAYLOAD) return -1;
    unsigned char *buf = malloc(FRAME_HEADER_LEN + (size_t)len);
    if (!buf) return -1;
    uint32_t l = htonl(len);
    uint16_t t = htons(type);
    memcpy(buf, &l, 4);
    memcpy(buf + 4, &t, 2);
    if (len) memcpy(buf + FRAME_HEADER_LEN, payload, len);
    int rc = send_all(fd, buf, FRAME_HEADER_LEN + (size_t)len);
    free(buf);
    return rc;
}

int send_msgf(int fd, uint16_t type, const char *fmt, ...) {
    char buf[4096];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    if (n < 0) return -1;
    if ((size_t)n >= sizeof buf) n = sizeof buf - 1;
    return send_msg(fd, type, buf, (uint32_t)n);
}

int recv_msg(int fd, msg_t *m) {
    unsigned char hdr[FRAME_HEADER_LEN];
    m->payload = NULL;
    if (recv_all(fd, hdr, sizeof hdr) < 0) return -1;
    uint32_t l;
    uint16_t t;
    memcpy(&l, hdr, 4);
    memcpy(&t, hdr + 4, 2);
    m->len = ntohl(l);
    m->type = ntohs(t);
    if (m->len > MAX_FRAME_PAYLOAD) return -1;
    m->payload = malloc((size_t)m->len + 1);
    if (!m->payload) return -1;
    if (m->len && recv_all(fd, m->payload, m->len) < 0) {
        free(m->payload);
        m->payload = NULL;
        return -1;
    }
    m->payload[m->len] = '\0';
    return 0;
}

void msg_free(msg_t *m) {
    free(m->payload);
    m->payload = NULL;
}
