#include "client.h"
#include "discovery.h"
#include <arpa/inet.h>
#include <errno.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static long monotonic_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}

int valid_username(const char *s) {
    if (!s) return 0;
    size_t n = strlen(s);
    if (n < 1 || n > MAX_USERNAME_LEN) return 0;
    for (; *s; s++) {
        char ch = *s;
        int ok = (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') ||
                 ch == '_' || ch == '-' || ch == '.';
        if (!ok) return 0;
    }
    return 1;
}

void frame_reader_reset(frame_reader_t *rx) {
    free(rx->body);
    memset(rx, 0, sizeof *rx);
}

int client_send_msg(client_t *c, uint16_t type, const void *payload, uint32_t len, int timeout_ms) {
    if (c->fd < 0 || len > MAX_FRAME_PAYLOAD) {
        c->conn_broken = 1;
        return -1;
    }
    size_t total = FRAME_HEADER_LEN + (size_t)len;
    unsigned char *buf = malloc(total);
    if (!buf) {
        c->conn_broken = 1;
        return -1;
    }
    uint32_t l = htonl(len);
    uint16_t t = htons(type);
    memcpy(buf, &l, 4);
    memcpy(buf + 4, &t, 2);
    if (len) memcpy(buf + FRAME_HEADER_LEN, payload, len);

    long deadline = monotonic_ms() + timeout_ms;
    size_t sent = 0;
    while (sent < total) {
        if (g_sigint) break;
        ssize_t w = send(c->fd, buf + sent, total - sent, 0);
        if (w > 0) {
            sent += (size_t)w;
            continue;
        }
        if (w < 0 && errno == EINTR) continue;
        if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            long left = deadline - monotonic_ms();
            if (left <= 0) break;
            struct pollfd pf = {c->fd, POLLOUT, 0};
            int pr = poll(&pf, 1, (int)left);
            if (pr > 0) continue;
            if (pr < 0 && errno == EINTR) continue;
            break;
        }
        break;
    }
    free(buf);
    if (sent < total) {
        c->conn_broken = 1;
        return -1;
    }
    return 0;
}

int client_recv_step(client_t *c, msg_t *out) {
    frame_reader_t *rx = &c->rx;
    out->payload = NULL;

    while (rx->hdr_got < FRAME_HEADER_LEN) {
        ssize_t r = recv(c->fd, rx->hdr + rx->hdr_got, FRAME_HEADER_LEN - rx->hdr_got, 0);
        if (r < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) return 0;
            frame_reader_reset(rx);
            return -1;
        }
        if (r == 0) {
            frame_reader_reset(rx);
            return -1;
        }
        rx->hdr_got += (size_t)r;
        rx->last_rx_ms = monotonic_ms();
        if (rx->hdr_got == FRAME_HEADER_LEN) {
            uint32_t l;
            uint16_t t;
            memcpy(&l, rx->hdr, 4);
            memcpy(&t, rx->hdr + 4, 2);
            rx->len = ntohl(l);
            rx->type = ntohs(t);
            if (rx->len > CLIENT_MAX_FRAME_PAYLOAD) {
                frame_reader_reset(rx);
                return -1;
            }
            rx->body = malloc((size_t)rx->len + 1);
            if (!rx->body) {
                frame_reader_reset(rx);
                return -1;
            }
            rx->body_got = 0;
        }
    }

    while (rx->body_got < rx->len) {
        ssize_t r = recv(c->fd, rx->body + rx->body_got, rx->len - rx->body_got, 0);
        if (r < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) return 0;
            frame_reader_reset(rx);
            return -1;
        }
        if (r == 0) {
            frame_reader_reset(rx);
            return -1;
        }
        rx->body_got += (size_t)r;
        rx->last_rx_ms = monotonic_ms();
    }

    rx->body[rx->len] = '\0';
    out->type = rx->type;
    out->len = rx->len;
    out->payload = rx->body;
    rx->body = NULL;
    rx->hdr_got = 0;
    rx->body_got = 0;
    rx->len = 0;
    rx->last_rx_ms = 0;
    return 1;
}

int client_rx_stalled(const client_t *c, long max_stall_ms) {
    if (c->rx.hdr_got == 0 && c->rx.body == NULL) return 0;
    return (monotonic_ms() - c->rx.last_rx_ms) >= max_stall_ms;
}

static int client_recv_msg_timeout(client_t *c, msg_t *out, int timeout_ms) {
    long deadline = monotonic_ms() + timeout_ms;
    for (;;) {
        if (g_sigint) return -1;
        int rc = client_recv_step(c, out);
        if (rc == 1) return 0;
        if (rc < 0) return -1;
        long left = deadline - monotonic_ms();
        if (left <= 0) return -1;
        struct pollfd pf = {c->fd, POLLIN, 0};
        int pr = poll(&pf, 1, (int)left);
        if (pr < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (pr == 0) return -1;
    }
}

/* Reads one line straight from fd 0 (no stdio buffering, so lines typed or piped
 * after the username are not swallowed before the main loop starts).
 * Returns: 0 = ok, 1 = overflow or NUL byte (line drained), -1 = EOF/error, -2 = SIGINT. */
static int read_line_stdin(char *buf, size_t cap) {
    size_t n = 0;
    int bad = 0;
    char ch;
    for (;;) {
        ssize_t r = read(0, &ch, 1);
        if (r < 0) {
            if (errno == EINTR) {
                if (g_sigint) return -2;
                continue;
            }
            return -1;
        }
        if (r == 0) {
            if (n == 0 && !bad) return -1;   /* clean EOF */
            break;                           /* final line without trailing '\n' */
        }
        if (ch == '\n') break;
        if (ch == '\0') { bad = 1; continue; }
        if (n + 1 < cap) buf[n++] = ch;
        else bad = 1;
    }
    if (!bad && n > 0 && buf[n - 1] == '\r') n--;
    buf[n] = '\0';
    return bad ? 1 : 0;
}

int conn_connect(client_t *c) {
    char ip[64];
    int port = 0;
    if (discover_scheduler_ex(c->disc_port, ip, sizeof ip, &port, &g_sigint) == 0) {
        printf("[Client] Scheduler found at %s:%d.\n", ip, port);
    } else if (g_sigint) {
        return -1;
    } else if (c->fb_port > 0) {
        snprintf(ip, sizeof ip, "%s", c->fb_ip);
        port = c->fb_port;
        printf("[Client] No discovery reply, using fallback %s:%d.\n", ip, port);
    } else {
        fprintf(stderr, "[Client] No discovery reply and no fallback address given.\n");
        return -1;
    }
    int fd = tcp_connect_timeout(ip, port, CLIENT_IO_TIMEOUT_MS, &g_sigint);
    if (fd < 0) {
        if (!g_sigint) fprintf(stderr, "[Client] Could not connect to %s:%d.\n", ip, port);
        return -1;
    }
    if (net_set_nonblock(fd, 1) < 0) {
        close(fd);
        return -1;
    }
    frame_reader_reset(&c->rx);
    c->conn_broken = 0;
    c->fd = fd;
    return 0;
}

int conn_login(client_t *c, int interactive) {
    if (c->bad_user_arg) {
        fprintf(stderr, "[Client] The -user value is not a valid username (1-31 characters: letters, digits, _ - .).\n");
        c->bad_user_arg = 0;
        c->user[0] = '\0';
    }
    if (c->user[0] && !valid_username(c->user)) {
        fprintf(stderr, "[Client] The -user value is not a valid username.\n");
        c->user[0] = '\0';
    }
    while (c->user[0] == '\0') {
        if (!interactive) return -1;
        char line[256];
        printf("Username: ");
        fflush(stdout);
        int rr = read_line_stdin(line, sizeof line);
        if (rr == -2) { printf("\n"); return -1; }
        if (rr < 0) return -1;
        if (rr == 0 && valid_username(line))
            snprintf(c->user, sizeof c->user, "%.31s", line);
        else
            printf("Invalid username (1-31 characters: letters, digits, _ - .). Try again.\n");
    }

    if (client_send_msg(c, MSG_HELLO_CLIENT, c->user, (uint32_t)strlen(c->user),
                        CLIENT_IO_TIMEOUT_MS) < 0) {
        return -1;
    }
    msg_t m;
    if (client_recv_msg_timeout(c, &m, CLIENT_IO_TIMEOUT_MS) < 0) {
        if (!g_sigint && interactive)
            fprintf(stderr, "[Client] Timed out or disconnected waiting for login reply.\n");
        return -1;
    }
    int rc = -1;
    if (m.type == MSG_HELLO_OK) {
        rc = 0;
    } else if (m.type == MSG_ERROR) {
        printf("[Client] Login failed: %s\n", m.payload);
        rc = -2;
    } else {
        printf("[Client] Login failed: unexpected reply\n");
        rc = -1;
    }
    msg_free(&m);
    if (rc == 0 && interactive) printf("Logged in as %s.\n", c->user);
    return rc;
}

int conn_reconnect(client_t *c) {
    frame_reader_reset(&c->rx);
    if (c->fd >= 0) close(c->fd);
    c->fd = -1;
    c->conn_broken = 0;

    if (!c->waiting && c->following_job < 0)
        printf("\r\033[K[Client] Lost connection to the scheduler. Reconnecting...\n");
    else if (c->last_log_char != '\n')
        printf("\n[Client] Lost connection to the scheduler. Reconnecting...\n");
    else
        printf("[Client] Lost connection to the scheduler. Reconnecting...\n");
    fflush(stdout);

    while (!g_sigint) {
        if (conn_connect(c) == 0) {
            int lr = conn_login(c, 0);   /* username is re-sent automatically */
            if (lr == 0) {
                printf("[Client] Reconnected as %s.\n", c->user);
                fflush(stdout);
                return 0;
            }
            if (c->fd >= 0) { close(c->fd); c->fd = -1; }
            frame_reader_reset(&c->rx);
            if (lr == -2) {
                fprintf(stderr, "[Client] Scheduler rejected username '%s' on reconnect. Exiting.\n",
                        c->user);
                return -1;
            }
        }
        if (c->fd >= 0) { close(c->fd); c->fd = -1; }
        if (g_sigint) break;
        (void)poll(NULL, 0, 1000);   /* interruptible 1 s backoff */
    }
    return -1;
}
