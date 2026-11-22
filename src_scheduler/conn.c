/* Connection table and non-blocking socket I/O (§4A).
 *
 * Every socket is O_NONBLOCK. Incoming bytes are assembled into frames
 * incrementally, so a peer that sends half a frame and stalls never blocks the
 * loop. Outgoing frames are appended to a per-connection buffer and written as
 * the kernel accepts them; loop.c asks poll() for POLLOUT while bytes remain.
 * Frame format is the one in protocol.h: [u32 len][u16 type][payload].
 */
#include "scheduler.h"
#include "net.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define READ_CHUNK      65536                  /* max bytes read per readiness, for fairness */
#define TX_LIMIT        (MAX_FRAME_PAYLOAD * 2ULL)  /* a peer this far behind is dropped */

static conn_t **conns;
static int      nconns, cap;
static int      next_conn_id = 1;

conn_t *conn_add(int fd, const char *addr) {
    if (nconns == cap) {
        int ncap = cap ? cap * 2 : 32;
        conn_t **n = realloc(conns, (size_t)ncap * sizeof *n);
        if (!n) return NULL;
        conns = n;
        cap = ncap;
    }
    conn_t *c = calloc(1, sizeof *c);
    if (!c) return NULL;
    if (net_set_nonblock(fd, 1) < 0) { free(c); return NULL; }
    c->id = next_conn_id++;
    c->fd = fd;
    c->kind = CONN_NEW;
    snprintf(c->addr, sizeof c->addr, "%s", addr ? addr : "?");
    conns[nconns++] = c;
    return c;
}

conn_t *conn_find(int id) {
    for (int i = 0; i < nconns; i++)
        if (conns[i]->id == id) return conns[i];
    return NULL;
}

int     conn_count(void)    { return nconns; }
conn_t *conn_at(int idx)    { return conns[idx]; }

static int tx_reserve(conn_t *c, size_t extra) {
    /* compact first, so a long-lived connection does not grow forever */
    if (c->tx_off > 0 && c->tx_off == c->tx_len) c->tx_off = c->tx_len = 0;
    if ((unsigned long long)(c->tx_len - c->tx_off) + extra > TX_LIMIT) return -1;
    if (c->tx_len + extra <= c->tx_cap) return 0;
    if (c->tx_off > 0) {
        memmove(c->tx, c->tx + c->tx_off, c->tx_len - c->tx_off);
        c->tx_len -= c->tx_off;
        c->tx_off = 0;
        if (c->tx_len + extra <= c->tx_cap) return 0;
    }
    size_t ncap = c->tx_cap ? c->tx_cap : 4096;
    while (ncap < c->tx_len + extra) ncap *= 2;
    char *n = realloc(c->tx, ncap);
    if (!n) return -1;
    c->tx = n;
    c->tx_cap = ncap;
    return 0;
}

int conn_send(conn_t *c, uint16_t type, const void *payload, uint32_t len) {
    if (!c || c->dead) return -1;
    if (len > MAX_FRAME_PAYLOAD || tx_reserve(c, FRAME_HEADER_LEN + (size_t)len) < 0) {
        c->dead = 1;                        /* peer is not reading; give up on it */
        return -1;
    }
    uint32_t l = htonl(len);
    uint16_t t = htons(type);
    memcpy(c->tx + c->tx_len, &l, 4);
    memcpy(c->tx + c->tx_len + 4, &t, 2);
    if (len) memcpy(c->tx + c->tx_len + FRAME_HEADER_LEN, payload, len);
    c->tx_len += FRAME_HEADER_LEN + (size_t)len;
    return conn_flush(c);                   /* usually goes out right away */
}

int conn_sendf(conn_t *c, uint16_t type, const char *fmt, ...) {
    char buf[16384];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    if (n < 0) return -1;
    if ((size_t)n >= sizeof buf) n = sizeof buf - 1;
    return conn_send(c, type, buf, (uint32_t)n);
}

int conn_flush(conn_t *c) {
    while (!c->dead && c->tx_off < c->tx_len) {
        ssize_t w = send(c->fd, c->tx + c->tx_off, c->tx_len - c->tx_off, 0);
        if (w < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) return 0;   /* poll for POLLOUT */
            c->dead = 1;
            return -1;
        }
        c->tx_off += (size_t)w;
    }
    if (c->tx_off == c->tx_len) c->tx_off = c->tx_len = 0;
    return c->dead ? -1 : 0;
}

/* Feeds bytes into the frame assembler. Returns -1 on a malformed frame. */
static int feed(conn_t *c, const char *p, size_t n,
                void (*on_msg)(conn_t *, uint16_t, char *, uint32_t)) {
    while (n > 0 && !c->dead && !c->close_after_flush) {
        if (c->hdr_got < FRAME_HEADER_LEN) {
            size_t k = FRAME_HEADER_LEN - c->hdr_got;
            if (k > n) k = n;
            memcpy(c->hdr + c->hdr_got, p, k);
            c->hdr_got += k; p += k; n -= k;
            if (c->hdr_got < FRAME_HEADER_LEN) break;
            uint32_t l;
            uint16_t t;
            memcpy(&l, c->hdr, 4);
            memcpy(&t, c->hdr + 4, 2);
            c->rx_len = ntohl(l);
            c->rx_type = ntohs(t);
            if (c->rx_len > MAX_FRAME_PAYLOAD) return -1;
            c->rx_body = malloc((size_t)c->rx_len + 1);
            if (!c->rx_body) return -1;
            c->rx_got = 0;
        }
        size_t k = c->rx_len - c->rx_got;
        if (k > n) k = n;
        memcpy(c->rx_body + c->rx_got, p, k);
        c->rx_got += k; p += k; n -= k;
        if (c->rx_got == c->rx_len) {
            char *body = c->rx_body;
            uint32_t len = c->rx_len;
            uint16_t type = c->rx_type;
            body[len] = '\0';               /* text payloads can be used as C strings */
            c->rx_body = NULL;
            c->hdr_got = 0;
            on_msg(c, type, body, len);
            free(body);
        }
    }
    return 0;
}

int conn_read(conn_t *c, void (*on_msg)(conn_t *, uint16_t, char *, uint32_t)) {
    static char buf[READ_CHUNK];
    ssize_t r;
    do {
        r = recv(c->fd, buf, sizeof buf, 0);
    } while (r < 0 && errno == EINTR);
    if (r < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) return 0;
        c->dead = 1;
        return -1;
    }
    if (r == 0) { c->dead = 1; return -1; }
    if (feed(c, buf, (size_t)r, on_msg) < 0) { c->dead = 1; return -1; }
    return 0;
}

static void destroy(conn_t *c) {
    close(c->fd);
    free(c->rx_body);
    free(c->tx);
    free(c);
}

void conn_reap(void (*on_close)(conn_t *)) {
    int i = 0;
    while (i < nconns) {
        conn_t *c = conns[i];
        int done = c->dead || (c->close_after_flush && c->tx_off == c->tx_len);
        if (!done) { i++; continue; }
        if (on_close) on_close(c);
        conns[i] = conns[--nconns];         /* order does not matter */
        destroy(c);
    }
}

void conns_free_all(void) {
    for (int i = 0; i < nconns; i++) destroy(conns[i]);
    free(conns);
    conns = NULL;
    nconns = cap = 0;
}
