/* Non-blocking stdin reader for admin commands such as "drain" (§9).
 *
 * It deliberately does NOT set O_NONBLOCK on stdin: that flag lives on the
 * open file description shared with the parent shell, and would leave the
 * terminal non-blocking after the worker exits. Instead the caller poll()s
 * the fd and we do exactly one read() when it is readable, which cannot block.
 */
#include "worker.h"
#include <ctype.h>
#include <errno.h>
#include <string.h>
#include <unistd.h>

void admin_init(admin_reader_t *r, int fd) {
    memset(r, 0, sizeof *r);
    r->fd = fd;
}

int admin_fd(const admin_reader_t *r) { return r->fd; }

void admin_close(admin_reader_t *r) { r->fd = -1; }

static void dispatch_line(admin_reader_t *r, size_t n, admin_handler_fn h, void *ctx) {
    char line[sizeof r->buf];
    memcpy(line, r->buf, n);
    line[n] = '\0';
    size_t s = 0, e = n;
    while (s < e && isspace((unsigned char)line[s])) s++;
    while (e > s && isspace((unsigned char)line[e - 1])) e--;
    line[e] = '\0';
    if (e > s && h) h(line + s, ctx);
}

void admin_on_readable(admin_reader_t *r, admin_handler_fn h, void *ctx) {
    if (r->fd < 0) return;
    char tmp[256];
    ssize_t n = read(r->fd, tmp, sizeof tmp);
    if (n < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) return;
        admin_close(r);
        return;
    }
    if (n == 0) {                       /* EOF: stop watching stdin, worker keeps running */
        admin_close(r);
        return;
    }
    for (ssize_t i = 0; i < n; i++) {
        char c = tmp[i];
        if (c == '\n') {
            if (!r->discarding) dispatch_line(r, r->len, h, ctx);
            r->len = 0;
            r->discarding = 0;
        } else if (!r->discarding) {
            if (r->len + 1 < sizeof r->buf) r->buf[r->len++] = c;
            else { r->discarding = 1; r->len = 0; }   /* over-long line: drop it */
        }
    }
}
