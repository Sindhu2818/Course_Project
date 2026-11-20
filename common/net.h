#ifndef NET_H
#define NET_H
#include <signal.h>
#include <stddef.h>
#include <stdint.h>

#define FRAME_HEADER_LEN 6

typedef struct {
    uint16_t type;
    uint32_t len;
    char    *payload;   /* malloc'd, always NUL-terminated; release with msg_free() */
} msg_t;

void net_init(void);                               /* call once at program start (ignores SIGPIPE) */
int  tcp_listen(int port);                         /* listening fd, or -1 */
int  tcp_connect(const char *host, int port);      /* connected fd, or -1 */
int  tcp_connect_timeout(const char *host, int port, int timeout_ms,
                         const volatile sig_atomic_t *stop);
int  net_set_nonblock(int fd, int enable);         /* 0 ok, -1 error */
int  send_all(int fd, const void *buf, size_t n);  /* 0 ok, -1 error */
int  recv_all(int fd, void *buf, size_t n);        /* 0 ok, -1 error or peer closed */
int  send_msg(int fd, uint16_t type, const void *payload, uint32_t len);
int  send_msgf(int fd, uint16_t type, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
int  recv_msg(int fd, msg_t *m);                   /* 0 ok, -1 error or peer closed */
void msg_free(msg_t *m);

#endif
