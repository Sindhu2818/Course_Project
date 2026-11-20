#ifndef CLIENT_H
#define CLIENT_H
#include <signal.h>
#include "net.h"
#include "protocol.h"

#define CLIENT_MAX_FRAME_PAYLOAD (8u * 1024u * 1024u)
#define CLIENT_IO_TIMEOUT_MS     5000
#define CLIENT_RX_STALL_MS       15000

typedef struct {
    unsigned char hdr[FRAME_HEADER_LEN];
    size_t        hdr_got;
    uint16_t      type;
    uint32_t      len;
    char         *body;
    size_t        body_got;
    long          last_rx_ms;   /* monotonic ms of last byte received mid-frame */
} frame_reader_t;

typedef struct {
    char           user[MAX_USERNAME_LEN + 1];
    int            bad_user_arg;     /* 1 if -user CLI value was invalid */
    char           fb_ip[64];        /* fallback scheduler address from the command line */
    int            fb_port;          /* 0 = no fallback given */
    int            disc_port;
    int            fd;               /* non-blocking TCP socket to scheduler, -1 when disconnected */
    int            following_job;    /* job id of `logs -f`, or -1 */
    int            waiting;          /* 1 while a command's reply has not arrived yet */
    int            waiting_logs;     /* 1 while waiting for non-follow `logs <id>` */
    int            discard_replies;  /* count of non-log replies cancelled by Ctrl+C */
    int            discard_logs;     /* count of non-follow log requests cancelled by Ctrl+C */
    int            conn_broken;      /* 1 when a send failed and caller should reconnect */
    char           last_log_char;    /* last byte of job output printed ('\n' initially) */
    frame_reader_t rx;               /* incremental non-blocking frame reader */
} client_t;

typedef enum { CMD_LOCAL, CMD_SENT, CMD_QUIT, CMD_DISCONN } cmd_result_t;

extern volatile sig_atomic_t g_sigint;

/* conn.c */
int  valid_username(const char *s);
void frame_reader_reset(frame_reader_t *rx);
int  client_send_msg(client_t *c, uint16_t type, const void *payload, uint32_t len, int timeout_ms);
int  client_recv_step(client_t *c, msg_t *out); /* 1 = msg ready, 0 = partial, -1 = error/closed */
int  client_rx_stalled(const client_t *c, long max_stall_ms);
int  conn_connect(client_t *c);                 /* discovery, then fallback; opens non-blocking c->fd */
int  conn_login(client_t *c, int interactive);  /* 0 ok, -1 net/eof/sigint error, -2 rejected */
int  conn_reconnect(client_t *c);

/* commands.c */
cmd_result_t cmd_handle_line(client_t *c, char *line);

/* display.c */
void print_prompt(void);
void display_message(client_t *c, const msg_t *m);

#endif
