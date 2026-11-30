#include "client.h"
#include <ctype.h>
#include <errno.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define MAX_INPUT_LINE 4096

volatile sig_atomic_t g_sigint = 0;

static void on_sigint(int s) { (void)s; g_sigint = 1; }

static int parse_port(const char *s, int *out) {
    if (!s || !isdigit((unsigned char)*s)) return -1;
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (errno || end == s || *end || v < 1 || v > 65535) return -1;
    *out = (int)v;
    return 0;
}

static int parse_args(int argc, char **argv, client_t *c) {
    memset(c, 0, sizeof *c);
    c->fd = -1;
    c->following_job = -1;
    c->disc_port = DEFAULT_DISCOVERY_PORT;
    c->last_log_char = '\n';
    int positional = 0;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "-user") && i + 1 < argc) {
            const char *u = argv[++i];
            if (valid_username(u)) {
                snprintf(c->user, sizeof c->user, "%s", u);
                c->bad_user_arg = 0;
            } else {
                c->user[0] = '\0';
                c->bad_user_arg = 1;
            }
        } else if (!strcmp(argv[i], "-discovery-port") && i + 1 < argc) {
            if (parse_port(argv[++i], &c->disc_port) < 0) return -1;
        } else if (argv[i][0] != '-' && positional == 0) {
            int n = snprintf(c->fb_ip, sizeof c->fb_ip, "%s", argv[i]);
            if (n < 0 || (size_t)n >= sizeof c->fb_ip) return -1;
            positional = 1;
        } else if (argv[i][0] != '-' && positional == 1) {
            if (parse_port(argv[i], &c->fb_port) < 0) return -1;
            positional = 2;
        } else {
            return -1;
        }
    }
    if (positional == 1) return -1;   /* ip without port */
    return 0;
}

static void reset_session_state(client_t *c) {
    c->following_job = -1;
    c->waiting = 0;
    c->waiting_logs = 0;
    c->discard_replies = 0;
    c->discard_logs = 0;
    c->conn_broken = 0;
    c->last_log_char = '\n';
}

static int do_reconnect(client_t *c) {
    if (conn_reconnect(c) < 0) return -1;
    reset_session_state(c);
    print_prompt();
    return 0;
}

/* Ctrl+C returns to the prompt; it never exits the client. */
static void handle_sigint(client_t *c, size_t *inlen, int *discard_line) {
    if (c->following_job >= 0) {
        char p[32];
        snprintf(p, sizeof p, "%d", c->following_job);
        (void)client_send_msg(c, MSG_LOGS_STOP, p, (uint32_t)strlen(p), CLIENT_IO_TIMEOUT_MS);
        printf("\n[Client] Stopped following Job %d.\n", c->following_job);
        c->following_job = -1;
        c->last_log_char = '\n';
    } else {
        if (c->waiting) {
            if (c->waiting_logs) c->discard_logs++;
            else                 c->discard_replies++;
        }
        printf("\n");
    }
    c->waiting = 0;
    c->waiting_logs = 0;
    *inlen = 0;
    *discard_line = 0;
    if (!c->conn_broken) print_prompt();
}

static void execute_line(client_t *c, char *line, size_t line_len, int *quit) {
    if (memchr(line, '\0', line_len) != NULL) {
        if (c->following_job < 0) {
            printf("[Client] Invalid input (contains NUL byte).\n");
            print_prompt();
        }
        return;
    }
    line[line_len] = '\0';
    if (line_len > 0 && line[line_len - 1] == '\r') line[line_len - 1] = '\0';
    if (c->following_job < 0) {            /* while following, typing is ignored */
        cmd_result_t res = cmd_handle_line(c, line);
        if (res == CMD_QUIT)         *quit = 1;
        else if (res == CMD_LOCAL)   print_prompt();
        else if (res == CMD_DISCONN) c->conn_broken = 1;
    }
}

static void process_input(client_t *c, char *inbuf, size_t *inlen, int *discard_line,
                          int stdin_eof, int *quit) {
    while (!*quit && !c->conn_broken) {
        if (*discard_line) {
            char *nl = memchr(inbuf, '\n', *inlen);
            if (!nl) {
                *inlen = 0;
                if (stdin_eof) {
                    *discard_line = 0;
                    if (c->following_job < 0) {
                        printf("[Client] Input line too long (max %d bytes); discarded.\n",
                               MAX_INPUT_LINE - 1);
                        if (!c->waiting) print_prompt();
                    }
                }
                return;
            }
            size_t used = (size_t)(nl - inbuf) + 1;
            memmove(inbuf, inbuf + used, *inlen - used);
            *inlen -= used;
            *discard_line = 0;
            if (c->following_job < 0) {
                printf("[Client] Input line too long (max %d bytes); discarded.\n",
                       MAX_INPUT_LINE - 1);
                if (!c->waiting) print_prompt();
            }
            continue;
        }

        if (c->waiting) {
            /* Do not pipeline commands while waiting; still detect oversized lines. */
            if (*inlen >= MAX_INPUT_LINE && memchr(inbuf, '\n', *inlen) == NULL) {
                *inlen = 0;
                *discard_line = 1;
            }
            return;
        }

        char *nl = memchr(inbuf, '\n', *inlen);
        if (!nl) {
            if (*inlen >= MAX_INPUT_LINE) {
                *inlen = 0;
                *discard_line = 1;
                continue;
            }
            if (stdin_eof && *inlen > 0) {
                size_t len = *inlen;
                *inlen = 0;
                execute_line(c, inbuf, len, quit);
            }
            return;
        }

        size_t line_len = (size_t)(nl - inbuf);
        size_t used = line_len + 1;
        execute_line(c, inbuf, line_len, quit);
        memmove(inbuf, inbuf + used, *inlen - used);
        *inlen -= used;
    }
}

int main(int argc, char **argv) {
    setvbuf(stdout, NULL, _IOLBF, 0);
    client_t c;
    if (parse_args(argc, argv, &c) < 0) {
        fprintf(stderr, "Usage: %s [<scheduler_ip> <scheduler_port>] [-user <username>] [-discovery-port <port>]\n", argv[0]);
        return 1;
    }
    net_init();

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigint;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);   /* no SA_RESTART: blocking calls return EINTR */

    if (conn_connect(&c) < 0) return 1;
    printf("[Client] Connected to Scheduler.\n");
    if (conn_login(&c, 1) < 0) {
        frame_reader_reset(&c.rx);
        if (c.fd >= 0) close(c.fd);
        return 1;
    }
    print_prompt();

    char inbuf[MAX_INPUT_LINE + 1];
    size_t inlen = 0;
    int discard_line = 0;
    int stdin_eof = 0;
    int is_tty = isatty(0);
    int quit = 0;

    while (!quit) {
        if (g_sigint) {
            g_sigint = 0;
            handle_sigint(&c, &inlen, &discard_line);
        }

        if (c.conn_broken || client_rx_stalled(&c, CLIENT_RX_STALL_MS)) {
            if (do_reconnect(&c) < 0) break;
            continue;
        }

        if (!c.waiting && (inlen > 0 || (stdin_eof && discard_line))) {
            process_input(&c, inbuf, &inlen, &discard_line, stdin_eof, &quit);
            if (quit) break;
            if (c.conn_broken) {
                if (do_reconnect(&c) < 0) break;
                continue;
            }
        }

        if (stdin_eof && inlen == 0 && !discard_line) {
            if (is_tty || (!c.waiting && c.following_job < 0)) break;
        }

        /* One loop watches BOTH the keyboard and the scheduler socket, so
         * [Event] lines show up even while the user sits at the prompt.
         * The 200 ms timeout makes sure Ctrl+C and stalled partial frames are caught. */
        struct pollfd pf[2] = {
            {(!stdin_eof && inlen < MAX_INPUT_LINE) ? 0 : -1, POLLIN, 0},
            {c.fd, POLLIN, 0}
        };
        int r = poll(pf, 2, 200);
        if (r < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            break;
        }

        if (pf[1].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) {
            if (pf[1].revents & POLLNVAL) {
                if (do_reconnect(&c) < 0) break;
                continue;
            }
            int reconnected = 0;
            while (!g_sigint) {
                msg_t m;
                int rr = client_recv_step(&c, &m);
                if (rr == 1) {
                    display_message(&c, &m);
                    msg_free(&m);
                } else if (rr == 0) {
                    break;
                } else {
                    if (do_reconnect(&c) < 0) quit = 1;
                    reconnected = 1;
                    break;
                }
            }
            if (quit) break;
            if (reconnected) continue;
        }

        if (pf[0].fd >= 0 && (pf[0].revents & (POLLIN | POLLHUP | POLLERR))) {
            ssize_t n = read(0, inbuf + inlen, MAX_INPUT_LINE - inlen);
            if (n < 0) {
                if (errno == EINTR) continue;
                stdin_eof = 1;
            } else if (n == 0) {
                stdin_eof = 1;
            } else {
                inlen += (size_t)n;
            }
            process_input(&c, inbuf, &inlen, &discard_line, stdin_eof, &quit);
        }
    }

    frame_reader_reset(&c.rx);
    if (c.fd >= 0) close(c.fd);
    printf("\n[Client] Bye.\n");
    return 0;
}
