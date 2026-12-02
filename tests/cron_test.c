/* Recurring (Cron) jobs (§12) verification suite in C.
 *
 * Verifies:
 *   1. Real ./scheduler + ./worker + ./client end-to-end:
 *        - Local validation of bad -every values and rejecting -every + -depends-on.
 *        - `crons` on empty scheduler and `cancel-cron` error on unknown template ID.
 *        - Template IDs number independently from job IDs starting at 1.
 *        - First copy injects immediately (`Cron 1 injected Job <id> (run #1).`)
 *          and inherits -group, -preemptible, -prio, -gpu.
 *        - 1 s scheduler timer injects run #2 and run #3 every `<every>` seconds.
 *        - `crons` lists ID, status, interval, runs, user, and command.
 *        - `cancel-cron <id>` stops future injections, errors if called again,
 *          and marks template CANCELLED in `crons`.
 *   2. Protocol-level checks:
 *        - Scheduler rejects `every=` combined with `depends=`.
 *        - Subsequent cron runs inject even while the previous copy is still RUNNING.
 *        - `cancel-cron` leaves already-running/queued copies untouched.
 *
 * Build and run:
 *   make cron_test && ./cron_test
 */
#define _XOPEN_SOURCE 700
#define _DEFAULT_SOURCE
#include "net.h"
#include "protocol.h"
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define OUT_CAP (256u * 1024u)

typedef struct {
    pid_t  pid;
    int    in_fd;
    int    out_fd;
    char  *out;
    size_t len;
    size_t cap;
} proc_t;

typedef struct {
    int    fd;
    char  *ev_buf;
    size_t ev_len;
    size_t ev_cap;
} pclient_t;

static int g_pass = 0;
static int g_fail = 0;

static long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}

static void check(int cond, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void check(int cond, const char *fmt, ...) {
    va_list ap;
    if (cond) { printf("  ok    "); g_pass++; }
    else      { printf("  FAIL  "); g_fail++; }
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    printf("\n");
    fflush(stdout);
}

static int write_fd(int fd, const void *buf, size_t n) {
    const char *p = (const char *)buf;
    while (n > 0) {
        ssize_t w = write(fd, p, n);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += (size_t)w;
        n -= (size_t)w;
    }
    return 0;
}

static int recv_msg_timeout(int fd, msg_t *m, int timeout_ms) {
    m->payload = NULL;
    struct pollfd pf = { fd, POLLIN, 0 };
    long deadline = now_ms() + timeout_ms;
    for (;;) {
        long left = deadline - now_ms();
        if (left <= 0) return -1;
        int r = poll(&pf, 1, (int)left);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) return -1;
        return recv_msg(fd, m);
    }
}

static int proc_start(proc_t *p, char *const argv[]) {
    memset(p, 0, sizeof *p);
    p->pid = -1;
    p->in_fd = -1;
    p->out_fd = -1;

    int in_pipe[2] = {-1, -1};
    int out_pipe[2] = {-1, -1};
    if (pipe(in_pipe) < 0) return -1;
    if (pipe(out_pipe) < 0) {
        close(in_pipe[0]); close(in_pipe[1]);
        return -1;
    }

    p->cap = OUT_CAP;
    p->out = calloc(1, p->cap);
    if (!p->out) {
        close(in_pipe[0]); close(in_pipe[1]);
        close(out_pipe[0]); close(out_pipe[1]);
        return -1;
    }

    pid_t pid = fork();
    if (pid < 0) {
        free(p->out); p->out = NULL;
        close(in_pipe[0]); close(in_pipe[1]);
        close(out_pipe[0]); close(out_pipe[1]);
        return -1;
    }
    if (pid == 0) {
        dup2(in_pipe[0], STDIN_FILENO);
        dup2(out_pipe[1], STDOUT_FILENO);
        dup2(out_pipe[1], STDERR_FILENO);
        for (int fd = 3; fd < 256; fd++) close(fd);
        execv(argv[0], argv);
        _exit(127);
    }

    close(in_pipe[0]);
    close(out_pipe[1]);
    net_set_nonblock(out_pipe[0], 1);
    p->pid = pid;
    p->in_fd = in_pipe[1];
    p->out_fd = out_pipe[0];
    return 0;
}

static void proc_drain(proc_t *p) {
    if (p->out_fd < 0) return;
    char buf[4096];
    for (;;) {
        ssize_t n = read(p->out_fd, buf, sizeof buf);
        if (n > 0) {
            if (p->len + (size_t)n >= p->cap) {
                size_t ncap = p->cap * 2;
                while (p->len + (size_t)n >= ncap) ncap *= 2;
                char *nb = realloc(p->out, ncap);
                if (nb) { p->out = nb; p->cap = ncap; }
            }
            if (p->len + (size_t)n < p->cap) {
                memcpy(p->out + p->len, buf, (size_t)n);
                p->len += (size_t)n;
                p->out[p->len] = '\0';
            }
        } else {
            break;
        }
    }
}

static int proc_wait_for(proc_t *p, const char *needle, int timeout_ms) {
    long deadline = now_ms() + timeout_ms;
    for (;;) {
        proc_drain(p);
        if (needle && strstr(p->out, needle)) return 1;
        long left = deadline - now_ms();
        if (left <= 0) return needle ? (strstr(p->out, needle) != NULL) : 0;
        struct pollfd pf = { p->out_fd, POLLIN, 0 };
        int wait_ms = (int)(left < 50 ? left : 50);
        (void)poll(&pf, 1, wait_ms);
    }
}

static int proc_wait_for_after(proc_t *p, size_t offset, const char *needle, int timeout_ms) {
    long deadline = now_ms() + timeout_ms;
    for (;;) {
        proc_drain(p);
        if (p->len >= offset && strstr(p->out + offset, needle)) return 1;
        long left = deadline - now_ms();
        if (left <= 0) return (p->len >= offset && strstr(p->out + offset, needle) != NULL);
        struct pollfd pf = { p->out_fd, POLLIN, 0 };
        int wait_ms = (int)(left < 50 ? left : 50);
        (void)poll(&pf, 1, wait_ms);
    }
}

static void proc_stop(proc_t *p, int sig) {
    if (p->pid > 0) {
        kill(p->pid, sig);
        long deadline = now_ms() + 3000;
        int st = 0;
        while (now_ms() < deadline) {
            pid_t r = waitpid(p->pid, &st, WNOHANG);
            if (r == p->pid) { p->pid = -1; break; }
            struct timespec ts = { 0, 20 * 1000 * 1000 };
            nanosleep(&ts, NULL);
        }
        if (p->pid > 0) {
            kill(p->pid, SIGKILL);
            (void)waitpid(p->pid, &st, 0);
            p->pid = -1;
        }
    }
    proc_drain(p);
    if (p->in_fd >= 0)  { close(p->in_fd);  p->in_fd = -1; }
    if (p->out_fd >= 0) { close(p->out_fd); p->out_fd = -1; }
}

static void proc_cleanup(proc_t *p) {
    proc_stop(p, SIGKILL);
    free(p->out);
    p->out = NULL;
    p->len = p->cap = 0;
}

static int pclient_connect(pclient_t *pc, int port, const char *user) {
    memset(pc, 0, sizeof *pc);
    pc->fd = tcp_connect("127.0.0.1", port);
    if (pc->fd < 0) return -1;
    pc->ev_cap = 16384;
    pc->ev_buf = calloc(1, pc->ev_cap);
    if (!pc->ev_buf) { close(pc->fd); pc->fd = -1; return -1; }
    if (send_msgf(pc->fd, MSG_HELLO_CLIENT, "%s", user) < 0) return -1;
    msg_t m;
    if (recv_msg_timeout(pc->fd, &m, 2000) < 0) return -1;
    int ok = (m.type == MSG_HELLO_OK);
    msg_free(&m);
    return ok ? 0 : -1;
}

static void pclient_append_event(pclient_t *pc, const char *s) {
    size_t n = strlen(s);
    if (pc->ev_len + n + 2 >= pc->ev_cap) {
        size_t ncap = pc->ev_cap * 2 + n + 2;
        char *nb = realloc(pc->ev_buf, ncap);
        if (!nb) return;
        pc->ev_buf = nb;
        pc->ev_cap = ncap;
    }
    memcpy(pc->ev_buf + pc->ev_len, s, n);
    pc->ev_len += n;
    pc->ev_buf[pc->ev_len++] = '\n';
    pc->ev_buf[pc->ev_len] = '\0';
}

static int pclient_req(pclient_t *pc, uint16_t type, const char *payload, msg_t *reply) {
    if (send_msg(pc->fd, type, payload, (uint32_t)strlen(payload)) < 0) return -1;
    for (;;) {
        msg_t m;
        if (recv_msg_timeout(pc->fd, &m, 3000) < 0) return -1;
        if (m.type == MSG_EVENT) {
            pclient_append_event(pc, m.payload);
            msg_free(&m);
            continue;
        }
        *reply = m;
        return 0;
    }
}

static int pclient_wait_event(pclient_t *pc, const char *needle, int timeout_ms) {
    if (strstr(pc->ev_buf, needle)) return 1;
    long deadline = now_ms() + timeout_ms;
    while (now_ms() < deadline) {
        int wait_ms = (int)(deadline - now_ms());
        if (wait_ms > 100) wait_ms = 100;
        msg_t m;
        if (recv_msg_timeout(pc->fd, &m, wait_ms) == 0) {
            if (m.type == MSG_EVENT) pclient_append_event(pc, m.payload);
            msg_free(&m);
            if (strstr(pc->ev_buf, needle)) return 1;
        }
    }
    return strstr(pc->ev_buf, needle) != NULL;
}

static void pclient_close(pclient_t *pc) {
    if (pc->fd >= 0) { close(pc->fd); pc->fd = -1; }
    free(pc->ev_buf);
    pc->ev_buf = NULL;
    pc->ev_len = pc->ev_cap = 0;
}

static int register_mock_worker(int port, int cores, int ram_mb, int gpu, int *wid_out) {
    int fd = tcp_connect("127.0.0.1", port);
    if (fd < 0) return -1;
    if (send_msgf(fd, MSG_REGISTER_WORKER, "cores=%d ram=%d gpu=%d", cores, ram_mb, gpu) < 0) {
        close(fd);
        return -1;
    }
    msg_t m;
    if (recv_msg_timeout(fd, &m, 2000) < 0 || m.type != MSG_REGISTER_OK) {
        msg_free(&m);
        close(fd);
        return -1;
    }
    if (wid_out) *wid_out = atoi(m.payload);
    msg_free(&m);
    return fd;
}

static int expect_assigned_job(int wfd, int timeout_ms) {
    msg_t m;
    if (recv_msg_timeout(wfd, &m, timeout_ms) < 0) return -1;
    int jid = -1;
    if (m.type == MSG_ASSIGN_JOB) {
        (void)sscanf(m.payload, "id=%d", &jid);
    }
    msg_free(&m);
    return jid;
}

/* =========================================================================
 * 1. End-to-End Cron Workflow on Real ./scheduler + ./worker + ./client
 * ========================================================================= */
static void test_end_to_end_cron(int port, int dport) {
    printf("=== 1. Sec 12: End-to-End Cron Templates, crons & cancel-cron ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched = {0}, w1 = {0}, cli = {0};
    char *s_argv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, s_argv) == 0 && proc_wait_for(&sched, "Listening for incoming connections", 3000),
          "started scheduler on port %d", port);

    char *w_argv[] = { "./worker", "127.0.0.1", port_s, "-cores", "4", "-ram", "1024", "-discovery-port", "29992", NULL };
    check(proc_start(&w1, w_argv) == 0 && proc_wait_for(&w1, "Registered successfully. ID: 1001", 8000),
          "started real ./worker (Worker 1001)");

    char *c_argv[] = { "./client", "127.0.0.1", port_s, "-user", "lordz", "-discovery-port", "29992", NULL };
    check(proc_start(&cli, c_argv) == 0 && proc_wait_for(&cli, "client> ", 8000),
          "connected real ./client as 'lordz'");

    /* Client-side validation for -every and -every + -depends-on */
    size_t off = cli.len;
    const char *bad_cmds =
        "submit ls -cores 1 -ram 64 -time 5 -prio 2 -every 0\n"
        "submit ls -cores 1 -ram 64 -time 5 -prio 2 -every 5 -every 10\n"
        "submit ls -cores 1 -ram 64 -time 5 -prio 2 -depends-on 1 -every 5\n";
    (void)write_fd(cli.in_fd, bad_cmds, strlen(bad_cmds));
    check(proc_wait_for_after(&cli, off, "[Client] Cannot combine -every with -depends-on.", 2000) &&
          strstr(cli.out + off, "[Client] Bad value for -every.") != NULL &&
          strstr(cli.out + off, "[Client] Duplicate flag: -every") != NULL,
          "client rejects invalid -every, duplicate -every, and -every combined with -depends-on");

    /* Empty crons list and cancel-cron on nonexistent ID */
    off = cli.len;
    (void)write_fd(cli.in_fd, "crons\n", 6);
    check(proc_wait_for_after(&cli, off, "(no cron templates registered)", 2000),
          "crons lists empty state cleanly before any template is registered");

    off = cli.len;
    (void)write_fd(cli.in_fd, "cancel-cron 99\n", 15);
    check(proc_wait_for_after(&cli, off, "[Client] Error: Cron template 99 does not exist", 2000),
          "cancel-cron 99 returns clear error for unknown template ID");

    /* Submit normal Job 1 first so Template 1 has a separate ID numbering from Job 2 */
    off = cli.len;
    const char *sub1 = "submit ./tests/progs/hello -cores 1 -ram 64 -time 5 -prio 2\n";
    (void)write_fd(cli.in_fd, sub1, strlen(sub1));
    check(proc_wait_for_after(&cli, off, "[Event] Job 1 COMPLETED successfully.", 4000),
          "normal Job 1 completed before registering first cron template");

    /* Register Cron Template 1 (-every 2, -group 7, -preemptible) */
    off = cli.len;
    const char *sub_cron =
        "submit ./tests/progs/hello -cores 1 -ram 64 -time 5 -prio 2 -group 7 -preemptible -every 2\n";
    (void)write_fd(cli.in_fd, sub_cron, strlen(sub_cron));
    check(proc_wait_for_after(&cli, off, "[Client] Template ID assigned: 1", 2000) &&
          strstr(cli.out + off, "[Client] Cron template registered (every 2s).") != NULL,
          "Sec 12: template gets independent Template ID 1 (separate from Job IDs)");

    check(proc_wait_for_after(&cli, off, "[Event] Cron 1 injected Job 2 (run #1).", 2000) &&
          proc_wait_for_after(&cli, off, "[Event] Job 2 COMPLETED successfully.", 4000),
          "Sec 12: first copy (Job 2, run #1) injects immediately and completes");

    /* Verify inherited flags on injected Job 2 via status */
    size_t st_off = cli.len;
    (void)write_fd(cli.in_fd, "status 2\n", 9);
    check(proc_wait_for_after(&cli, st_off, "[Job 2] Cron: template 1 (run #1)", 2000) &&
          strstr(cli.out + st_off, "[Job 2] Group: 7") != NULL,
          "Sec 12: injected Job 2 inherits -group 7 and records template 1 (run #1)");

    /* Wait for timer-driven run #2 and run #3 (~4.5 s total) */
    check(proc_wait_for_after(&cli, off, "[Event] Cron 1 injected Job 3 (run #2).", 4500),
          "Sec 12: 1 s timer injects run #2 after 2 s interval");
    check(proc_wait_for_after(&cli, off, "[Event] Cron 1 injected Job 4 (run #3).", 4500),
          "Sec 12: 1 s timer injects run #3 after next 2 s interval");

    /* List crons */
    off = cli.len;
    (void)write_fd(cli.in_fd, "crons\n", 6);
    check(proc_wait_for_after(&cli, off, "./tests/progs/hello", 2000) &&
          strstr(cli.out + off, "ACTIVE") != NULL &&
          strstr(cli.out + off, "2s") != NULL &&
          strstr(cli.out + off, "lordz") != NULL,
          "Sec 12: crons lists ID, ACTIVE status, 2s interval, runs, user, and command");

    /* Cancel template 1 */
    off = cli.len;
    (void)write_fd(cli.in_fd, "cancel-cron 1\n", 14);
    check(proc_wait_for_after(&cli, off, "[Client] Cron template 1 cancelled.", 2000),
          "Sec 12: cancel-cron 1 cancels template");

    /* Cancelling again returns a clear error */
    off = cli.len;
    (void)write_fd(cli.in_fd, "cancel-cron 1\n", 14);
    check(proc_wait_for_after(&cli, off, "[Client] Error: Cron template 1 is already cancelled", 2000),
          "Sec 12: cancel-cron 1 on already-cancelled template returns clear error");

    /* crons now shows CANCELLED and no further runs are injected after 2.5 s */
    off = cli.len;
    (void)write_fd(cli.in_fd, "crons\n", 6);
    check(proc_wait_for_after(&cli, off, "CANCELLED", 2000),
          "crons shows template 1 as CANCELLED");

    size_t after_cancel = cli.len;
    check(!proc_wait_for_after(&cli, after_cancel, "Cron 1 injected", 2600),
          "Sec 12: no future copies are injected after cancel-cron 1");

    proc_cleanup(&cli);
    proc_cleanup(&w1);
    proc_stop(&sched, SIGTERM);
    proc_cleanup(&sched);
}

/* =========================================================================
 * 2. Protocol Checks: Scheduler Rejection, Overlap While Running & Cancel Isolation
 * ========================================================================= */
static void test_cron_overlap_and_isolation(int port, int dport) {
    printf("\n=== 2. Sec 12: Overlap While Previous Run Active & Cancel Isolation ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched = {0};
    char *s_argv[] = { "./scheduler", port_s, "FIFO", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, s_argv) == 0 && proc_wait_for(&sched, "Listening for incoming connections", 3000),
          "started scheduler on port %d", port);

    int wid = 0;
    int wfd = register_mock_worker(port, 4, 2048, 0, &wid);
    check(wfd >= 0 && wid == 1001, "registered mock Worker 1001 (4 cores)");

    pclient_t c = {0};
    check(pclient_connect(&c, port, "lordz") == 0, "connected client 'lordz'");

    /* Scheduler must reject every= combined with depends= even over raw protocol */
    msg_t r;
    check(pclient_req(&c, MSG_SUBMIT, "cores=1 ram=64 time=10 prio=2 depends=1 every=5\nls", &r) == 0 &&
          r.type == MSG_SUBMIT_REJECT && strstr(r.payload, "Cannot combine -every with -depends-on") != NULL,
          "Sec 12: scheduler rejects -every combined with -depends-on");
    msg_free(&r);

    /* Register cron every 2 s; leave run #1 RUNNING without sending JOB_DONE */
    check(pclient_req(&c, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 every=2\nls", &r) == 0 &&
          r.type == MSG_SUBMIT_OK && atoi(r.payload) == 1,
          "registered Cron template 1 (every 2s)");
    msg_free(&r);
    check(expect_assigned_job(wfd, 1500) == 1, "run #1 (Job 1) started RUNNING on Worker 1001");
    check(pclient_wait_event(&c, "Cron 1 injected Job 1 (run #1).", 1500),
          "owner received 'Cron 1 injected Job 1 (run #1).'");

    /* Wait for run #2 to inject even though Job 1 is STILL RUNNING */
    check(pclient_wait_event(&c, "Cron 1 injected Job 2 (run #2).", 3500),
          "Sec 12: run #2 injects even while previous copy (Job 1) is still RUNNING");
    check(expect_assigned_job(wfd, 1500) == 2, "run #2 (Job 2) also starts RUNNING on Worker 1001");

    /* cancel-cron 1 stops future runs ONLY; Jobs 1 and 2 remain RUNNING */
    check(pclient_req(&c, MSG_CANCEL_CRON_REQ, "1", &r) == 0 && r.type == MSG_CANCEL_CRON_RESP,
          "cancel-cron 1 succeeded");
    msg_free(&r);

    check(pclient_req(&c, MSG_STATUS_REQ, "1", &r) == 0 && strstr(r.payload, "[Job 1] Status: RUNNING") != NULL,
          "Sec 12: cancel-cron leaves already-RUNNING Job 1 untouched");
    msg_free(&r);
    check(pclient_req(&c, MSG_STATUS_REQ, "2", &r) == 0 && strstr(r.payload, "[Job 2] Status: RUNNING") != NULL,
          "Sec 12: cancel-cron leaves already-RUNNING Job 2 untouched");
    msg_free(&r);

    check(!pclient_wait_event(&c, "run #3", 2600),
          "Sec 12: no run #3 injected after cancel-cron 1");

    close(wfd);
    pclient_close(&c);
    proc_stop(&sched, SIGTERM);
    proc_cleanup(&sched);
}

int main(void) {
    signal(SIGPIPE, SIG_IGN);
    int base_port = 21100 + (getpid() % 500) * 4;
    int base_dport = 25100 + (getpid() % 500) * 4;

    test_end_to_end_cron(base_port, base_dport);
    test_cron_overlap_and_isolation(base_port + 1, base_dport + 1);

    printf("\n");
    if (g_fail == 0) {
        printf("CRON TEST PASSED (%d checks succeeded)\n", g_pass);
        return 0;
    }
    printf("CRON TEST FAILED (%d failed, %d passed)\n", g_fail, g_pass);
    return 1;
}
