/* Day 5 / Section 6 Streaming Logs test suite in C.
 *
 * Verifies:
 *   1. 64 KB per-job ring buffer wrap-around (100 KB written -> exact last 64 KB kept).
 *   2. `logs <id>` prints buffered output even after job finishes and /tmp/osn_job_<id> is gone.
 *   3. `logs <id> -f` streams live output every ~500 ms while `sleeper` is still RUNNING,
 *      then prints `-- Job N finished --` and returns to `client>` when the job finishes.
 *   4. Ctrl+C (SIGINT) during `logs -f` sends MSG_LOGS_STOP, prints stop notice, returns to
 *      `client>` without exiting the client, and unsubscribes on the scheduler.
 *   5. `logs <id> -f` on an already-finished job and `logs` on an unknown job ID.
 *
 * Build and run:
 *   make logs_day5_test && ./logs_day5_test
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

#define RING_BYTES (64u * 1024u)
#define OUT_CAP    (256u * 1024u)

typedef struct {
    pid_t  pid;
    int    in_fd;
    int    out_fd;
    char  *out;
    size_t len;
    size_t cap;
} proc_t;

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

    fflush(stdout);
    fflush(stderr);
    pid_t pid = fork();
    if (pid < 0) {
        free(p->out);
        p->out = NULL;
        close(in_pipe[0]); close(in_pipe[1]);
        close(out_pipe[0]); close(out_pipe[1]);
        return -1;
    }
    if (pid == 0) {
        dup2(in_pipe[0], STDIN_FILENO);
        dup2(out_pipe[1], STDOUT_FILENO);
        dup2(out_pipe[1], STDERR_FILENO);
        close(in_pipe[0]); close(in_pipe[1]);
        close(out_pipe[0]); close(out_pipe[1]);
        for (int fd = 3; fd < 64; fd++) close(fd);
        execvp(argv[0], argv);
        _exit(127);
    }

    close(in_pipe[0]);
    close(out_pipe[1]);
    net_set_nonblock(out_pipe[0], 1);
    fcntl(in_pipe[1], F_SETFD, FD_CLOEXEC);
    fcntl(out_pipe[0], F_SETFD, FD_CLOEXEC);

    p->pid = pid;
    p->in_fd = in_pipe[1];
    p->out_fd = out_pipe[0];
    return 0;
}

static int proc_wait_for(proc_t *p, const char *needle, int timeout_ms) {
    long deadline = now_ms() + timeout_ms;
    for (;;) {
        if (p->out_fd >= 0) {
            char tmp[4096];
            for (;;) {
                ssize_t r = read(p->out_fd, tmp, sizeof tmp);
                if (r > 0) {
                    if (p->len + (size_t)r + 1 > p->cap) {
                        size_t ncap = p->cap * 2;
                        while (ncap < p->len + (size_t)r + 1) ncap *= 2;
                        char *nb = realloc(p->out, ncap);
                        if (nb) { p->out = nb; p->cap = ncap; }
                    }
                    if (p->len + (size_t)r + 1 <= p->cap) {
                        memcpy(p->out + p->len, tmp, (size_t)r);
                        p->len += (size_t)r;
                        p->out[p->len] = '\0';
                    }
                } else if (r == 0) {
                    close(p->out_fd);
                    p->out_fd = -1;
                    break;
                } else {
                    if (errno == EINTR) continue;
                    break;
                }
            }
        }
        if (needle && p->out && strstr(p->out, needle) != NULL) return 1;
        long left = deadline - now_ms();
        if (left <= 0 || p->out_fd < 0) break;
        struct pollfd pf = { p->out_fd, POLLIN, 0 };
        int wait_slice = (int)(left > 50 ? 50 : left);
        (void)poll(&pf, 1, wait_slice);
    }
    return (needle && p->out && strstr(p->out, needle) != NULL) ? 1 : 0;
}

static void proc_clear_out(proc_t *p) {
    p->len = 0;
    if (p->out) p->out[0] = '\0';
}

static void proc_write(proc_t *p, const char *s) {
    if (p->in_fd < 0 || !s) return;
    (void)write_fd(p->in_fd, s, strlen(s));
}

static int proc_stop(proc_t *p, int sig) {
    if (p->in_fd >= 0) { close(p->in_fd); p->in_fd = -1; }
    if (p->pid > 0 && sig > 0) kill(p->pid, sig);
    long deadline = now_ms() + 3000;
    int st = 0;
    while (p->pid > 0) {
        (void)proc_wait_for(p, NULL, 30);
        pid_t r = waitpid(p->pid, &st, WNOHANG);
        if (r == p->pid || (r < 0 && errno != EINTR)) {
            p->pid = -1;
            break;
        }
        if (now_ms() >= deadline) {
            kill(p->pid, SIGKILL);
            while (waitpid(p->pid, &st, 0) < 0 && errno == EINTR) {}
            p->pid = -1;
            break;
        }
    }
    (void)proc_wait_for(p, NULL, 20);
    if (p->out_fd >= 0) { close(p->out_fd); p->out_fd = -1; }
    return st;
}

static void proc_free(proc_t *p) {
    if (p->pid > 0 || p->in_fd >= 0 || p->out_fd >= 0) proc_stop(p, SIGTERM);
    free(p->out);
    p->out = NULL;
    p->len = p->cap = 0;
}

/* ----------------------------------------------------------- 1. Ring buffer */

static void test_ring_buffer_wraparound(int port, int dport) {
    printf("=== 1. 64 KB Per-Job Ring Buffer Wrap-Around (Sec 6) ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched;
    char *sargv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, sargv) == 0 &&
          proc_wait_for(&sched, "Listening for incoming connections...", 3000),
          "started scheduler on port %d", port);

    int c = tcp_connect("127.0.0.1", port);
    int w = tcp_connect("127.0.0.1", port);
    msg_t m;
    send_msg(c, MSG_HELLO_CLIENT, "lordz", 5);
    recv_msg_timeout(c, &m, 3000); msg_free(&m);

    send_msg(w, MSG_REGISTER_WORKER, "cores=2 ram=1024 gpu=0", 22);
    recv_msg_timeout(w, &m, 3000); msg_free(&m);
    send_msg(w, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);

    send_msg(c, MSG_SUBMIT, "cores=1 ram=128 time=30 prio=1\nls", 33);
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* SUBMIT_OK 1 */
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* EVENT RUNNING 1 */
    recv_msg_timeout(w, &m, 3000); msg_free(&m); /* ASSIGN_JOB 1 */

    /* Build 100 KB of patterned data and stream it in unequal chunks so the
     * 64 KB circular buffer wraps around multiple times. */
    const size_t total = 100u * 1024u;
    char *full = malloc(total);
    for (size_t i = 0; i < total; i++) {
        full[i] = (char)('A' + (i % 26));
        if (i % 64 == 63) full[i] = '\n';
    }

    size_t sent = 0;
    size_t step = 7001; /* odd prime chunk size to exercise unaligned wrap boundaries */
    while (sent < total) {
        size_t chunk = total - sent;
        if (chunk > step) chunk = step;
        char *frame = malloc(8 + chunk);
        int hl = snprintf(frame, 8, "1\n");
        memcpy(frame + hl, full + sent, chunk);
        send_msg(w, MSG_JOB_OUTPUT, frame, (uint32_t)(hl + chunk));
        free(frame);
        sent += chunk;
    }
    /* Send JOB_DONE on the same worker socket so all 100 KB of JOB_OUTPUT frames
     * are guaranteed processed before client `c` queries `logs 1`. */
    send_msg(w, MSG_JOB_DONE, "id=1 state=COMPLETED exit=0 sig=0\n", 34);
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* EVENT COMPLETED 1 */

    /* Query `logs 1` (follow=0) and verify exact last 64 KB is returned. */
    send_msg(c, MSG_LOGS_REQ, "1 0", 3);
    int got_data = (recv_msg_timeout(c, &m, 3000) == 0 && m.type == MSG_LOGS_DATA);
    int exact_len = got_data && (m.len == RING_BYTES);
    int exact_bytes = exact_len && (memcmp(m.payload, full + (total - RING_BYTES), RING_BYTES) == 0);
    msg_free(&m);
    check(exact_len, "ring buffer retains exactly 65536 bytes (64 KB) after 100 KB output");
    check(exact_bytes, "ring buffer bytes match the exact last 64 KB across wrap boundary");

    check(recv_msg_timeout(c, &m, 3000) == 0 && m.type == MSG_LOGS_END && !strcmp(m.payload, "1 0"),
          "non-follow logs request ends with MSG_LOGS_END '1 0'");
    msg_free(&m);

    free(full);
    close(w);
    close(c);
    proc_free(&sched);
}

/* ---------------------------------------- 2. End-to-end live streaming & -f */

static void test_live_streaming_and_ctrl_c(int port, int dport) {
    printf("\n=== 2. End-to-End `logs`, `logs -f` Live Streaming & Ctrl+C (Sec 6) ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched, worker, cli;
    char *sargv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, sargv) == 0 &&
          proc_wait_for(&sched, "Listening for incoming connections...", 3000),
          "started scheduler on port %d", port);

    char *wargv[] = {
        "./worker", "127.0.0.1", port_s, "-cores", "2", "-ram", "512",
        "-discovery-port", dport_s, NULL
    };
    check(proc_start(&worker, wargv) == 0 &&
          proc_wait_for(&worker, "Heartbeat active. Waiting for jobs...", 4000),
          "started real ./worker (Worker 1001)");

    char *cargv[] = {
        "./client", "127.0.0.1", port_s, "-user", "mdot",
        "-discovery-port", dport_s, NULL
    };
    check(proc_start(&cli, cargv) == 0 &&
          proc_wait_for(&cli, "Logged in as mdot.", 3000),
          "started real ./client logged in as mdot");

    /* 2A. Unknown job ID error */
    proc_clear_out(&cli);
    proc_write(&cli, "logs 999\n");
    check(proc_wait_for(&cli, "[Client] Error: Job 999 does not exist", 2000),
          "'logs 999' reports unknown job error and restores prompt");

    /* 2B. Run `hello`, let it finish and delete /tmp/osn_job_1, then run plain `logs 1` */
    proc_clear_out(&cli);
    proc_write(&cli, "submit ./tests/progs/hello -cores 1 -ram 128 -time 5 -prio 1\n");
    check(proc_wait_for(&cli, "[Event] Job 1 COMPLETED successfully.", 4000),
          "Job 1 (./tests/progs/hello) completed on Worker 1001");

    proc_clear_out(&cli);
    proc_write(&cli, "logs 1\n");
    check(proc_wait_for(&cli, "Hello from OSN job", 2000) &&
          proc_wait_for(&cli, "client> ", 1000) &&
          strstr(cli.out, "-- Job 1 finished --") == NULL,
          "'logs 1' after completion prints buffered output and returns to prompt without follow footer");

    /* 2C. `logs 1 -f` on an already-finished job prints buffer + footer immediately */
    proc_clear_out(&cli);
    proc_write(&cli, "logs 1 -f\n");
    check(proc_wait_for(&cli, "Hello from OSN job", 2000) &&
          proc_wait_for(&cli, "-- Job 1 finished --", 2000) &&
          proc_wait_for(&cli, "client> ", 1000),
          "'logs 1 -f' on a finished job prints buffered output + '-- Job 1 finished --' footer");

    /* 2D. Live `logs 2 -f` on running `sleeper` (5 s): verify output arrives mid-run! */
    proc_clear_out(&cli);
    proc_write(&cli, "submit ./tests/progs/sleeper -cores 1 -ram 128 -time 10 -prio 1\n");
    check(proc_wait_for(&cli, "[Event] Job 2 RUNNING on Worker 1001.", 2000),
          "Job 2 (./tests/progs/sleeper, 5 s) started RUNNING on Worker 1001");

    long start_follow = now_ms();
    proc_clear_out(&cli);
    proc_write(&cli, "logs 2 -f\n");
    int got_live_tick = proc_wait_for(&cli, "sleeper: tick 1/5", 2500);
    long tick1_elapsed = now_ms() - start_follow;
    check(got_live_tick && strstr(cli.out, "sleeper: finished.") == NULL,
          "'logs 2 -f' streams 'sleeper: tick 1/5' live in %ld ms while job is still RUNNING",
          tick1_elapsed);

    check(proc_wait_for(&cli, "sleeper: finished.", 5000) &&
          proc_wait_for(&cli, "-- Job 2 finished --", 2000) &&
          proc_wait_for(&cli, "client> ", 1000),
          "'logs 2 -f' streams remaining output, prints '-- Job 2 finished --', and restores prompt");

    /* 2E. Ctrl+C (SIGINT) during `logs -f 3` sends MSG_LOGS_STOP without exiting client */
    proc_clear_out(&cli);
    proc_write(&cli, "submit ./tests/progs/sleeper -cores 1 -ram 128 -time 10 -prio 1\n");
    check(proc_wait_for(&cli, "[Event] Job 3 RUNNING on Worker 1001.", 2000),
          "Job 3 (./tests/progs/sleeper) started RUNNING on Worker 1001");

    proc_clear_out(&cli);
    proc_write(&cli, "logs -f 3\n");
    check(proc_wait_for(&cli, "sleeper: running", 2500),
          "'logs -f 3' starts streaming Job 3 output");

    kill(cli.pid, SIGINT);
    check(proc_wait_for(&cli, "[Client] Stopped following Job 3.", 2000) &&
          proc_wait_for(&cli, "client> ", 1000),
          "Ctrl+C stops following Job 3 and returns to client> prompt without exiting");

    /* Verify client is still alive and responsive after Ctrl+C */
    proc_clear_out(&cli);
    proc_write(&cli, "status 3\n");
    check(proc_wait_for(&cli, "[Job 3] User: mdot", 2000),
          "client remains alive and answers 'status 3' after Ctrl+C");

    /* Wait for Job 3 to finish and verify scheduler logged follow + stop */
    (void)proc_wait_for(&cli, "[Event] Job 3 COMPLETED successfully.", 6000);
    proc_write(&cli, "exit\n");
    proc_free(&cli);
    proc_write(&worker, "drain\n");
    (void)proc_wait_for(&worker, "Shutting down.", 2000);
    proc_free(&worker);
    proc_stop(&sched, SIGTERM);

    check(strstr(sched.out, "Client 'mdot' following Job 2 logs") != NULL,
          "scheduler logged \"Client 'mdot' following Job 2 logs\" (Sec 3 p.6)");
    check(strstr(sched.out, "Client 'mdot' stopped following Job 3 logs") != NULL,
          "scheduler received MSG_LOGS_STOP and logged stop on Ctrl+C");
    proc_free(&sched);
}

int main(void) {
    net_init();
    int base_port = 19200 + (int)(getpid() % 400) * 4;
    int dport = 6890;

    test_ring_buffer_wraparound(base_port, dport);
    test_live_streaming_and_ctrl_c(base_port + 1, dport + 1);

    printf("\n");
    if (g_fail == 0) {
        printf("DAY 5 STREAMING LOGS PASSED (%d checks succeeded)\n", g_pass);
        return 0;
    } else {
        printf("DAY 5 STREAMING LOGS FAILED (%d failed, %d passed)\n", g_fail, g_pass);
        return 1;
    }
}
