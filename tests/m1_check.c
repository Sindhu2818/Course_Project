/* Milestone 1 end-to-end integration check in C (Sections 2, 3, 4A-B, 5A-B, 7).
 *
 * Spawns the real ./scheduler, ./worker, and ./client binaries (plus protocol
 * peers where needed) using fork/execvp/pipe/poll and verifies the spec's
 * example sessions, capacity clamping, UDP discovery + fallback, login and
 * same-name 'kg' sessions, nodes/submit/status, live job execution, 3 s
 * wall-clock timeout on infinite_loop, FIFO vs PRIORITY scheduling, and the
 * 1024 bounded queue (QUEUE_FULL).
 *
 * Build and run:
 *   make m1_check && ./m1_check
 */
#define _XOPEN_SOURCE 700
#define _DEFAULT_SOURCE
#include "discovery.h"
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
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define OUT_CAP (256 * 1024)

typedef struct {
    pid_t  pid;
    int    in_fd;       /* write to child stdin (-1 if closed) */
    int    out_fd;      /* read from child stdout+stderr (-1 if closed) */
    char  *out;         /* accumulated output buffer (NUL-terminated) */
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
    if (cond) {
        printf("  ok    ");
        g_pass++;
    } else {
        printf("  FAIL  ");
        g_fail++;
    }
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    printf("\n");
    fflush(stdout);
}

/* Write all bytes to a pipe/file descriptor (send() only works on sockets). */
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

/* Bounded-wait recv_msg so a test failure never hangs forever. */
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

/* Spawn a child process with pipes for stdin and combined stdout+stderr. */
static int proc_start(proc_t *p, char *const argv[]) {
    memset(p, 0, sizeof *p);
    p->pid = -1;
    p->in_fd = -1;
    p->out_fd = -1;

    int in_pipe[2] = {-1, -1};
    int out_pipe[2] = {-1, -1};
    if (pipe(in_pipe) < 0) return -1;
    if (pipe(out_pipe) < 0) {
        close(in_pipe[0]);
        close(in_pipe[1]);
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

/* Read available bytes from p->out_fd for up to timeout_ms, stopping early if
 * needle (when non-NULL) appears in p->out. Returns 1 if needle found, 0 otherwise. */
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

/* Run a short-lived command to completion and return its waitpid status. */
static int run_exit_code(char *const argv[]) {
    proc_t p;
    if (proc_start(&p, argv) < 0) return -1;
    close(p.in_fd);
    p.in_fd = -1;
    int st = proc_stop(&p, 0);
    proc_free(&p);
    return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
}

/* Check `[HH:MM:SS] [TAG]` timestamp prefix on a log buffer. */
static int has_valid_timestamp_tag(const char *log, const char *tag) {
    if (!log) return 0;
    const char *p = log;
    while (*p) {
        if (p[0] == '[' &&
            p[1] >= '0' && p[1] <= '2' &&
            p[2] >= '0' && p[2] <= '9' &&
            p[3] == ':' &&
            p[4] >= '0' && p[4] <= '5' &&
            p[5] >= '0' && p[5] <= '9' &&
            p[6] == ':' &&
            p[7] >= '0' && p[7] <= '5' &&
            p[8] >= '0' && p[8] <= '9' &&
            p[9] == ']' && p[10] == ' ' && p[11] == '[') {
            size_t tlen = strlen(tag);
            if (!strncmp(p + 12, tag, tlen) && p[12 + tlen] == ']') return 1;
        }
        const char *nl = strchr(p, '\n');
        if (!nl) break;
        p = nl + 1;
    }
    return 0;
}

/* ------------------------------------------------------------------ Sec 1 */

static void test_binaries_and_cli(void) {
    printf("=== 1. Executables & CLI argument validation (Sec 2A, 2B, 3) ===\n");
    const char *bins[] = {
        "./scheduler", "./worker", "./client",
        "./tests/progs/hello", "./tests/progs/infinite_loop", "./tests/progs/sleeper",
        "./tests/progs/mem_leak", "./tests/progs/segfault", "./tests/progs/fpe",
        "./tests/progs/writes_home", "./tests/progs/checkpoint_counter"
    };
    for (size_t i = 0; i < sizeof bins / sizeof bins[0]; i++) {
        check(access(bins[i], X_OK) == 0, "executable exists: %s", bins[i]);
    }

    char *bad_sched1[] = { "./scheduler", "0", "FIFO", NULL };
    char *bad_sched2[] = { "./scheduler", "18740", "ROUNDROBIN", NULL };
    char *bad_worker[] = { "./worker", "-cores", "2", NULL };
    char *bad_client[] = { "./client", "127.0.0.1", NULL };
    check(run_exit_code(bad_sched1) != 0, "scheduler rejects invalid port 0");
    check(run_exit_code(bad_sched2) != 0, "scheduler rejects unknown algorithm ROUNDROBIN");
    check(run_exit_code(bad_worker) != 0, "worker rejects missing -ram flag");
    check(run_exit_code(bad_client) != 0, "client rejects fallback IP without port");
}

/* ------------------------------------------------------------------ Sec 2 */

static void test_discovery_clamping_and_fallback(int port, int dport, int dead_dport) {
    printf("\n=== 2. Startup, capacity clamping, UDP discovery & fallback (Sec 2A-C, 7) ===\n");
    char port_s[16], dport_s[16], dead_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);
    snprintf(dead_s, sizeof dead_s, "%d", dead_dport);

    proc_t sched;
    char *sargv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, sargv) == 0, "started scheduler on port %d (discovery %d)", port, dport);
    check(proc_wait_for(&sched, "Listening for incoming connections...", 3000),
          "scheduler ready and listening for connections");
    check(has_valid_timestamp_tag(sched.out, "SCHEDULER"),
          "scheduler logs use [HH:MM:SS] [SCHEDULER] format (Sec 7)");
    check(strstr(sched.out, "Algorithm: PRIORITY") != NULL,
          "scheduler logs algorithm PRIORITY (Sec 2A)");

    char expect_disc[128];
    snprintf(expect_disc, sizeof expect_disc, "Discovery responder listening on UDP port %d.", dport);
    check(strstr(sched.out, expect_disc) != NULL, "scheduler logs UDP discovery responder port");

    /* Worker 1: huge -cores and -ram to trigger clamping, discovers scheduler via UDP */
    proc_t w1;
    char *w1argv[] = {
        "./worker", "-cores", "9999", "-ram", "999999999", "-gpu", "1",
        "-discovery-port", dport_s, NULL
    };
    check(proc_start(&w1, w1argv) == 0, "started worker with oversized -cores/-ram for clamping check");
    check(proc_wait_for(&w1, "Heartbeat active. Waiting for jobs...", 4000),
          "worker 1001 discovers scheduler over UDP, registers, and activates heartbeat");
    check(has_valid_timestamp_tag(w1.out, "WORKER") && has_valid_timestamp_tag(w1.out, "WORKER 1001"),
          "worker logs transition from [WORKER] to [WORKER 1001] after registration (Sec 2B, 7)");
    check(strstr(w1.out, "WARNING: -cores 9999 exceeds") != NULL,
          "worker clamps -cores above physical core count with warning (Sec 2B)");
    check(strstr(w1.out, "WARNING: -ram 999999999 MB exceeds") != NULL,
          "worker clamps -ram above physical RAM with warning (Sec 2B)");
    check(strstr(w1.out, "1 GPU.") != NULL,
          "worker does not clamp -gpu counter (Sec 2B)");
    check(strstr(w1.out, "Scheduler found at ") != NULL,
          "worker logs UDP discovery success (Sec 2C, 7)");

    proc_write(&w1, "drain\n");
    (void)proc_wait_for(&w1, "Shutting down.", 2000);
    proc_stop(&w1, 0);
    check(strstr(w1.out, "Shutting down.") != NULL, "worker exits cleanly on drain command");
    proc_free(&w1);

    /* Worker 2: unanswered UDP discovery port -> 3 retries (6 s) -> fallback address */
    proc_t w2;
    char *w2argv[] = {
        "./worker", "127.0.0.1", port_s, "-cores", "1", "-ram", "256",
        "-discovery-port", dead_s, NULL
    };
    check(proc_start(&w2, w2argv) == 0, "started worker with unanswered UDP port %d and fallback 127.0.0.1:%d",
          dead_dport, port);
    check(proc_wait_for(&w2, "Heartbeat active. Waiting for jobs...", 9000),
          "worker falls back to command-line address after 3 discovery retries and registers");
    char expect_fb[128];
    snprintf(expect_fb, sizeof expect_fb, "No discovery reply, using fallback 127.0.0.1:%d.", port);
    check(strstr(w2.out, expect_fb) != NULL,
          "worker logs exact fallback message: '%s' (Sec 2B, 2C)", expect_fb);

    proc_write(&w2, "drain\n");
    (void)proc_wait_for(&w2, "Shutting down.", 2000);
    proc_stop(&w2, 0);
    proc_free(&w2);

    proc_stop(&sched, SIGTERM);
    check(strstr(sched.out, "answered (TCP port") != NULL,
          "scheduler logged answering UDP discovery request");
    check(strstr(sched.out, "Worker 1001 connected.") != NULL,
          "scheduler logged Worker 1001 registration");
    check(strstr(sched.out, "Shutting down.") != NULL,
          "scheduler shuts down cleanly on SIGTERM");
    proc_free(&sched);
}

/* ------------------------------------------------------------------ Sec 3 */

static void test_client_session_and_same_name_logins(int port, int dport) {
    printf("\n=== 3. Spec Sec 3 Example Session: login, same-name 'kg', nodes, submit, status ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched;
    char *sargv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, sargv) == 0 &&
          proc_wait_for(&sched, "Listening for incoming connections...", 3000),
          "fresh scheduler started on port %d", port);

    /* Register Worker 1001 (4 cores, 2048 MB, 1 GPU) and Worker 1002 (8 cores, 8192 MB, 0 GPU)
     * matching the exact Cluster Status table on page 7 of the spec. */
    int w1 = tcp_connect("127.0.0.1", port);
    int w2 = tcp_connect("127.0.0.1", port);
    msg_t m;
    check(w1 >= 0 && send_msg(w1, MSG_REGISTER_WORKER, "cores=4 ram=2048 gpu=1", 22) == 0 &&
          recv_msg_timeout(w1, &m, 3000) == 0 && m.type == MSG_REGISTER_OK && !strcmp(m.payload, "1001"),
          "registered Worker 1001 (4 cores, 2048MB RAM, 1 GPU)");
    msg_free(&m);
    check(w2 >= 0 && send_msg(w2, MSG_REGISTER_WORKER, "cores=8 ram=8192 gpu=0", 22) == 0 &&
          recv_msg_timeout(w2, &m, 3000) == 0 && m.type == MSG_REGISTER_OK && !strcmp(m.payload, "1002"),
          "registered Worker 1002 (8 cores, 8192MB RAM, 0 GPU)");
    msg_free(&m);

    /* Keep mock workers heartbeating so §4C liveness checks keep them ALIVE. */
    (void)send_msg(w1, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);
    (void)send_msg(w2, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);

    /* Two concurrent clients both logging in as 'kg' (Sec 3: neither is rejected or dropped). */
    proc_t kg1, kg2;
    char *kg_argv[] = { "./client", "127.0.0.1", port_s, "-user", "kg", "-discovery-port", dport_s, NULL };
    check(proc_start(&kg1, kg_argv) == 0 && proc_start(&kg2, kg_argv) == 0 &&
          proc_wait_for(&kg1, "Logged in as kg.", 3000) &&
          proc_wait_for(&kg2, "Logged in as kg.", 3000),
          "two concurrent './client -user kg' sessions both log in (Sec 3)");
    proc_write(&kg1, "nodes\n");
    proc_write(&kg2, "nodes\n");
    check(proc_wait_for(&kg1, "--- Cluster Status ---", 2000) &&
          proc_wait_for(&kg2, "--- Cluster Status ---", 2000),
          "both 'kg' client sessions remain active and answer commands");
    proc_write(&kg1, "exit\n");
    proc_write(&kg2, "exit\n");
    proc_free(&kg1);
    proc_free(&kg2);

    (void)send_msg(w1, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);
    (void)send_msg(w2, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);

    /* Interactive client login over UDP discovery (no fallback IP/port given) as 'lordz'. */
    proc_t cli;
    char *cargv[] = { "./client", "-discovery-port", dport_s, NULL };
    check(proc_start(&cli, cargv) == 0 && proc_wait_for(&cli, "Username: ", 3000),
          "client discovers scheduler via UDP and prompts 'Username: '");

    proc_write(&cli, "bad name!\n");
    check(proc_wait_for(&cli, "Invalid username", 2000),
          "client rejects invalid username 'bad name!' and re-prompts");

    proc_write(&cli, "lordz\n");
    check(proc_wait_for(&cli, "Logged in as lordz.", 2000) &&
          proc_wait_for(&cli, "client> ", 1000),
          "client accepts 'lordz' and displays 'client> ' prompt");

    (void)send_msg(w1, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);
    (void)send_msg(w2, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);

    /* Section 3 Example Session: nodes */
    proc_write(&cli, "nodes\n");
    check(proc_wait_for(&cli, "8192 / 8192", 2000) &&
          strstr(cli.out, "1001") != NULL && strstr(cli.out, "4 / 4") != NULL &&
          strstr(cli.out, "2048 / 2048") != NULL && strstr(cli.out, "1 / 1") != NULL &&
          strstr(cli.out, "1002") != NULL && strstr(cli.out, "8 / 8") != NULL,
          "client 'nodes' table shows Workers 1001 and 1002 in spec layout");

    /* Invalid PATH command rejected at submit time */
    proc_write(&cli, "submit nosuchcmd_m1_xyz -cores 1 -ram 100 -time 5 -prio 2\n");
    check(proc_wait_for(&cli, "not found in PATH", 2000),
          "submit of nonexistent bare command is rejected at submit time");

    (void)send_msg(w1, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);
    (void)send_msg(w2, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);

    /* Section 3 Example Session: submit & status */
    proc_write(&cli, "submit ./tests/progs/hello -cores 2 -ram 1024 -time 10 -prio 1\n");
    check(proc_wait_for(&cli, "[Client] Job ID assigned: 1", 2000) &&
          proc_wait_for(&cli, "[Event] Job 1 RUNNING on Worker 1001.", 2000),
          "Job 1 submitted, assigned ID 1, and starts on Worker 1001");
    check(recv_msg_timeout(w1, &m, 3000) == 0 && m.type == MSG_ASSIGN_JOB,
          "Worker 1001 receives MSG_ASSIGN_JOB frame with binary payload");
    msg_free(&m);

    proc_write(&cli, "status 1\n");
    check(proc_wait_for(&cli, "[Job 1] Assigned to: Worker 1001", 2000) &&
          strstr(cli.out, "[Job 1] Status: RUNNING") != NULL &&
          strstr(cli.out, "[Job 1] User: lordz") != NULL,
          "client 'status 1' shows Status: RUNNING, User: lordz, Assigned to: Worker 1001");

    proc_write(&cli, "exit\n");
    proc_free(&cli);
    close(w1);
    close(w2);
    proc_free(&sched);
}

/* ------------------------------------------------------------------ Sec 4 */

static void test_live_worker_execution_and_timeout(int port, int dport) {
    printf("\n=== 4. Live Worker Job Execution & Wall-Clock Timeout (Sec 5A, 5B, 3, 7) ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched, worker, cli;
    char *sargv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, sargv) == 0 &&
          proc_wait_for(&sched, "Listening for incoming connections...", 3000),
          "started scheduler for live worker execution test");

    char *wargv[] = {
        "./worker", "127.0.0.1", port_s, "-cores", "2", "-ram", "512", "-gpu", "0",
        "-discovery-port", dport_s, NULL
    };
    check(proc_start(&worker, wargv) == 0 &&
          proc_wait_for(&worker, "Heartbeat active. Waiting for jobs...", 4000),
          "started real ./worker (registered as Worker 1001)");

    char *cargv[] = {
        "./client", "127.0.0.1", port_s, "-user", "lordz",
        "-discovery-port", dport_s, NULL
    };
    check(proc_start(&cli, cargv) == 0 &&
          proc_wait_for(&cli, "Logged in as lordz.", 3000),
          "started real ./client logged in as lordz");

    /* 1. Transferred binary job: ./tests/progs/hello */
    proc_write(&cli, "submit ./tests/progs/hello -cores 1 -ram 128 -time 5 -prio 1\n");
    check(proc_wait_for(&cli, "[Client] Job ID assigned: 1", 2000) &&
          proc_wait_for(&cli, "[Event] Job 1 RUNNING on Worker 1001.", 2000) &&
          proc_wait_for(&cli, "[Event] Job 1 COMPLETED successfully.", 4000),
          "Job 1 (./tests/progs/hello) runs on real worker and reports COMPLETED event");
    struct stat st;
    check(stat("/tmp/osn_job_1", &st) != 0 && errno == ENOENT,
          "worker removes /tmp/osn_job_1 after final report (Sec 5A)");

    /* 2. Bare PATH command job: ls */
    proc_write(&cli, "submit ls -cores 1 -ram 128 -time 5 -prio 2\n");
    check(proc_wait_for(&cli, "[Client] Job ID assigned: 2", 2000) &&
          proc_wait_for(&cli, "[Event] Job 2 COMPLETED successfully.", 4000),
          "Job 2 (bare PATH command 'ls') runs on real worker and completes");

    /* 3. Spec Section 5A Example Session (page 11): infinite_loop -time 3 */
    proc_write(&cli, "submit ./tests/progs/infinite_loop -cores 1 -ram 100 -time 3 -prio 2\n");
    check(proc_wait_for(&cli, "[Client] Job ID assigned: 3", 2000) &&
          proc_wait_for(&cli, "[Event] Job 3 RUNNING on Worker 1001.", 2000),
          "Job 3 (./tests/progs/infinite_loop -time 3) starts on Worker 1001");
    check(proc_wait_for(&cli, "[Event] Job 3 FAILED. Reason: Wall-clock timeout exceeded (3s limit).", 6000),
          "idle client receives '[Event] Job 3 FAILED. Reason: Wall-clock timeout exceeded (3s limit).' (Sec 5A)");

    proc_write(&cli, "status 3\n");
    check(proc_wait_for(&cli, "[Job 3] Reason: Wall-clock timeout exceeded (3s limit)", 2000) &&
          strstr(cli.out, "[Job 3] Status: FAILED") != NULL &&
          strstr(cli.out, "[Job 3] Assigned to: Worker 1001") != NULL,
          "client 'status 3' shows Status: FAILED, Worker 1001, and timeout reason");
    check(stat("/tmp/osn_job_3", &st) != 0 && errno == ENOENT,
          "worker removes /tmp/osn_job_3 after timeout kill and report");

    proc_write(&cli, "exit\n");
    proc_free(&cli);
    proc_write(&worker, "drain\n");
    (void)proc_wait_for(&worker, "Shutting down.", 2000);
    proc_free(&worker);
    proc_stop(&sched, SIGTERM);
    check(strstr(sched.out, "Job 1 RUNNING -> COMPLETED") != NULL &&
          strstr(sched.out, "Job 3 RUNNING -> FAILED (Worker 1001, Reason: Wall-clock timeout exceeded (3s limit))") != NULL,
          "scheduler logged all job state changes and decisions via log_line (Sec 7)");
    proc_free(&sched);
}

/* ------------------------------------------------------------------ Sec 5 */

static void test_scheduling_and_bounded_queue(int port_prio, int port_fifo, int dport) {
    printf("\n=== 5. Scheduling (FIFO vs PRIORITY) & 1024 Bounded Queue (Sec 4A, 4B) ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port_prio);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    /* 5A. PRIORITY order + 1024 bounded queue + non-blocking status under stalled peer */
    proc_t sched;
    char *sargv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, sargv) == 0 &&
          proc_wait_for(&sched, "Listening for incoming connections...", 3000),
          "started PRIORITY scheduler on port %d", port_prio);

    int c = tcp_connect("127.0.0.1", port_prio);
    msg_t m;
    check(c >= 0 && send_msg(c, MSG_HELLO_CLIENT, "lordz", 5) == 0 &&
          recv_msg_timeout(c, &m, 3000) == 0 && m.type == MSG_HELLO_OK,
          "connected protocol client 'lordz'");
    msg_free(&m);

    int w = tcp_connect("127.0.0.1", port_prio);
    check(w >= 0 && send_msg(w, MSG_REGISTER_WORKER, "cores=1 ram=1000 gpu=0", 22) == 0 &&
          recv_msg_timeout(w, &m, 3000) == 0 && m.type == MSG_REGISTER_OK,
          "registered 1-core Worker 1001");
    msg_free(&m);
    (void)send_msg(w, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);

    /* Occupy Worker 1001 with Job 1, then queue prio 3 (Job 2), GPU job (Job 3), prio 1 (Job 4) */
    send_msg(c, MSG_SUBMIT, "cores=1 ram=100 time=5 prio=3\nls", 32);
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* SUBMIT_OK 1 */
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* EVENT RUNNING 1 */
    recv_msg_timeout(w, &m, 3000); msg_free(&m); /* ASSIGN_JOB 1 */

    send_msg(c, MSG_SUBMIT, "cores=1 ram=100 time=5 prio=3\nls", 32);
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* SUBMIT_OK 2 */
    send_msg(c, MSG_SUBMIT, "cores=1 ram=100 time=5 prio=1 gpu=1\nls", 38);
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* SUBMIT_OK 3 (needs GPU, fits nowhere) */
    send_msg(c, MSG_SUBMIT, "cores=1 ram=100 time=5 prio=1\nls", 32);
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* SUBMIT_OK 4 */

    /* Finish Job 1 -> under PRIORITY, Job 3 (needs GPU) is skipped and Job 4 (prio 1) runs before Job 2 (prio 3) */
    send_msg(w, MSG_JOB_DONE, "id=1 state=COMPLETED exit=0 sig=0\n", 34);
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* EVENT COMPLETED 1 */
    check(recv_msg_timeout(c, &m, 3000) == 0 && m.type == MSG_EVENT &&
          !strcmp(m.payload, "Job 4 RUNNING on Worker 1001."),
          "PRIORITY skips unmatchable GPU job and starts prio-1 Job 4 ahead of prio-3 Job 2");
    msg_free(&m);
    recv_msg_timeout(w, &m, 3000); msg_free(&m); /* ASSIGN_JOB 4 */

    /* Bounded queue of 1024: Job 4 stays RUNNING on Worker 1001 (heartbeating)
     * and 2 jobs (Jobs 2 and 3) are QUEUED. Pipeline 1022 more 64-core jobs via
     * a dedicated filler client so total queued hits 1024 in milliseconds. */
    (void)send_msg(w, MSG_HEARTBEAT, "cpu=0 jobs=1\n", 13);

    int filler = tcp_connect("127.0.0.1", port_prio);
    send_msg(filler, MSG_HELLO_CLIENT, "filler", 6);
    recv_msg_timeout(filler, &m, 3000); msg_free(&m);

    const char *big_sub = "cores=64 ram=100 time=5 prio=3\nls";
    uint32_t big_len = (uint32_t)strlen(big_sub);
    int all_ok = 1;
    int rem = 1022;
    while (rem > 0 && all_ok) {
        int batch = rem > 64 ? 64 : rem;
        for (int i = 0; i < batch; i++) {
            if (send_msg(filler, MSG_SUBMIT, big_sub, big_len) < 0) { all_ok = 0; break; }
        }
        for (int i = 0; i < batch && all_ok; i++) {
            if (recv_msg_timeout(filler, &m, 3000) < 0 || m.type != MSG_SUBMIT_OK) all_ok = 0;
            msg_free(&m);
        }
        (void)proc_wait_for(&sched, NULL, 0);   /* drain scheduler log pipe so 64 KB pipe buffer never blocks */
        (void)send_msg(w, MSG_HEARTBEAT, "cpu=0 jobs=1\n", 13);
        rem -= batch;
    }
    check(all_ok, "scheduler accepts up to 1024 queued jobs");

    send_msg(filler, MSG_SUBMIT, big_sub, big_len);
    check(recv_msg_timeout(filler, &m, 3000) == 0 && m.type == MSG_SUBMIT_REJECT &&
          !strcmp(m.payload, "QUEUE_FULL"),
          "1025th queued job is rejected immediately with QUEUE_FULL (Sec 4A)");
    msg_free(&m);

    /* Non-blocking check: open a peer that sends only 2 bytes of a 6-byte frame header and stalls */
    int stall = tcp_connect("127.0.0.1", port_prio);
    (void)send_all(stall, "\x00\x00", 2);
    long t0 = now_ms();
    send_msg(c, MSG_NODES_REQ, "", 0);
    int got_nodes = (recv_msg_timeout(c, &m, 3000) == 0 && m.type == MSG_NODES_RESP);
    msg_free(&m);
    send_msg(c, MSG_STATUS_REQ, "2", 1);
    int got_status = (recv_msg_timeout(c, &m, 3000) == 0 && m.type == MSG_STATUS_RESP);
    msg_free(&m);
    long elapsed = now_ms() - t0;
    check(got_nodes && got_status && elapsed < 200,
          "status and nodes respond in %ld ms with full 1024 queue and stalled peer (Sec 4A)", elapsed);

    close(stall);
    close(filler);
    close(w);
    close(c);
    proc_free(&sched);

    /* 5B. FIFO head-of-line blocking */
    snprintf(port_s, sizeof port_s, "%d", port_fifo);
    char *fargv[] = { "./scheduler", port_s, "FIFO", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, fargv) == 0 &&
          proc_wait_for(&sched, "Listening for incoming connections...", 3000),
          "started FIFO scheduler on port %d", port_fifo);

    c = tcp_connect("127.0.0.1", port_fifo);
    send_msg(c, MSG_HELLO_CLIENT, "lordz", 5);
    recv_msg_timeout(c, &m, 3000); msg_free(&m);

    w = tcp_connect("127.0.0.1", port_fifo);
    send_msg(w, MSG_REGISTER_WORKER, "cores=2 ram=1000 gpu=0", 22);
    recv_msg_timeout(w, &m, 3000); msg_free(&m);
    (void)send_msg(w, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);

    /* Submit Job 1 (needs 4 cores -> cannot fit on 2-core worker) then Job 2 (needs 1 core -> could fit) */
    send_msg(c, MSG_SUBMIT, "cores=4 ram=100 time=5 prio=3\nls", 32);
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* SUBMIT_OK 1 */
    send_msg(c, MSG_SUBMIT, "cores=1 ram=100 time=5 prio=1\nls", 32);
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* SUBMIT_OK 2 */

    send_msg(c, MSG_STATUS_REQ, "2", 1);
    check(recv_msg_timeout(c, &m, 3000) == 0 && m.type == MSG_STATUS_RESP &&
          strstr(m.payload, "Status: QUEUED") != NULL,
          "FIFO head-of-line blocking: 1-core Job 2 waits behind unmatchable 4-core Job 1 (Sec 4B)");
    msg_free(&m);

    close(w);
    close(c);
    proc_free(&sched);
}

int main(void) {
    net_init();
    int base_port = 18800 + (int)(getpid() % 500) * 6;
    int dport = 6890;
    int dead_dport = base_port + 5;

    test_binaries_and_cli();
    test_discovery_clamping_and_fallback(base_port, dport, dead_dport);
    test_client_session_and_same_name_logins(base_port + 1, dport);
    test_live_worker_execution_and_timeout(base_port + 2, dport);
    test_scheduling_and_bounded_queue(base_port + 3, base_port + 4, dport);

    printf("\n");
    if (g_fail == 0) {
        printf("M1 CHECK PASSED (%d checks succeeded)\n", g_pass);
        return 0;
    } else {
        printf("M1 CHECK FAILED (%d failed, %d passed)\n", g_fail, g_pass);
        return 1;
    }
}
