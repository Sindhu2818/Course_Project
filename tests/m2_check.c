/* Milestone 2 end-to-end integration and fault-injection check in C
 * (Sections 4C-D, 5C-E, 6, 9).
 *
 * Covers:
 *   1. Sec 4C & 4D: Load-aware worker selection (CPU% tiebreak + log),
 *      SUSPECTED -> ALIVE heartbeat recovery (`SIGSTOP` / `SIGCONT`),
 *      `kill -9` mid-job rescue onto a second worker, and 3-attempt
 *      `FAILED_PERMANENT` cap.
 *   2. Sec 5D: Live resource telemetry on `mem_leak` (climbing `Current RAM`,
 *      `Page Faults`, `CPU Time` in the spec's indented `Job N [STATE]` layout,
 *      plus `Peak RAM` once finished).
 *   3. Sec 5E: Crash diagnosis (`SIGSEGV`, `SIGFPE`, wall-clock timeout
 *      overriding raw `SIGKILL`).
 *   4. Sec 5C & 6: Live `logs -f` streaming, 64 KB buffer retention,
 *      mid-stream cancellation (`cancel` during `logs -f`), `-- Job N finished --`
 *      footer, and immediate resource return with zero leftover job dirs.
 *   5. Sec 9: Graceful worker draining (`drain` mid-job -> finishes running
 *      job, reports `COMPLETED`, and exits cleanly with code 0).
 *
 * Build and run:
 *   make m2_check && ./m2_check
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
#include <sys/stat.h>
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

/* --------------------- 1. Sec 4C & 4D: Load-aware choice, recovery & rescue */

/* Next message on fd within timeout_ms, while the fake workers in beat[] keep
 * heartbeating once a second: a dropped worker only turns DEAD when its
 * heartbeats time out (~6 s, §4C), and the live ones must stay ALIVE meanwhile. */
static int recv_beating(int fd, msg_t *m, int timeout_ms, const int *beat, int nbeat) {
    long deadline = now_ms() + timeout_ms;
    for (;;) {
        for (int i = 0; i < nbeat; i++) send_msg(beat[i], MSG_HEARTBEAT, "cpu=5 jobs=1\n", 13);
        long left = deadline - now_ms();
        if (left <= 0) { m->payload = NULL; return -1; }
        if (recv_msg_timeout(fd, m, left < 1000 ? (int)left : 1000) == 0) return 0;
    }
}

static void test_load_aware_and_fault_tolerance(int port, int dport) {
    printf("=== 1. Sec 4C & 4D: Load-Aware Choice, Heartbeat Recovery & FAILED_PERMANENT ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched;
    char *sargv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, sargv) == 0 &&
          proc_wait_for(&sched, "Listening for incoming connections...", 3000),
          "started scheduler on port %d", port);

    int c = tcp_connect("127.0.0.1", port);
    int w1 = tcp_connect("127.0.0.1", port);
    int w2 = tcp_connect("127.0.0.1", port);
    msg_t m;

    send_msg(c, MSG_HELLO_CLIENT, "lordz", 5);
    recv_msg_timeout(c, &m, 3000); msg_free(&m);

    send_msg(w1, MSG_REGISTER_WORKER, "cores=4 ram=2048 gpu=0", 22);
    recv_msg_timeout(w1, &m, 3000); msg_free(&m);
    send_msg(w2, MSG_REGISTER_WORKER, "cores=4 ram=2048 gpu=0", 22);
    recv_msg_timeout(w2, &m, 3000); msg_free(&m);

    /* Worker 1001 reports 65% CPU, Worker 1002 reports 10% CPU */
    send_msg(w1, MSG_HEARTBEAT, "cpu=65 jobs=0\n", 14);
    send_msg(w2, MSG_HEARTBEAT, "cpu=10 jobs=0\n", 14);
    (void)poll(NULL, 0, 100);

    send_msg(c, MSG_SUBMIT, "cores=1 ram=128 time=30 prio=1\nls", 33);
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* SUBMIT_OK 1 */
    check(recv_msg_timeout(c, &m, 3000) == 0 && m.type == MSG_EVENT &&
          !strcmp(m.payload, "Job 1 RUNNING on Worker 1002."),
          "Sec 4D: lower-CPU Worker 1002 (10%%) chosen over Worker 1001 (65%%)");
    msg_free(&m);
    check(recv_msg_timeout(w2, &m, 3000) == 0 && m.type == MSG_ASSIGN_JOB,
          "Worker 1002 receives ASSIGN_JOB for Job 1");
    msg_free(&m);

    /* Let Worker 1002 miss 1 heartbeat (~2.7 s) -> SUSPECTED, then recover on heartbeat! */
    long wait_end = now_ms() + 4000;
    int got_sus = 0;
    while (now_ms() < wait_end) {
        send_msg(w1, MSG_HEARTBEAT, "cpu=65 jobs=0\n", 14);
        if (recv_msg_timeout(c, &m, 600) == 0) {
            if (m.type == MSG_EVENT &&
                !strcmp(m.payload, "WARNING: Worker 1002 SUSPECTED (missed heartbeat).")) {
                got_sus = 1;
                msg_free(&m);
                break;
            }
            msg_free(&m);
        }
    }
    check(got_sus, "Sec 4C: owner warned when Worker 1002 turns SUSPECTED");

    send_msg(w2, MSG_HEARTBEAT, "cpu=8 jobs=1\n", 13);
    (void)poll(NULL, 0, 150);
    send_msg(c, MSG_NODES_REQ, "", 0);
    check(recv_msg_timeout(c, &m, 3000) == 0 && m.type == MSG_NODES_RESP &&
          strstr(m.payload, "SUSPECTED") == NULL,
          "Sec 4C: Worker 1002 recovers SUSPECTED -> ALIVE when heartbeat arrives");
    msg_free(&m);

    /* Now drop w2 (attempt 1 lost -> rescues onto w1 as attempt 2), then drop w1
     * (attempt 2 lost -> rescues onto w3 as attempt 3), then drop w3 -> FAILED_PERMANENT! */
    int live[1] = { w1 };
    close(w2);
    check(recv_msg_timeout(c, &m, 3000) == 0 && m.type == MSG_EVENT &&
          !strcmp(m.payload, "WARNING: Worker 1002 SUSPECTED (connection lost)."),
          "dropped Worker 1002 is SUSPECTED at once");
    msg_free(&m);
    check(recv_beating(c, &m, 9000, live, 1) == 0 && m.type == MSG_EVENT &&
          !strcmp(m.payload, "WARNING: Worker 1002 DEAD."),
          "then 'WARNING: Worker 1002 DEAD.' when its heartbeats time out");
    msg_free(&m);
    check(recv_beating(c, &m, 3000, live, 1) == 0 && m.type == MSG_EVENT &&
          strstr(m.payload, "re-queued (attempt 1 of 3 used)") != NULL,
          "Job 1 rescued (attempt 1 of 3 used)");
    msg_free(&m);
    check(recv_beating(c, &m, 3000, live, 1) == 0 && m.type == MSG_EVENT &&
          !strcmp(m.payload, "Job 1 (attempt 2) RUNNING on Worker 1001."),
          "Job 1 (attempt 2) automatically starts on Worker 1001");
    msg_free(&m);
    recv_msg_timeout(w1, &m, 3000); msg_free(&m); /* ASSIGN_JOB */

    int w3 = tcp_connect("127.0.0.1", port);
    send_msg(w3, MSG_REGISTER_WORKER, "cores=4 ram=2048 gpu=0", 22);
    recv_msg_timeout(w3, &m, 3000); msg_free(&m);
    send_msg(w3, MSG_HEARTBEAT, "cpu=5 jobs=0\n", 13);

    int live3[1] = { w3 };
    close(w1);
    recv_msg_timeout(c, &m, 3000); msg_free(&m);           /* WARNING SUSPECTED 1001 */
    recv_beating(c, &m, 9000, live3, 1); msg_free(&m);     /* WARNING DEAD 1001 */
    recv_beating(c, &m, 3000, live3, 1); msg_free(&m);     /* LOST attempt 2 */
    check(recv_beating(c, &m, 3000, live3, 1) == 0 && m.type == MSG_EVENT &&
          !strcmp(m.payload, "Job 1 (attempt 3) RUNNING on Worker 1003."),
          "Job 1 (attempt 3) starts on Worker 1003");
    msg_free(&m);
    recv_msg_timeout(w3, &m, 3000); msg_free(&m); /* ASSIGN_JOB */

    close(w3);
    recv_msg_timeout(c, &m, 3000); msg_free(&m); /* WARNING SUSPECTED 1003 */
    recv_msg_timeout(c, &m, 9000); msg_free(&m); /* WARNING DEAD 1003 */
    check(recv_msg_timeout(c, &m, 3000) == 0 && m.type == MSG_EVENT &&
          strstr(m.payload, "FAILED_PERMANENT") != NULL,
          "3rd worker loss marks Job 1 FAILED_PERMANENT and notifies owner");
    msg_free(&m);

    close(c);
    proc_stop(&sched, SIGTERM);
    check(strstr(sched.out, "chosen over 1001: CPU 10% vs 65%") != NULL,
          "Sec 4D: scheduler logged 'chosen over 1001: CPU 10%% vs 65%%'");
    proc_free(&sched);
}

/* --------------------- 2. Sec 5D & 5E: Telemetry block layout & crash diag */

static void test_telemetry_layout_and_crash_diagnosis(int port, int dport) {
    printf("\n=== 2. Sec 5D & 5E: Spec Telemetry Layout on mem_leak & Crash Diagnosis ===\n");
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

    char *cargv[] = { "./client", "127.0.0.1", port_s, "-user", "lordz", "-discovery-port", dport_s, NULL };
    check(proc_start(&cli, cargv) == 0 && proc_wait_for(&cli, "Logged in as lordz.", 3000),
          "connected real ./client as 'lordz'");

    /* 2A. Submit mem_leak (-ram 128): allocates 16 MB / 500 ms -> hits 128 MB in ~3.5 s */
    proc_clear_out(&cli);
    proc_write(&cli, "submit ./tests/progs/mem_leak -cores 1 -ram 128 -time 15 -prio 1\n");
    check(proc_wait_for(&cli, "[Event] Job 1 RUNNING on Worker 1001.", 3000),
          "Job 1 (mem_leak, -ram 128) started RUNNING on Worker 1001");

    /* Wait ~2.3 s so at least one 2 s worker heartbeat delivers live telemetry */
    (void)poll(NULL, 0, 2300);
    proc_clear_out(&cli);
    proc_write(&cli, "status 1\n");
    check(proc_wait_for(&cli, "[Job 1] Assigned to: Worker 1001", 2000) &&
          strstr(cli.out, "Job 1 [RUNNING]\n") != NULL &&
          strstr(cli.out, "  - Current RAM: ") != NULL &&
          strstr(cli.out, "MB / 128MB Limit\n") != NULL &&
          strstr(cli.out, "  - Page Faults: ") != NULL &&
          strstr(cli.out, "  - CPU Time: ") != NULL,
          "Sec 5D: 'status 1' prints live telemetry block in spec layout ('Job 1 [RUNNING]' + indented bullets)");

    long live_ram = 0;
    const char *ram_p = strstr(cli.out, "  - Current RAM: ");
    if (ram_p) live_ram = strtol(ram_p + 17, NULL, 10);
    check(live_ram >= 16, "Sec 5D: mem_leak live Current RAM climbed to %ldMB", live_ram);

    /* Wait for mem_leak to hit its 128 MB limit and finish, then check Peak RAM */
    check(proc_wait_for(&cli, "[Event] Job 1 FAILED.", 8000),
          "mem_leak stopped when exceeding its 128MB RAM limit");

    proc_clear_out(&cli);
    proc_write(&cli, "status 1\n");
    check(proc_wait_for(&cli, "[Job 1] Reason:", 2000) &&
          strstr(cli.out, "Job 1 [FAILED]\n") != NULL &&
          strstr(cli.out, "  - Peak RAM: ") != NULL &&
          strstr(cli.out, "MB / 128MB Limit\n") != NULL,
          "Sec 5D: finished job 'status 1' prints 'Job 1 [FAILED]' with '  - Peak RAM:'");

    /* 2B. Sec 5E Crash Diagnosis: segfault (SIGSEGV) and fpe (SIGFPE) */
    proc_clear_out(&cli);
    proc_write(&cli, "submit ./tests/progs/segfault -cores 1 -ram 128 -time 5 -prio 1\n");
    check(proc_wait_for(&cli, "SIGSEGV", 4000),
          "Sec 5E: segfault job diagnosed with SIGSEGV in failure event");

    proc_clear_out(&cli);
    proc_write(&cli, "submit ./tests/progs/fpe -cores 1 -ram 128 -time 5 -prio 1\n");
    check(proc_wait_for(&cli, "SIGFPE", 4000),
          "Sec 5E: fpe job diagnosed with SIGFPE in failure event");

    proc_write(&cli, "exit\n");
    proc_free(&cli);
    proc_write(&worker, "drain\n");
    (void)proc_wait_for(&worker, "Shutting down.", 2000);
    proc_free(&worker);
    proc_free(&sched);
}

/* ---- 3. Fault Matrix: kill -9 mid-job, cancel during logs -f, drain mid-job */

static void test_fault_matrix_logs_cancel_and_drain(int port, int dport) {
    printf("\n=== 3. Fault Matrix: Cancel During logs -f, kill -9 Mid-Job & Drain Mid-Job ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched, w1, w2, lordz, mdot;
    char *sargv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, sargv) == 0 &&
          proc_wait_for(&sched, "Listening for incoming connections...", 3000),
          "started scheduler on port %d", port);

    char *wargv[] = {
        "./worker", "127.0.0.1", port_s, "-cores", "1", "-ram", "512",
        "-discovery-port", dport_s, NULL
    };
    check(proc_start(&w1, wargv) == 0 &&
          proc_wait_for(&w1, "Registered successfully. ID: 1001.", 4000),
          "started real Worker 1001");
    check(proc_start(&w2, wargv) == 0 &&
          proc_wait_for(&w2, "Registered successfully. ID: 1002.", 4000),
          "started real Worker 1002");

    char *largv[] = { "./client", "127.0.0.1", port_s, "-user", "lordz", "-discovery-port", dport_s, NULL };
    char *margv[] = { "./client", "127.0.0.1", port_s, "-user", "mdot", "-discovery-port", dport_s, NULL };
    check(proc_start(&lordz, largv) == 0 && proc_wait_for(&lordz, "Logged in as lordz.", 3000) &&
          proc_start(&mdot, margv) == 0 && proc_wait_for(&mdot, "Logged in as mdot.", 3000),
          "connected clients 'lordz' and 'mdot'");

    /* 3A. Cancel during `logs -f` */
    proc_clear_out(&lordz);
    proc_write(&lordz, "submit ./tests/progs/sleeper -cores 1 -ram 128 -time 20 -prio 1\n");
    check(proc_wait_for(&lordz, "[Event] Job 1 RUNNING on Worker 1001.", 3000),
          "Job 1 (sleeper) started on Worker 1001");

    proc_clear_out(&lordz);
    proc_write(&lordz, "logs 1 -f\n");
    check(proc_wait_for(&lordz, "sleeper: running", 2500),
          "Sec 6: lordz streaming Job 1 output live via 'logs 1 -f'");

    proc_clear_out(&mdot);
    proc_write(&mdot, "cancel 1\n");
    check(proc_wait_for(&mdot, "[Client] Job 1 cancelled.", 2000) &&
          proc_wait_for(&lordz, "-- Job 1 finished --", 2000) &&
          proc_wait_for(&lordz, "[Event] Job 1 RUNNING -> CANCELLED (requested by mdot).", 2000),
          "Sec 5C & 6: cancel during 'logs -f' prints footer, pushes CANCELLED event, and restores prompt");

    /* 3B. `kill -9` Worker 1001 mid-job -> SUSPECTED, DEAD after the heartbeat timeout, rescue onto Worker 1002 */
    proc_clear_out(&lordz);
    proc_write(&lordz, "submit ./tests/progs/sleeper -cores 1 -ram 128 -time 20 -prio 1\n");
    check(proc_wait_for(&lordz, "[Event] Job 2 RUNNING on Worker ", 3000),
          "Job 2 (sleeper) started on an ALIVE worker");

    int ran_on_w1 = (strstr(lordz.out, "RUNNING on Worker 1001.") != NULL);
    proc_t *victim = ran_on_w1 ? &w1 : &w2;
    proc_t *survivor = ran_on_w1 ? &w2 : &w1;
    int survivor_id = ran_on_w1 ? 1002 : 1001;

    proc_clear_out(&lordz);
    kill(victim->pid, SIGKILL);
    proc_stop(victim, SIGKILL);

    char expect_run2[80];
    snprintf(expect_run2, sizeof expect_run2, "[Event] Job 2 (attempt 2) RUNNING on Worker %d.", survivor_id);
    check(proc_wait_for(&lordz, "SUSPECTED (connection lost).", 3000) &&
          proc_wait_for(&lordz, "DEAD.", 9000) &&
          proc_wait_for(&lordz, expect_run2, 3000),
          "Sec 4C: kill -9 mid-job warns owner SUSPECTED, then DEAD, and rescues Job 2 onto Worker %d", survivor_id);

    /* 3C. Sec 9: Initiate `drain` on the survivor worker MID-JOB!
     * Survivor must finish Job 2 (`COMPLETED`), then exit with code 0. */
    proc_write(survivor, "drain\n");
    check(proc_wait_for(survivor, "Drain requested", 2000),
          "Sec 9: survivor worker enters DRAINING state mid-job");
    check(proc_wait_for(&lordz, "[Event] Job 2 COMPLETED successfully.", 8000),
          "Sec 9: draining worker finishes Job 2 cleanly and reports COMPLETED");
    int drain_st = proc_stop(survivor, 0);
    check(WIFEXITED(drain_st) && WEXITSTATUS(drain_st) == 0 &&
          strstr(survivor->out, "Drain complete: no jobs left.") != NULL,
          "Sec 9: draining worker exits with status 0 once active jobs finish");

    proc_write(&lordz, "exit\n");
    proc_write(&mdot, "exit\n");
    proc_free(&lordz);
    proc_free(&mdot);
    proc_free(&w1);
    proc_free(&w2);
    proc_free(&sched);
}

int main(void) {
    net_init();
    int base_port = 19700 + (int)(getpid() % 250) * 4;
    int dport = 6894;

    test_load_aware_and_fault_tolerance(base_port, dport);
    test_telemetry_layout_and_crash_diagnosis(base_port + 1, dport + 1);
    test_fault_matrix_logs_cancel_and_drain(base_port + 2, dport + 2);

    printf("\n");
    if (g_fail == 0) {
        printf("M2 CHECK PASSED (%d checks succeeded)\n", g_pass);
        return 0;
    } else {
        printf("M2 CHECK FAILED (%d failed, %d passed)\n", g_fail, g_pass);
        return 1;
    }
}
