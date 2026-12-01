/* Job cancellation (§5C) and worker SUSPECTED/DEAD warning (§3, §4C) test suite in C.
 *
 * Verifies:
 *   1. Cancelling a QUEUED job removes it from the queue, frees queue capacity,
 *      replies to the requester, and pushes `QUEUED -> CANCELLED (requested by X)`
 *      exclusively to the job's owner; cancelling unknown or already-finished jobs errors.
 *   2. Cancelling a RUNNING job on a real ./worker sends SIGKILL, reaps with waitpid(),
 *      returns cores and RAM to the worker's free pool, ends active `logs -f` with
 *      the `-- Job N finished --` footer, logs `kill sent, requested by X`, and pushes
 *      `RUNNING -> CANCELLED (requested by X)` to the owner.
 *   3. Reproduces the §4C two-worker fault-tolerance session end-to-end (`SIGSTOP` on
 *      Worker 1001 -> `WARNING: Worker 1001 SUSPECTED (missed heartbeat).` ->
 *      `WARNING: Worker 1001 DEAD.` -> `LOST` / re-queued -> `RUNNING on Worker 1002` ->
 *      `COMPLETED`), while non-owners receive no events.
 *
 * Build and run:
 *   make cancel_test && ./cancel_test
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

/* ------------------------------------------- 1. Cancel QUEUED & error cases */

static void test_cancel_queued_and_errors(int port, int dport) {
    printf("=== 1. Cancel QUEUED Job, Owner-Only Event & Error Cases (Sec 5C) ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched;
    char *sargv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, sargv) == 0 &&
          proc_wait_for(&sched, "Listening for incoming connections...", 3000),
          "started scheduler on port %d", port);

    int owner = tcp_connect("127.0.0.1", port);
    int other = tcp_connect("127.0.0.1", port);
    int w = tcp_connect("127.0.0.1", port);
    msg_t m;

    send_msg(owner, MSG_HELLO_CLIENT, "lordz", 5);
    recv_msg_timeout(owner, &m, 3000); msg_free(&m);
    send_msg(other, MSG_HELLO_CLIENT, "mdot", 4);
    recv_msg_timeout(other, &m, 3000); msg_free(&m);

    send_msg(w, MSG_REGISTER_WORKER, "cores=2 ram=1024 gpu=0", 22);
    recv_msg_timeout(w, &m, 3000); msg_free(&m);
    send_msg(w, MSG_HEARTBEAT, "cpu=0 jobs=0\n", 13);

    /* Submit 4-core job as lordz -> stays QUEUED on a 2-core cluster */
    send_msg(owner, MSG_SUBMIT, "cores=4 ram=100 time=10 prio=2\nls", 33);
    check(recv_msg_timeout(owner, &m, 3000) == 0 && m.type == MSG_SUBMIT_OK && !strcmp(m.payload, "1"),
          "lordz submits 4-core Job 1 (stays QUEUED)");
    msg_free(&m);

    /* Cancel unknown job -> MSG_ERROR */
    send_msg(other, MSG_CANCEL_REQ, "99", 2);
    check(recv_msg_timeout(other, &m, 3000) == 0 && m.type == MSG_ERROR,
          "cancelling nonexistent Job 99 returns MSG_ERROR");
    msg_free(&m);

    /* mdot cancels lordz's QUEUED Job 1 */
    send_msg(other, MSG_CANCEL_REQ, "1", 1);
    check(recv_msg_timeout(other, &m, 3000) == 0 && m.type == MSG_CANCEL_RESP,
          "mdot receives MSG_CANCEL_RESP for QUEUED Job 1");
    msg_free(&m);

    /* Owner lordz gets the QUEUED -> CANCELLED event naming mdot */
    check(recv_msg_timeout(owner, &m, 3000) == 0 && m.type == MSG_EVENT &&
          !strcmp(m.payload, "Job 1 QUEUED -> CANCELLED (requested by mdot)."),
          "owner lordz receives 'Job 1 QUEUED -> CANCELLED (requested by mdot).'");
    msg_free(&m);

    /* Non-owner mdot must NOT have received an event */
    send_msg(other, MSG_NODES_REQ, "", 0);
    check(recv_msg_timeout(other, &m, 3000) == 0 && m.type == MSG_NODES_RESP,
          "non-owner mdot did not receive lordz's cancel event");
    msg_free(&m);

    /* Status shows CANCELLED + reason, and second cancel is rejected */
    send_msg(owner, MSG_STATUS_REQ, "1", 1);
    check(recv_msg_timeout(owner, &m, 3000) == 0 && m.type == MSG_STATUS_RESP &&
          strstr(m.payload, "Status: CANCELLED") != NULL &&
          strstr(m.payload, "Reason: Cancelled by mdot") != NULL,
          "status 1 shows Status: CANCELLED and Reason: Cancelled by mdot");
    msg_free(&m);

    send_msg(other, MSG_CANCEL_REQ, "1", 1);
    check(recv_msg_timeout(other, &m, 3000) == 0 && m.type == MSG_ERROR &&
          strstr(m.payload, "already CANCELLED") != NULL,
          "cancelling an already CANCELLED job returns MSG_ERROR");
    msg_free(&m);

    close(w);
    close(other);
    close(owner);
    proc_stop(&sched, SIGTERM);
    check(strstr(sched.out, "Job 1 QUEUED -> CANCELLED (requested by mdot)") != NULL,
          "scheduler logged 'Job 1 QUEUED -> CANCELLED (requested by mdot)'");
    proc_free(&sched);
}

/* ------------------------------- 2. Cancel RUNNING job on live ./worker */

static void test_cancel_running_job_live(int port, int dport) {
    printf("\n=== 2. Cancel RUNNING Job: SIGKILL + waitpid, Resource Return & logs -f (Sec 5C) ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched, worker, lordz, mdot;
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
          "started real ./worker (2 cores, 512 MB RAM)");

    char *largv[] = { "./client", "127.0.0.1", port_s, "-user", "lordz", "-discovery-port", dport_s, NULL };
    char *margv[] = { "./client", "127.0.0.1", port_s, "-user", "mdot", "-discovery-port", dport_s, NULL };
    check(proc_start(&lordz, largv) == 0 && proc_wait_for(&lordz, "Logged in as lordz.", 3000) &&
          proc_start(&mdot, margv) == 0 && proc_wait_for(&mdot, "Logged in as mdot.", 3000),
          "connected real clients 'lordz' and 'mdot'");

    /* lordz submits sleeper taking ALL 2 cores and 512 MB RAM */
    proc_clear_out(&lordz);
    proc_write(&lordz, "submit ./tests/progs/sleeper -cores 2 -ram 512 -time 30 -prio 1\n");
    check(proc_wait_for(&lordz, "[Event] Job 1 RUNNING on Worker 1001.", 3000),
          "Job 1 (sleeper, 2 cores, 512 MB) RUNNING on Worker 1001");

    proc_clear_out(&mdot);
    proc_write(&mdot, "nodes\n");
    check(proc_wait_for(&mdot, "0 / 2", 2000) && strstr(mdot.out, "0 / 512") != NULL,
          "nodes shows 0 / 2 cores and 0 / 512 MB free while Job 1 runs");

    /* lordz follows Job 1 logs while mdot cancels Job 1 */
    proc_clear_out(&lordz);
    proc_write(&lordz, "logs 1 -f\n");
    check(proc_wait_for(&lordz, "sleeper: running", 2500),
          "lordz following live logs of Job 1");

    proc_clear_out(&mdot);
    proc_write(&mdot, "cancel 1\n");
    check(proc_wait_for(&mdot, "[Client] Job 1 cancelled.", 2000),
          "mdot cancels running Job 1");

    check(proc_wait_for(&lordz, "-- Job 1 finished --", 2000) &&
          proc_wait_for(&lordz, "[Event] Job 1 RUNNING -> CANCELLED (requested by mdot).", 2000) &&
          proc_wait_for(&lordz, "client> ", 1000),
          "lordz gets '-- Job 1 finished --' footer and '[Event] Job 1 RUNNING -> CANCELLED (requested by mdot).'");

    /* Verify worker reaped the child and cleaned /tmp/osn_job_1 */
    int got_worker_log = proc_wait_for(&worker, "Job 1 FAILED: Cancelled by mdot", 2000);
    struct stat st;
    long rm_deadline = now_ms() + 1000;
    while (stat("/tmp/osn_job_1", &st) == 0 && now_ms() < rm_deadline) {
        (void)poll(NULL, 0, 20);
    }
    check(got_worker_log && stat("/tmp/osn_job_1", &st) != 0 && errno == ENOENT,
          "worker killed and reaped Job 1 and removed /tmp/osn_job_1");

    /* Verify resources returned to Worker 1001 and a new 2-core job runs immediately */
    proc_clear_out(&mdot);
    proc_write(&mdot, "nodes\n");
    check(proc_wait_for(&mdot, "2 / 2", 2000) && strstr(mdot.out, "512 / 512") != NULL,
          "Worker 1001 resources (2 / 2 cores, 512 / 512 MB) returned immediately");

    proc_clear_out(&lordz);
    proc_write(&lordz, "submit ./tests/progs/hello -cores 2 -ram 512 -time 5 -prio 1\n");
    check(proc_wait_for(&lordz, "[Event] Job 2 COMPLETED successfully.", 4000),
          "new 2-core Job 2 runs and completes on freed Worker 1001");

    proc_write(&lordz, "exit\n");
    proc_write(&mdot, "exit\n");
    proc_free(&lordz);
    proc_free(&mdot);
    proc_write(&worker, "drain\n");
    (void)proc_wait_for(&worker, "Shutting down.", 2000);
    proc_free(&worker);
    proc_stop(&sched, SIGTERM);
    check(strstr(sched.out, "Job 1 RUNNING -> CANCELLED (kill sent, requested by mdot)") != NULL,
          "scheduler logged 'Job 1 RUNNING -> CANCELLED (kill sent, requested by mdot)' (Sec 3 p.6)");
    proc_free(&sched);
}

/* ------------------- 3. Spec §4C two-worker SUSPECTED/DEAD + rescue session */

static void test_suspected_dead_warnings_and_rescue(int port, int dport) {
    printf("\n=== 3. Spec Sec 4C Session: SUSPECTED & DEAD Warnings + Rescue Across 2 Workers ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched, w1, w2, lordz, kaush;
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
    char *kargv[] = { "./client", "127.0.0.1", port_s, "-user", "kaush", "-discovery-port", dport_s, NULL };
    check(proc_start(&lordz, largv) == 0 && proc_wait_for(&lordz, "Logged in as lordz.", 3000) &&
          proc_start(&kaush, kargv) == 0 && proc_wait_for(&kaush, "Logged in as kaush.", 3000),
          "connected owner 'lordz' and bystander 'kaush'");

    proc_clear_out(&lordz);
    proc_clear_out(&kaush);
    proc_write(&lordz, "submit ./tests/progs/sleeper -cores 1 -ram 128 -time 30 -prio 2\n");
    check(proc_wait_for(&lordz, "[Event] Job 1 RUNNING on Worker 1001.", 3000),
          "lordz receives '[Event] Job 1 RUNNING on Worker 1001.'");

    /* Freeze Worker 1001 with SIGSTOP so it misses heartbeats (~2 s -> SUSPECTED, ~6 s -> DEAD). */
    kill(w1.pid, SIGSTOP);

    check(proc_wait_for(&lordz, "[Event] WARNING: Worker 1001 SUSPECTED (missed heartbeat).", 5000),
          "lordz receives '[Event] WARNING: Worker 1001 SUSPECTED (missed heartbeat).'");
    check(proc_wait_for(&lordz, "[Event] WARNING: Worker 1001 DEAD.", 6000),
          "lordz receives '[Event] WARNING: Worker 1001 DEAD.'");
    check(proc_wait_for(&lordz, "[Event] Job 1 LOST (Worker 1001 is DEAD), re-queued (attempt 1 of 3 used).", 2000),
          "lordz receives LOST / re-queued event for Job 1");
    check(proc_wait_for(&lordz, "[Event] Job 1 (attempt 2) RUNNING on Worker 1002.", 3000),
          "lordz receives '[Event] Job 1 (attempt 2) RUNNING on Worker 1002.'");
    check(proc_wait_for(&lordz, "[Event] Job 1 COMPLETED successfully.", 8000),
          "Job 1 finishes on Worker 1002 and lordz receives COMPLETED event");

    /* Verify non-owner kaush got zero events throughout the entire fault recovery */
    (void)proc_wait_for(&kaush, NULL, 200);
    check(strstr(kaush.out, "[Event]") == NULL,
          "non-owner 'kaush' received zero worker warnings or job events (Sec 3)");

    kill(w1.pid, SIGKILL);
    proc_stop(&w1, SIGKILL);
    proc_free(&w1);
    proc_write(&w2, "drain\n");
    (void)proc_wait_for(&w2, "Shutting down.", 2000);
    proc_free(&w2);
    proc_write(&lordz, "exit\n");
    proc_write(&kaush, "exit\n");
    proc_free(&lordz);
    proc_free(&kaush);
    proc_free(&sched);
}

int main(void) {
    net_init();
    int base_port = 19500 + (int)(getpid() % 300) * 4;
    int dport = 6892;

    test_cancel_queued_and_errors(base_port, dport);
    test_cancel_running_job_live(base_port + 1, dport + 1);
    test_suspected_dead_warnings_and_rescue(base_port + 2, dport + 2);

    printf("\n");
    if (g_fail == 0) {
        printf("CANCEL & WORKER WARNINGS TEST PASSED (%d checks succeeded)\n", g_pass);
        return 0;
    } else {
        printf("CANCEL & WORKER WARNINGS TEST FAILED (%d failed, %d passed)\n", g_fail, g_pass);
        return 1;
    }
}
