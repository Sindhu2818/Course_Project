/* Job dependencies and groups (§8) verification suite in C.
 *
 * Verifies:
 *   1. Client & scheduler validation + Spec §8 example session end-to-end on
 *      real ./scheduler, ./worker, and ./client:
 *        - Bad local flag syntax rejected (-depends-on 0 / g0 / 1,,2, -group 0, duplicates).
 *        - Unknown job ID (-depends-on 99) and unknown group (-depends-on g3) rejected at submit time.
 *        - Job 2 (-depends-on 1) starts WAITING ('[Client] Job submitted (WAITING on Job 1).'),
 *          stays ignored by scheduling while Job 1 runs, promotes WAITING -> QUEUED with
 *          '[Event] Job 2 moved from WAITING to QUEUED (dependency satisfied).' when Job 1
 *          completes, and then runs to COMPLETED.
 *        - Submitting -depends-on on an already-COMPLETED job promotes immediately and completes.
 *   2. Groups (-group <id>), g<id> submit-time snapshot resolution, and diamond DAGs:
 *        - -depends-on 3,g3 resolves g3 at submit time into current group members {1, 2}.
 *        - Jobs joining group 3 AFTER submit have no effect on the earlier -depends-on g3 job.
 *        - Same-submit '-group 3 -depends-on g3' snapshots prior members without self-dependency.
 *   3. Cascading cancellation down chains on FAILED, user cancel, and FAILED_PERMANENT:
 *        - Chain 1 -> 2 -> 3 -> 4: Job 1 FAILED cascades WAITING -> CANCELLED to Jobs 2, 3, 4.
 *        - User 'cancel' on a WAITING middle job (6 in 5 -> 6 -> 7) cancels 6 and cascades to 7,
 *          and user 'cancel' on RUNNING root job 5 cancels 5 and cascades to waiting dependents.
 *        - Transient worker death (LOST -> QUEUED on attempts 1 and 2) keeps dependents WAITING;
 *          3rd worker death (FAILED_PERMANENT) cascades WAITING -> CANCELLED to dependents.
 *
 * Build and run:
 *   make deps_test && ./deps_test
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
    int   fd;
    char *ev_buf;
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
 * 1. Spec §8 Example Session & Validation on Real ./scheduler + ./worker + ./client
 * ========================================================================= */
static void test_spec_session_and_validation(int port, int dport) {
    printf("=== 1. Spec Sec 8 Session & Validation (Real Scheduler + Worker + Client) ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched = {0}, w1 = {0}, cli = {0};
    char *s_argv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, s_argv) == 0 && proc_wait_for(&sched, "Listening for incoming connections", 3000),
          "started scheduler on port %d", port);

    char *w_argv[] = { "./worker", "127.0.0.1", port_s, "-cores", "4", "-ram", "1024", "-discovery-port", "29991", NULL };
    check(proc_start(&w1, w_argv) == 0 && proc_wait_for(&w1, "Registered successfully. ID: 1001", 8000),
          "started real ./worker (Worker 1001, 4 cores)");

    char *c_argv[] = { "./client", "127.0.0.1", port_s, "-user", "lordz", "-discovery-port", "29991", NULL };
    check(proc_start(&cli, c_argv) == 0 && proc_wait_for(&cli, "client> ", 8000),
          "connected real ./client as 'lordz'");

    /* Local flag validation in ./client */
    size_t off = cli.len;
    const char *bad_cmds =
        "submit ls -cores 1 -ram 64 -time 5 -prio 2 -depends-on 0\n"
        "submit ls -cores 1 -ram 64 -time 5 -prio 2 -depends-on g0\n"
        "submit ls -cores 1 -ram 64 -time 5 -prio 2 -depends-on 1,,2\n"
        "submit ls -cores 1 -ram 64 -time 5 -prio 2 -group 0\n"
        "submit ls -cores 1 -ram 64 -time 5 -prio 2 -group 1 -group 2\n";
    (void)write_fd(cli.in_fd, bad_cmds, strlen(bad_cmds));
    check(proc_wait_for_after(&cli, off, "[Client] Duplicate flag: -group", 2000) &&
          strstr(cli.out + off, "[Client] Bad value for -depends-on.") != NULL &&
          strstr(cli.out + off, "[Client] Bad value for -group.") != NULL,
          "client rejects malformed -depends-on, invalid -group, and duplicate flags locally");

    /* Scheduler-side rejection of unknown job ID and nonexistent group ID */
    off = cli.len;
    const char *unk_job = "submit ls -cores 1 -ram 64 -time 5 -prio 2 -depends-on 99\n";
    (void)write_fd(cli.in_fd, unk_job, strlen(unk_job));
    check(proc_wait_for_after(&cli, off, "[Client] Submit rejected: Job 99 does not exist", 2000),
          "Sec 8: scheduler rejects unknown dependency job ID at submit time");

    off = cli.len;
    const char *unk_grp = "submit ls -cores 1 -ram 64 -time 5 -prio 2 -depends-on g3\n";
    (void)write_fd(cli.in_fd, unk_grp, strlen(unk_grp));
    check(proc_wait_for_after(&cli, off, "[Client] Submit rejected: Group g3 does not exist", 2000),
          "Sec 8: scheduler rejects nonexistent dependency group g3 at submit time");

    /* Submit Job 1 (sleeper, ~5 s) and immediately submit Job 2 (-depends-on 1) */
    off = cli.len;
    const char *sub1 = "submit ./tests/progs/sleeper -cores 1 -ram 128 -time 15 -prio 2\n";
    (void)write_fd(cli.in_fd, sub1, strlen(sub1));
    check(proc_wait_for_after(&cli, off, "[Event] Job 1 RUNNING on Worker 1001.", 3000),
          "Job 1 (sleeper) started RUNNING on Worker 1001");

    off = cli.len;
    const char *sub2 = "submit ./tests/progs/hello -cores 1 -ram 128 -time 10 -prio 1 -depends-on 1\n";
    (void)write_fd(cli.in_fd, sub2, strlen(sub2));
    check(proc_wait_for_after(&cli, off, "[Client] Job ID assigned: 2", 2000) &&
          strstr(cli.out + off, "[Client] Job submitted (WAITING on Job 1).") != NULL,
          "Sec 8: client prints '[Client] Job submitted (WAITING on Job 1).'");

    size_t st_off = cli.len;
    const char *st2 = "status 2\n";
    (void)write_fd(cli.in_fd, st2, strlen(st2));
    check(proc_wait_for_after(&cli, st_off, "[Job 2] Depends on: 1", 2000) &&
          strstr(cli.out + st_off, "[Job 2] Status: WAITING") != NULL &&
          strstr(cli.out + st_off, "[Job 2] Assigned to: None") != NULL,
          "Sec 8: Job 2 stays WAITING (ignored by pass despite 3 free cores on Worker 1001)");

    /* Wait for Job 1 to complete, then verify exact event order for Job 2 */
    check(proc_wait_for_after(&cli, off, "[Event] Job 2 COMPLETED successfully.", 10000),
          "Job 2 promoted after Job 1 finished and ran to COMPLETED");
    const char *ev1 = strstr(cli.out + off, "[Event] Job 1 COMPLETED successfully.");
    const char *ev_prom = strstr(cli.out + off, "[Event] Job 2 moved from WAITING to QUEUED (dependency satisfied).");
    const char *ev2_run = strstr(cli.out + off, "[Event] Job 2 RUNNING on Worker 1001.");
    const char *ev2_done = strstr(cli.out + off, "[Event] Job 2 COMPLETED successfully.");
    check(ev1 && ev_prom && ev2_run && ev2_done && ev1 < ev_prom && ev_prom < ev2_run && ev2_run < ev2_done,
          "Sec 8: events arrive in exact spec order (Job 1 COMPLETED -> WAITING to QUEUED -> Job 2 RUNNING -> COMPLETED)");

    /* Submit Job 3 depending on already-COMPLETED Job 1 */
    off = cli.len;
    const char *sub3 = "submit ./tests/progs/hello -cores 1 -ram 128 -time 10 -prio 2 -depends-on 1\n";
    (void)write_fd(cli.in_fd, sub3, strlen(sub3));
    check(proc_wait_for_after(&cli, off, "[Event] Job 3 COMPLETED successfully.", 4000) &&
          strstr(cli.out + off, "[Event] Job 3 moved from WAITING to QUEUED (dependency satisfied).") != NULL,
          "Sec 8: dependency on already-COMPLETED Job 1 promotes immediately and completes");

    proc_cleanup(&cli);
    proc_cleanup(&w1);
    proc_stop(&sched, SIGTERM);
    proc_cleanup(&sched);
}

/* =========================================================================
 * 2. Groups (-group <id>), g<id> Snapshot Resolution & Diamond DAG
 * ========================================================================= */
static void test_groups_snapshot_and_diamond(int port, int dport) {
    printf("\n=== 2. Sec 8: Groups (-group), gN Submit-Time Snapshot & Diamond DAG ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched = {0};
    char *s_argv[] = { "./scheduler", port_s, "PRIORITY", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, s_argv) == 0 && proc_wait_for(&sched, "Listening for incoming connections", 3000),
          "started scheduler on port %d", port);

    int wid = 0;
    int wfd = register_mock_worker(port, 8, 4096, 0, &wid);
    check(wfd >= 0 && wid == 1001, "registered Worker 1001 (8 cores)");

    pclient_t c = {0};
    check(pclient_connect(&c, port, "lordz") == 0, "connected client 'lordz'");

    /* Jobs 1 and 2 in group 3; Job 3 outside group 3 */
    msg_t r;
    check(pclient_req(&c, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 group=3\nls", &r) == 0 &&
          r.type == MSG_SUBMIT_OK && atoi(r.payload) == 1, "submitted Job 1 in group 3");
    msg_free(&r);
    check(expect_assigned_job(wfd, 1500) == 1, "Job 1 RUNNING on Worker 1001");

    check(pclient_req(&c, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 group=3\nls", &r) == 0 &&
          r.type == MSG_SUBMIT_OK && atoi(r.payload) == 2, "submitted Job 2 in group 3");
    msg_free(&r);
    check(expect_assigned_job(wfd, 1500) == 2, "Job 2 RUNNING on Worker 1001");

    check(pclient_req(&c, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2\nls", &r) == 0 &&
          r.type == MSG_SUBMIT_OK && atoi(r.payload) == 3, "submitted Job 3 (no group)");
    msg_free(&r);
    check(expect_assigned_job(wfd, 1500) == 3, "Job 3 RUNNING on Worker 1001");

    /* Job 4 depends on 3,g3 -> resolves at submit time to {3, 1, 2} */
    check(pclient_req(&c, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=1 depends=3,g3\nls", &r) == 0 &&
          r.type == MSG_SUBMIT_OK && strstr(r.payload, "4 WAITING on Jobs 3, 1, 2") != NULL,
          "Sec 8: Job 4 (-depends-on 3,g3) resolves g3 at submit time to Jobs 3, 1, 2");
    msg_free(&r);

    check(pclient_req(&c, MSG_STATUS_REQ, "4", &r) == 0 &&
          strstr(r.payload, "[Job 4] Status: WAITING") != NULL &&
          strstr(r.payload, "[Job 4] Depends on: 3, 1, 2") != NULL,
          "status 4 shows WAITING and resolved 'Depends on: 3, 1, 2'");
    msg_free(&r);

    /* Job 5 joins group 3 AFTER Job 4 was submitted -> must NOT block Job 4 */
    check(pclient_req(&c, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 group=3\nls", &r) == 0 &&
          r.type == MSG_SUBMIT_OK && atoi(r.payload) == 5, "submitted late-joiner Job 5 in group 3");
    msg_free(&r);
    check(expect_assigned_job(wfd, 1500) == 5, "Job 5 RUNNING on Worker 1001");

    /* Complete Jobs 1 and 2: Job 4 still waits on Job 3 */
    (void)send_msgf(wfd, MSG_JOB_DONE, "id=1 state=COMPLETED exit=0 sig=0 peak_rss_kb=100 cpu_ms=10 faults=1\n");
    (void)send_msgf(wfd, MSG_JOB_DONE, "id=2 state=COMPLETED exit=0 sig=0 peak_rss_kb=100 cpu_ms=10 faults=1\n");
    check(pclient_wait_event(&c, "Job 2 COMPLETED successfully.", 2000), "Jobs 1 and 2 COMPLETED");
    check(pclient_req(&c, MSG_STATUS_REQ, "4", &r) == 0 &&
          strstr(r.payload, "[Job 4] Status: WAITING") != NULL,
          "Job 4 stays WAITING until every dependency (Job 3) is COMPLETED");
    msg_free(&r);

    /* Complete Job 3 while late group-3 member Job 5 is STILL RUNNING! */
    (void)send_msgf(wfd, MSG_JOB_DONE, "id=3 state=COMPLETED exit=0 sig=0 peak_rss_kb=100 cpu_ms=10 faults=1\n");
    check(pclient_wait_event(&c, "Job 4 moved from WAITING to QUEUED (dependency satisfied).", 2000),
          "Sec 8: Job 4 promotes to QUEUED without waiting for late group-3 member Job 5");
    check(expect_assigned_job(wfd, 1500) == 4, "Job 4 starts RUNNING on Worker 1001 while Job 5 still runs");

    /* Same-command '-group 3 -depends-on g3' resolves to {1, 2, 5} (not itself, Job 6) */
    check(pclient_req(&c, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 group=3 depends=g3\nls", &r) == 0 &&
          r.type == MSG_SUBMIT_OK && strstr(r.payload, "6 WAITING on Job 5") != NULL,
          "Sec 8: '-group 3 -depends-on g3' snapshots existing members (only unmet Job 5 shown) without self-deadlock");
    msg_free(&r);
    (void)send_msgf(wfd, MSG_JOB_DONE, "id=5 state=COMPLETED exit=0 sig=0 peak_rss_kb=100 cpu_ms=10 faults=1\n");
    check(expect_assigned_job(wfd, 1500) == 6, "Job 6 promotes and starts once Job 5 completes");

    close(wfd);
    pclient_close(&c);
    proc_stop(&sched, SIGTERM);
    proc_cleanup(&sched);
}

/* =========================================================================
 * 3. Cascading Cancellation: FAILED, User cancel, and FAILED_PERMANENT
 * ========================================================================= */
static void test_cascading_cancellation(int port, int dport) {
    printf("\n=== 3. Sec 8: Cascading Cancel on FAILED, User Cancel & FAILED_PERMANENT ===\n");
    char port_s[16], dport_s[16];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(dport_s, sizeof dport_s, "%d", dport);

    proc_t sched = {0};
    char *s_argv[] = { "./scheduler", port_s, "FIFO", "-discovery-port", dport_s, NULL };
    check(proc_start(&sched, s_argv) == 0 && proc_wait_for(&sched, "Listening for incoming connections", 3000),
          "started scheduler on port %d", port);

    int wid1 = 0;
    int w1 = register_mock_worker(port, 4, 2048, 0, &wid1);
    check(w1 >= 0 && wid1 == 1001, "registered Worker 1001");

    pclient_t c1 = {0}, c2 = {0};
    check(pclient_connect(&c1, port, "lordz") == 0 && pclient_connect(&c2, port, "kaush") == 0,
          "connected clients 'lordz' and 'kaush'");

    /* 3A. 4-job chain across two users: 1 (lordz) -> 2 (lordz) -> 3 (kaush) -> 4 (lordz) */
    msg_t r;
    (void)pclient_req(&c1, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2\nls", &r); msg_free(&r);
    check(expect_assigned_job(w1, 1500) == 1, "Job 1 RUNNING on Worker 1001");
    (void)pclient_req(&c1, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 depends=1\nls", &r); msg_free(&r);
    (void)pclient_req(&c2, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 depends=2\nls", &r); msg_free(&r);
    (void)pclient_req(&c1, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 depends=3\nls", &r); msg_free(&r);

    /* Fail Job 1 -> cascades 2 -> 3 -> 4 */
    (void)send_msgf(w1, MSG_JOB_DONE, "id=1 state=FAILED exit=1 sig=0 peak_rss_kb=100 cpu_ms=5 faults=1\nExited with code 1");
    check(pclient_wait_event(&c1, "Job 2 WAITING -> CANCELLED (dependency Job 1 FAILED).", 2000) &&
          pclient_wait_event(&c2, "Job 3 WAITING -> CANCELLED (dependency Job 2 CANCELLED).", 2000) &&
          pclient_wait_event(&c1, "Job 4 WAITING -> CANCELLED (dependency Job 3 CANCELLED).", 2000),
          "Sec 8: Job 1 FAILED cascades WAITING -> CANCELLED down 1 -> 2 -> 3 -> 4 across owners");

    check(pclient_req(&c1, MSG_STATUS_REQ, "4", &r) == 0 &&
          strstr(r.payload, "[Job 4] Status: CANCELLED") != NULL &&
          strstr(r.payload, "[Job 4] Reason: Dependency Job 3 CANCELLED") != NULL,
          "status 4 shows Status: CANCELLED and Reason: Dependency Job 3 CANCELLED");
    msg_free(&r);

    /* 3B. User cancel on WAITING middle job (6 in 5 -> 6 -> 7) and RUNNING root job (5 -> 8) */
    (void)pclient_req(&c1, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2\nls", &r); msg_free(&r);
    check(expect_assigned_job(w1, 1500) == 5, "Job 5 RUNNING on Worker 1001");
    (void)pclient_req(&c1, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 depends=5\nls", &r); msg_free(&r);
    (void)pclient_req(&c1, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 depends=6\nls", &r); msg_free(&r);
    (void)pclient_req(&c1, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 depends=5\nls", &r); msg_free(&r);

    check(pclient_req(&c1, MSG_CANCEL_REQ, "6", &r) == 0 && r.type == MSG_CANCEL_RESP,
          "cancelled WAITING Job 6 directly");
    msg_free(&r);
    check(pclient_wait_event(&c1, "Job 6 WAITING -> CANCELLED (requested by lordz).", 2000) &&
          pclient_wait_event(&c1, "Job 7 WAITING -> CANCELLED (dependency Job 6 CANCELLED).", 2000),
          "Sec 8: cancelling WAITING Job 6 cascades WAITING -> CANCELLED to Job 7");

    check(pclient_req(&c1, MSG_CANCEL_REQ, "5", &r) == 0 && r.type == MSG_CANCEL_RESP,
          "cancelled RUNNING Job 5");
    msg_free(&r);
    msg_t cancel_m;
    check(recv_msg_timeout(w1, &cancel_m, 1500) == 0 && cancel_m.type == MSG_CANCEL_JOB,
          "Worker 1001 received MSG_CANCEL_JOB for Job 5");
    msg_free(&cancel_m);
    check(pclient_wait_event(&c1, "Job 8 WAITING -> CANCELLED (dependency Job 5 CANCELLED).", 2000),
          "Sec 8: cancelling RUNNING Job 5 cascades WAITING -> CANCELLED to Job 8");

    /* 3C. Worker deaths: LOST retries keep dependent WAITING, 3rd loss (FAILED_PERMANENT) cascades.
     * A dropped worker turns DEAD when its heartbeats time out (~6 s, §4C), hence the 9 s waits. */
    (void)pclient_req(&c1, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2\nls", &r); msg_free(&r);
    check(expect_assigned_job(w1, 1500) == 9, "Job 9 (attempt 1) RUNNING on Worker 1001");
    (void)pclient_req(&c1, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 depends=9\nls", &r); msg_free(&r);

    close(w1);
    check(pclient_wait_event(&c1, "Job 9 LOST (Worker 1001 is DEAD), re-queued (attempt 1 of 3 used).", 9000),
          "Worker 1001 died -> Job 9 rescued (attempt 1 of 3 used)");
    check(pclient_req(&c1, MSG_STATUS_REQ, "10", &r) == 0 &&
          strstr(r.payload, "[Job 10] Status: WAITING") != NULL,
          "Sec 8: transient LOST retry does NOT cancel dependent Job 10 (stays WAITING)");
    msg_free(&r);

    int w2 = register_mock_worker(port, 4, 2048, 0, NULL);
    check(expect_assigned_job(w2, 1500) == 9, "Job 9 (attempt 2) RUNNING on Worker 1002");
    close(w2);
    check(pclient_wait_event(&c1, "re-queued (attempt 2 of 3 used).", 9000),
          "Worker 1002 died -> Job 9 rescued (attempt 2 of 3 used)");

    int w3 = register_mock_worker(port, 4, 2048, 0, NULL);
    check(expect_assigned_job(w3, 1500) == 9, "Job 9 (attempt 3) RUNNING on Worker 1003");
    close(w3);
    check(pclient_wait_event(&c1, "Job 9 FAILED_PERMANENT.", 9000) &&
          pclient_wait_event(&c1, "Job 10 WAITING -> CANCELLED (dependency Job 9 FAILED_PERMANENT).", 2000),
          "Sec 8: 3rd worker death marks Job 9 FAILED_PERMANENT and cascades CANCELLED to Job 10");

    /* 3D. Submitting a job depending on an already-failed job immediately cancels it */
    check(pclient_req(&c1, MSG_SUBMIT, "cores=1 ram=64 time=30 prio=2 depends=9\nls", &r) == 0 &&
          r.type == MSG_SUBMIT_OK && atoi(r.payload) == 11,
          "submitted Job 11 depending on already-FAILED_PERMANENT Job 9");
    msg_free(&r);
    check(pclient_wait_event(&c1, "Job 11 WAITING -> CANCELLED (dependency Job 9 FAILED_PERMANENT).", 2000),
          "Sec 8: Job 11 immediately transitions WAITING -> CANCELLED");

    pclient_close(&c1);
    pclient_close(&c2);
    proc_stop(&sched, SIGTERM);
    proc_cleanup(&sched);
}

int main(void) {
    signal(SIGPIPE, SIG_IGN);
    int base_port = 20700 + (getpid() % 500) * 6;
    int base_dport = 24700 + (getpid() % 500) * 6;

    test_spec_session_and_validation(base_port, base_dport);
    test_groups_snapshot_and_diamond(base_port + 1, base_dport + 1);
    test_cascading_cancellation(base_port + 2, base_dport + 2);

    printf("\n");
    if (g_fail == 0) {
        printf("DEPS TEST PASSED (%d checks succeeded)\n", g_pass);
        return 0;
    }
    printf("DEPS TEST FAILED (%d failed, %d passed)\n", g_fail, g_pass);
    return 1;
}
