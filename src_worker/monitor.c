/* Running-job table: deadlines, reaping, output streaming, final report (§5A, §5B).
 *
 *  - SIGCHLD writes a byte to a self-pipe; the poll() loop reads it and calls
 *    monitor_reap(), which wait4()s every finished child so no zombies remain.
 *  - Each job has a wall-clock deadline (-time). monitor_tick() SIGKILLs the
 *    job's process group when it passes and records "Wall-clock timeout
 *    exceeded" as the reason, so the report never shows a bare signal number.
 *  - Every MONITOR_TAIL_MS, new bytes in output.log go to the scheduler as
 *    JOB_OUTPUT. When a job ends, the rest of the file is sent, /tmp/osn_job_<id>
 *    is removed, then JOB_DONE goes out.
 *  - On the same 500 ms tick each job's RSS, CPU time and page faults are
 *    sampled (telemetry.c) for the heartbeat, and the peak RSS is kept for the
 *    final report (§5D).
 *  - Also every 500 ms, stat() each job's $OSN_CHECKPOINT_DIR/state. When its
 *    inode, mtime or size changed, read it and send it as MSG_CHECKPOINT (§14).
 *    A job that exits gets one last look before JOB_DONE, so the checkpoint it
 *    saved on SIGTERM reaches the scheduler before the job dir is removed.
 */
#define _XOPEN_SOURCE 700
#define _DEFAULT_SOURCE
#define _DARWIN_C_SOURCE
#include "worker.h"
#include "log.h"
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define OUTPUT_CHUNK (64 * 1024)        /* max bytes per JOB_OUTPUT frame */
#define CKPT_MAX_BYTES (1024 * 1024)    /* §14: checkpoints are meant to be a few KB; refuse silly ones */

/* What the last checkpoint file looked like, to spot a new one by stat() alone. */
typedef struct {
    int       seen;                     /* a state file existed at the last look */
    ino_t     ino;                      /* rename() of a fresh temp file changes the inode */
    long long mtime_ns;
    off_t     size;
} ckpt_stamp_t;

typedef struct {
    int       used;
    int       id;
    pid_t     pid;                      /* also the process group id (exec.c setpgid) */
    int       time_limit_s;
    long long deadline_ms;
    off_t     sent;                     /* bytes of output.log already sent */
    char      job_dir[PATH_MAX];
    char      hash[65];                 /* cached binary this job was started from, "" if none (§13) */
    char      reason[128];              /* worker-known reason; overrides the signal (§5E) */
    int       ram_mb;                   /* -ram limit, for the macOS RSS check */
    int       have_usage;               /* usage holds at least one sample */
    job_usage_t usage;                  /* latest telemetry sample (§5D) */
    long      peak_rss_kb;              /* highest RSS seen while sampling */
    long long kill_at_ms;               /* migrate: SIGKILL at this time if SIGTERM was ignored (0 = none) */
    ckpt_stamp_t ckpt;                  /* §14: last checkpoint file seen */
    int       ckpt_seq;                 /* checkpoints sent for this job by this worker */
    int       ckpt_too_big;             /* already warned about an oversized checkpoint */
} mjob_t;

/* §5E: signal number -> "SIGSEGV (Segmentation fault)" style text. */
static const char *signal_text(int sig, char *buf, size_t cap) {
    static const struct { int sig; const char *name, *what; } t[] = {
        { SIGSEGV, "SIGSEGV", "Segmentation fault" },
        { SIGFPE,  "SIGFPE",  "Floating point exception" },
        { SIGABRT, "SIGABRT", "Aborted" },
        { SIGBUS,  "SIGBUS",  "Bus error" },
        { SIGILL,  "SIGILL",  "Illegal instruction" },
        { SIGKILL, "SIGKILL", "Killed" },
        { SIGTERM, "SIGTERM", "Terminated" },
        { SIGXCPU, "SIGXCPU", "CPU time limit exceeded" },
        { SIGPIPE, "SIGPIPE", "Broken pipe" },
        { SIGHUP,  "SIGHUP",  "Hangup" },
        { SIGINT,  "SIGINT",  "Interrupted" },
    };
    for (size_t i = 0; i < sizeof t / sizeof t[0]; i++)
        if (t[i].sig == sig) { snprintf(buf, cap, "%s (%s)", t[i].name, t[i].what); return buf; }
    snprintf(buf, cap, "signal %d", sig);
    return buf;
}

static mjob_t g_mjobs[MONITOR_MAX_JOBS];
static int    g_count = 0;
static int    g_pipe[2] = { -1, -1 };
static long long g_next_tail_ms = 0;

long long monitor_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void on_sigchld(int s) {
    (void)s;
    int saved = errno;
    char b = 1;
    ssize_t w = write(g_pipe[1], &b, 1);  /* pipe full is fine: one byte is enough */
    (void)w;
    errno = saved;
}

int monitor_init(void) {
    if (pipe(g_pipe) < 0) return -1;
    for (int i = 0; i < 2; i++) {
        fcntl(g_pipe[i], F_SETFL, fcntl(g_pipe[i], F_GETFL) | O_NONBLOCK);
        fcntl(g_pipe[i], F_SETFD, FD_CLOEXEC);
    }
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigchld;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;
    if (sigaction(SIGCHLD, &sa, NULL) < 0) return -1;
    g_next_tail_ms = monitor_now_ms() + MONITOR_TAIL_MS;
    return 0;
}

int monitor_fd(void) { return g_pipe[0]; }
int monitor_count(void) { return g_count; }

static mjob_t *find_pid(pid_t pid) {
    for (int i = 0; i < MONITOR_MAX_JOBS; i++)
        if (g_mjobs[i].used && g_mjobs[i].pid == pid) return &g_mjobs[i];
    return NULL;
}

/* ---- checkpoint watcher (§14) ---- */

static void ckpt_path(const mjob_t *j, char *buf, size_t cap) {
    snprintf(buf, cap, "%s/%s/%s", j->job_dir, CKPT_SUBDIR, CKPT_FILE);
}

static long long stat_mtime_ns(const struct stat *st) {
#ifdef __APPLE__
    return (long long)st->st_mtimespec.tv_sec * 1000000000LL + st->st_mtimespec.tv_nsec;
#else
    return (long long)st->st_mtim.tv_sec * 1000000000LL + st->st_mtim.tv_nsec;
#endif
}

/* Current stamp of the job's state file; seen = 0 if there is none. */
static ckpt_stamp_t ckpt_stamp(const mjob_t *j) {
    ckpt_stamp_t s = {0};
    char path[PATH_MAX + 64];
    ckpt_path(j, path, sizeof path);
    struct stat st;
    if (stat(path, &st) == 0 && S_ISREG(st.st_mode)) {
        s.seen = 1;
        s.ino = st.st_ino;
        s.mtime_ns = stat_mtime_ns(&st);
        s.size = st.st_size;
    }
    return s;
}

/* If the state file changed since the last look, send it. -1 on a socket error. */
static int check_checkpoint(int fd, mjob_t *j, const char *tag) {
    ckpt_stamp_t now = ckpt_stamp(j);
    if (!now.seen) return 0;
    if (j->ckpt.seen && now.ino == j->ckpt.ino && now.mtime_ns == j->ckpt.mtime_ns && now.size == j->ckpt.size)
        return 0;
    j->ckpt = now;
    if (now.size > CKPT_MAX_BYTES) {
        if (!j->ckpt_too_big)
            log_line(tag, "WARNING: Job %d: checkpoint is %lld bytes, over the %d byte limit; not sent.",
                     j->id, (long long)now.size, CKPT_MAX_BYTES);
        j->ckpt_too_big = 1;
        return 0;
    }

    char path[PATH_MAX + 64];
    ckpt_path(j, path, sizeof path);
    int cf = open(path, O_RDONLY);
    if (cf < 0) return 0;               /* replaced between stat and open: next tick */
    char hdr[48];
    int hl = snprintf(hdr, sizeof hdr, "%d %d\n", j->id, j->ckpt_seq + 1);
    size_t cap = (size_t)hl + (size_t)now.size + 1;
    char *frame = malloc(cap);
    if (!frame) { close(cf); return 0; }
    memcpy(frame, hdr, (size_t)hl);
    size_t got = 0;
    for (;;) {                          /* read what is there now, even if it grew */
        if ((size_t)hl + got == cap) break;
        ssize_t n = read(cf, frame + hl + got, cap - (size_t)hl - got);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        got += (size_t)n;
    }
    close(cf);

    int rc = 0;
    if (fd >= 0) {
        if (send_msg(fd, MSG_CHECKPOINT, frame, (uint32_t)((size_t)hl + got)) < 0) {
            log_line(tag, "WARNING: Job %d: failed to send checkpoint.", j->id);
            rc = -1;
        } else {
            j->ckpt_seq++;
            log_line(tag, "Job %d: checkpoint #%d (%zu bytes) sent to the scheduler.", j->id, j->ckpt_seq, got);
        }
    }
    free(frame);
    return rc;
}

int monitor_add(const worker_job_spec_t *spec, pid_t pid) {
    for (int i = 0; i < MONITOR_MAX_JOBS; i++) {
        mjob_t *j = &g_mjobs[i];
        if (j->used) continue;
        memset(j, 0, sizeof *j);
        j->used = 1;
        j->id = spec->id;
        j->pid = pid;
        j->time_limit_s = spec->time_limit_s;
        j->ram_mb = spec->ram_mb;
        j->deadline_ms = monitor_now_ms() + (long long)spec->time_limit_s * 1000;
        snprintf(j->job_dir, sizeof j->job_dir, "%s", spec->job_dir);
        if (!spec->is_path_cmd && strcmp(spec->hash, "-")) snprintf(j->hash, sizeof j->hash, "%s", spec->hash);
        /* A checkpoint restored before exec is the scheduler's own copy: don't send it back. */
        j->ckpt = ckpt_stamp(j);
        g_count++;
        return 0;
    }
    return -1;
}

int monitor_hash_in_use(const char *hash) {
    for (int i = 0; i < MONITOR_MAX_JOBS; i++)
        if (g_mjobs[i].used && g_mjobs[i].hash[0] && !strcmp(g_mjobs[i].hash, hash)) return 1;
    return 0;
}

int monitor_has_room(void) { return g_count < MONITOR_MAX_JOBS; }

/* Send whatever output.log has beyond j->sent. Returns -1 on a socket error. */
static int send_new_output(int fd, mjob_t *j, const char *tag) {
    char path[PATH_MAX + 32];
    snprintf(path, sizeof path, "%s/%s", j->job_dir, EXEC_OUTPUT_LOG);
    int lf = open(path, O_RDONLY);
    if (lf < 0) return 0;               /* child hasn't created it yet */
    if (lseek(lf, j->sent, SEEK_SET) < 0) { close(lf); return 0; }

    static char frame[32 + OUTPUT_CHUNK];
    int rc = 0;
    for (;;) {
        int hl = snprintf(frame, 32, "%d\n", j->id);
        ssize_t n = read(lf, frame + hl, OUTPUT_CHUNK);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        if (send_msg(fd, MSG_JOB_OUTPUT, frame, (uint32_t)(hl + n)) < 0) {
            log_line(tag, "WARNING: Job %d: failed to send output.", j->id);
            rc = -1;
            break;
        }
        j->sent += n;
    }
    close(lf);
    return rc;
}

static int rm_entry(const char *p, const struct stat *sb, int flag, struct FTW *ftw) {
    (void)sb; (void)ftw;
    if (flag == FTW_DP) rmdir(p); else unlink(p);
    return 0;
}

/* Final report for a reaped job (§5B): remaining output, JOB_DONE, then cleanup. */
static void finish_job(int fd, mjob_t *j, int status, const struct rusage *ru, const char *tag) {
    int exit_code = 0, sig = 0;
    if (WIFEXITED(status)) exit_code = WEXITSTATUS(status);
    else if (WIFSIGNALED(status)) sig = WTERMSIG(status);

    /* RLIMIT_CPU and the wall-clock deadline report the same thing (§5A). */
    if (!j->reason[0] && sig == SIGXCPU)
        snprintf(j->reason, sizeof j->reason, "Wall-clock timeout exceeded (%ds limit)", j->time_limit_s);
    if (!j->reason[0] && exit_code == EXEC_SETUP_FAILED && !sig)
        snprintf(j->reason, sizeof j->reason, "Job setup failed on worker (see job output)");

    /* §5E crash diagnosis. Reasons the worker already knows (timeout, cancel,
     * preempt, migrate, memory limit) were set earlier and win over the raw
     * signal, because those kills all show up as SIGKILL or SIGTERM. */
    if (!j->reason[0] && sig) {
        char sn[64];
        snprintf(j->reason, sizeof j->reason, "Terminated by signal %d: %s", sig, signal_text(sig, sn, sizeof sn));
    } else if (!j->reason[0] && exit_code == 127) {
        snprintf(j->reason, sizeof j->reason, "Command not found (exit code 127)");
    } else if (!j->reason[0] && exit_code != 0) {
        snprintf(j->reason, sizeof j->reason, "Exited with code %d", exit_code);
    }

    int ok = !j->reason[0] && !sig && exit_code == 0;

    long peak_kb = ru->ru_maxrss;
#ifdef __APPLE__
    peak_kb /= 1024;                    /* macOS reports bytes, Linux KB */
#endif
    if (j->peak_rss_kb > peak_kb) peak_kb = j->peak_rss_kb;   /* §5D: peak RAM of a finished job */
    long cpu_ms = (long)(ru->ru_utime.tv_sec + ru->ru_stime.tv_sec) * 1000 +
                  (long)(ru->ru_utime.tv_usec + ru->ru_stime.tv_usec) / 1000;
    long faults = ru->ru_minflt + ru->ru_majflt;

    if (ok) log_line(tag, "Job %d COMPLETED (exit 0).", j->id);
    else log_line(tag, "Job %d FAILED: %s", j->id, j->reason);

    if (fd >= 0) {
        send_new_output(fd, j, tag);
        check_checkpoint(fd, j, tag);   /* §14: e.g. the one saved on SIGTERM during a migrate */
    }

    /* Clean up before JOB_DONE: once the scheduler hears the job is gone it may
     * start it again at once (migrate, preemption), possibly on another worker
     * on this machine that uses the same /tmp/osn_job_<id>. */
    if (nftw(j->job_dir, rm_entry, 16, FTW_DEPTH | FTW_PHYS) < 0 && errno != ENOENT)
        log_line(tag, "WARNING: Job %d: could not remove %s: %s", j->id, j->job_dir, strerror(errno));

    if (fd >= 0) {
        if (send_msgf(fd, MSG_JOB_DONE,
                      "id=%d state=%s exit=%d sig=%d peak_rss_kb=%ld cpu_ms=%ld faults=%ld\n%s",
                      j->id, ok ? "COMPLETED" : "FAILED", exit_code, sig,
                      peak_kb, cpu_ms, faults, j->reason) < 0)
            log_line(tag, "WARNING: Job %d: failed to send JOB_DONE.", j->id);
    }

    j->used = 0;
    g_count--;
}

void monitor_reap(int sched_fd, const char *tag) {
    char buf[64];
    while (read(g_pipe[0], buf, sizeof buf) > 0) {}
    int st;
    struct rusage ru;
    pid_t pid;
    while ((pid = wait4(-1, &st, WNOHANG, &ru)) > 0) {
        mjob_t *j = find_pid(pid);
        if (j) finish_job(sched_fd, j, st, &ru, tag);
    }
}

/* Take a telemetry sample of every running job (§5D). */
static void sample_all(const char *tag) {
    for (int i = 0; i < MONITOR_MAX_JOBS; i++) {
        mjob_t *j = &g_mjobs[i];
        if (!j->used) continue;
        job_usage_t u;
        if (telemetry_sample(j->pid, &u) < 0) continue;    /* exiting; the reaper takes over */
        j->usage = u;
        j->have_usage = 1;
        if (u.rss_kb > j->peak_rss_kb) j->peak_rss_kb = u.rss_kb;
        /* macOS ignores RLIMIT_AS, so -ram is enforced by watching RSS (§5A).
         * Linux already stops the job through RLIMIT_AS before RSS gets here. */
        if (!j->reason[0] && j->ram_mb > 0 && u.rss_kb > (long)j->ram_mb * 1024) {
            snprintf(j->reason, sizeof j->reason, "Memory limit exceeded (%dMB limit, RSS %ldMB)",
                     j->ram_mb, u.rss_kb / 1024);
            log_line(tag, "Job %d RSS %ldMB is over its %dMB limit, sending SIGKILL.",
                     j->id, u.rss_kb / 1024, j->ram_mb);
            if (kill(-j->pid, SIGKILL) < 0) kill(j->pid, SIGKILL);
        }
    }
}

size_t monitor_heartbeat_lines(char *buf, size_t cap) {
    size_t len = 0;
    for (int i = 0; i < MONITOR_MAX_JOBS && len < cap; i++) {
        mjob_t *j = &g_mjobs[i];
        if (!j->used || !j->have_usage) continue;
        int n = snprintf(buf + len, cap - len, "job=%d rss_kb=%ld cpu_ms=%ld faults=%ld\n",
                         j->id, j->usage.rss_kb, j->usage.cpu_ms, j->usage.faults);
        if (n < 0 || (size_t)n >= cap - len) break;         /* out of room: drop the rest */
        len += (size_t)n;
    }
    return len;
}

void monitor_tick(int sched_fd, const char *tag) {
    long long now = monitor_now_ms();
    for (int i = 0; i < MONITOR_MAX_JOBS; i++) {
        mjob_t *j = &g_mjobs[i];
        if (j->used && j->kill_at_ms && now >= j->kill_at_ms) {
            j->kill_at_ms = 0;
            log_line(tag, "Job %d ignored SIGTERM, sending SIGKILL.", j->id);
            if (kill(-j->pid, SIGKILL) < 0) kill(j->pid, SIGKILL);
        }
        if (!j->used || j->reason[0] || now < j->deadline_ms) continue;
        snprintf(j->reason, sizeof j->reason, "Wall-clock timeout exceeded (%ds limit)", j->time_limit_s);
        log_line(tag, "Job %d hit its %ds wall-clock limit, sending SIGKILL.", j->id, j->time_limit_s);
        if (kill(-j->pid, SIGKILL) < 0) kill(j->pid, SIGKILL);
    }
    if (now >= g_next_tail_ms) {
        sample_all(tag);
        for (int i = 0; i < MONITOR_MAX_JOBS; i++) {
            if (!g_mjobs[i].used || sched_fd < 0) continue;
            send_new_output(sched_fd, &g_mjobs[i], tag);
            check_checkpoint(sched_fd, &g_mjobs[i], tag);   /* §14: every 500 ms */
        }
        g_next_tail_ms = now + MONITOR_TAIL_MS;
    }
}

long long monitor_next_wake_ms(void) {
    long long t = g_next_tail_ms;
    for (int i = 0; i < MONITOR_MAX_JOBS; i++) {
        if (!g_mjobs[i].used) continue;
        if (!g_mjobs[i].reason[0] && g_mjobs[i].deadline_ms < t) t = g_mjobs[i].deadline_ms;
        if (g_mjobs[i].kill_at_ms && g_mjobs[i].kill_at_ms < t) t = g_mjobs[i].kill_at_ms;
    }
    return t;
}

static mjob_t *find_id(int id) {
    for (int i = 0; i < MONITOR_MAX_JOBS; i++)
        if (g_mjobs[i].used && g_mjobs[i].id == id) return &g_mjobs[i];
    return NULL;
}

/* Cancel / preempt (§5C, §10): record the reason first so it overrides the
 * SIGKILL in the final report, then kill the whole process group. */
int monitor_stop_job(int id, const char *reason, const char *tag) {
    mjob_t *j = find_id(id);
    if (!j) return -1;
    if (!j->reason[0]) snprintf(j->reason, sizeof j->reason, "%s", reason && *reason ? reason : "Cancelled");
    log_line(tag, "Job %d stopping: %s", j->id, j->reason);
    if (kill(-j->pid, SIGKILL) < 0) kill(j->pid, SIGKILL);
    return 0;
}

/* Migrate (§14): SIGTERM now, SIGKILL after MONITOR_MIGRATE_GRACE_MS. */
int monitor_migrate_job(int id, const char *tag) {
    mjob_t *j = find_id(id);
    if (!j) return -1;
    if (!j->reason[0]) snprintf(j->reason, sizeof j->reason, "Migrated to another worker");
    log_line(tag, "Job %d migrating: SIGTERM, SIGKILL in %d ms if it keeps running.", j->id, MONITOR_MIGRATE_GRACE_MS);
    if (kill(-j->pid, SIGTERM) < 0) kill(j->pid, SIGTERM);
    j->kill_at_ms = monitor_now_ms() + MONITOR_MIGRATE_GRACE_MS;
    return 0;
}

void monitor_kill_all(const char *tag) {
    for (int i = 0; i < MONITOR_MAX_JOBS; i++) {
        mjob_t *j = &g_mjobs[i];
        if (!j->used) continue;
        log_line(tag, "Killing Job %d (worker shutting down).", j->id);
        if (!j->reason[0]) snprintf(j->reason, sizeof j->reason, "Worker shut down while the job was running");
        if (kill(-j->pid, SIGKILL) < 0) kill(j->pid, SIGKILL);
    }
}
