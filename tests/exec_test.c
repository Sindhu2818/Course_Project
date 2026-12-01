/* Unit test for the worker job runner (src_worker/exec.c, §5A/§5B).
 *
 * Builds real MSG_ASSIGN_JOB payloads, stages them with cache.c, runs them with
 * exec_start_job() and checks exit status and output.log. Also samples a
 * running job with telemetry.c (§5D).
 *
 *   make exec_test progs && ./exec_test          # as a normal user
 *   make exec_test progs && sudo ./exec_test     # also checks the privilege drop
 *
 * Linux without sudo: a user namespace gives the same root -> nobody check
 * (needs a /etc/subuid entry; maps nobody to your first subordinate uid/gid):
 *   S=$(awk -F: -v u=$USER '$1==u{print $2}' /etc/subuid)
 *   SUDO_USER=$USER unshare --map-users=0:$(id -u):1 --map-users=65534:$S:1 \
 *       --map-groups=0:$(id -g):1 --map-groups=65534:$S:1 --setuid 0 --setgid 0 ./exec_test
 *
 * Run from the repo root (it reads the programs in tests/progs).
 */
#define _XOPEN_SOURCE 700
#define _DEFAULT_SOURCE
#include "worker.h"
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <pwd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static int failures = 0;

#define CHECK(cond, ...) do { \
    if (cond) printf("  ok    "); else { printf("  FAIL  "); failures++; } \
    printf(__VA_ARGS__); printf("\n"); } while (0)

static int rm_entry(const char *p, const struct stat *sb, int flag, struct FTW *ftw) {
    (void)sb; (void)ftw;
    return flag == FTW_DP ? rmdir(p) : unlink(p);
}

static char *read_file(const char *path, size_t *len_out) {
    FILE *f = fopen(path, "rb");
    if (!f) return NULL;
    fseek(f, 0, SEEK_END);
    long n = ftell(f);
    fseek(f, 0, SEEK_SET);
    char *buf = malloc((size_t)(n > 0 ? n : 0) + 1);
    size_t got = n > 0 ? fread(buf, 1, (size_t)n, f) : 0;
    buf[got] = '\0';
    fclose(f);
    if (len_out) *len_out = got;
    return buf;
}

static long long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Runs one job; returns the waitpid() status and fills log (malloc'd). The job
 * is SIGKILLed after time_s seconds of wall-clock time. With peak != NULL,
 * samples the running job every 100 ms and keeps the largest figures seen
 * (*nsamples counts the successful samples). */
static int run_job_sampled(int id, const char *cmd, int path_cmd, int ram, int time_s, char **log,
                           job_usage_t *peak, int *nsamples) {
    size_t bin_len = 0;
    char *bin = NULL;
    if (!path_cmd) {
        bin = read_file(cmd, &bin_len);
        if (!bin) { fprintf(stderr, "cannot read %s (run `make progs` from the repo root)\n", cmd); exit(2); }
    }
    char hdr[PATH_MAX + 256];
    int hl = snprintf(hdr, sizeof hdr,
                      "id=%d cores=1 ram=%d gpu=0 time=%d path_cmd=%d cached=0 hash=- cmd=%s\n",
                      id, ram, time_s, path_cmd, cmd);
    msg_t m = { .type = MSG_ASSIGN_JOB, .len = (uint32_t)(hl + bin_len) };
    m.payload = malloc(m.len + 1);
    memcpy(m.payload, hdr, (size_t)hl);
    if (bin_len) memcpy(m.payload + hl, bin, bin_len);
    m.payload[m.len] = '\0';
    free(bin);

    worker_job_spec_t spec;
    if (worker_parse_assign_job(&m, &spec) < 0 || worker_stage_job_binary(&spec) < 0) {
        fprintf(stderr, "job %d: parse/stage failed\n", id);
        exit(2);
    }
    pid_t pid = exec_start_job(&spec);
    if (pid < 0) { perror("exec_start_job"); exit(2); }
    int st = 0;
    if (peak) { memset(peak, 0, sizeof *peak); *nsamples = 0; }
    /* Wall-clock deadline, as in monitor.c: macOS ignores RLIMIT_AS, so
     * without it mem_leak would grow until the machine runs out of memory. */
    long long deadline = now_ms() + (long long)time_s * 1000;
    for (;;) {
        pid_t r = waitpid(pid, &st, WNOHANG);
        if (r == pid || (r < 0 && errno != EINTR)) break;
        if (now_ms() >= deadline && kill(-pid, SIGKILL) < 0) kill(pid, SIGKILL);
        job_usage_t u;
        if (peak && telemetry_sample(pid, &u) == 0) {
            (*nsamples)++;
            if (u.rss_kb > peak->rss_kb) peak->rss_kb = u.rss_kb;
            if (u.cpu_ms > peak->cpu_ms) peak->cpu_ms = u.cpu_ms;
            if (u.faults > peak->faults) peak->faults = u.faults;
        }
        nanosleep(&(struct timespec){ 0, 100 * 1000000L }, NULL);
    }

    char lp[PATH_MAX + 32];
    snprintf(lp, sizeof lp, "%s/%s", spec.job_dir, EXEC_OUTPUT_LOG);
    *log = read_file(lp, NULL);
    if (!*log) *log = strdup("");

    if (nftw(spec.job_dir, rm_entry, 16, FTW_DEPTH | FTW_PHYS) < 0 && errno != ENOENT)
        fprintf(stderr, "cleanup of %s failed\n", spec.job_dir);
    free(m.payload);
    return st;
}

static int run_job(int id, const char *cmd, int path_cmd, int ram, int time_s, char **log) {
    return run_job_sampled(id, cmd, path_cmd, ram, time_s, log, NULL, NULL);
}

static int exited(int st, int code) { return WIFEXITED(st) && WEXITSTATUS(st) == code; }

/* cache.c asks the worker's monitor which binaries are in use; no jobs run here. */
int monitor_hash_in_use(const char *hash) { (void)hash; return 0; }

int main(void) {
    if (exec_init() < 0) return 2;
    int root = exec_is_root();
    int base = 900000 + (int)(getpid() % 10000) * 10;   /* job ids unlikely to clash */
    char *log;
    int st;

    printf("exec_test (%s)\n", root ? "root: privilege drop checked" : "not root: privilege drop skipped");

    st = run_job(base + 1, "ls", 1, 256, 5, &log);
    CHECK(exited(st, 0), "PATH command 'ls' exits 0");
    CHECK(strstr(log, EXEC_OUTPUT_LOG) != NULL, "ls ran inside the job dir (lists output.log)");
    free(log);

    st = run_job(base + 2, "tests/progs/hello", 0, 256, 5, &log);
    CHECK(exited(st, 0), "transferred binary exits 0");
    CHECK(strstr(log, "Hello from OSN job") != NULL, "its stdout went to output.log");
    free(log);

    st = run_job(base + 3, "osn_no_such_command", 1, 256, 5, &log);
    CHECK(exited(st, 127), "unknown command exits 127 (got %s %d)",
          WIFEXITED(st) ? "exit" : "signal", WIFEXITED(st) ? WEXITSTATUS(st) : WTERMSIG(st));
    CHECK(strstr(log, "osn_no_such_command") != NULL, "the execvp error went to output.log");
    free(log);

    st = run_job(base + 4, "tests/progs/infinite_loop", 0, 256, 1, &log);
    CHECK(WIFSIGNALED(st) && (WTERMSIG(st) == SIGXCPU || WTERMSIG(st) == SIGKILL),
          "RLIMIT_CPU stops a busy loop after 1 s CPU (signal %d)", WIFSIGNALED(st) ? WTERMSIG(st) : 0);
    free(log);

#ifndef __APPLE__
    st = run_job(base + 5, "tests/progs/mem_leak", 0, 64, 10, &log);
    CHECK(!exited(st, 0), "RLIMIT_AS stops mem_leak at -ram 64 (status 0x%x)", st);
    free(log);
#endif

    /* §5D: a leaking job's RSS and page faults are visible while it runs (as
     * nobody under sudo, read by the root worker). mem_leak stops itself at the
     * -ram limit; 16 MB per 500 ms gives several samples. */
    {
        job_usage_t pk;
        int ns;
        st = run_job_sampled(base + 9, "tests/progs/mem_leak", 0, 128, 10, &log, &pk, &ns);
        CHECK(ns >= 5, "telemetry sampled the running job %d times", ns);
        CHECK(pk.rss_kb > 48 * 1024, "telemetry saw RSS climb to %ld MB", pk.rss_kb / 1024);
        CHECK(pk.faults > 1000, "telemetry saw %ld page faults", pk.faults);
        free(log);
        st = run_job_sampled(base + 10, "tests/progs/infinite_loop", 0, 64, 1, &log, &pk, &ns);
        CHECK(pk.cpu_ms >= 500, "telemetry saw %ld ms CPU time on a busy loop", pk.cpu_ms);
        free(log);
    }

    st = run_job(base + 6, "tests/progs/sleeper", 0, 256, 5, &log);
    CHECK(!WIFSIGNALED(st), "sleeper is not killed by the limits");
    free(log);

    if (root) {
        struct passwd *pw = getpwnam(EXEC_JOB_USER);
        /* macOS nobody is uid -2; its id(1) prints that as 4294967294. */
        char want[32], want_s[32];
        snprintf(want, sizeof want, "uid=%u(", (unsigned)pw->pw_uid);
        snprintf(want_s, sizeof want_s, "uid=%d(", (int)pw->pw_uid);
        st = run_job(base + 7, "id", 1, 256, 5, &log);
        CHECK(strstr(log, want) || strstr(log, want_s), "job runs as %s (uid %u): %.40s",
              EXEC_JOB_USER, (unsigned)pw->pw_uid, log);
        free(log);

        st = run_job(base + 8, "tests/progs/writes_home", 0, 256, 5, &log);
        CHECK(strstr(log, "Permission denied") != NULL, "writes_home gets Permission denied");
        free(log);
    }

    printf(failures ? "%d check(s) FAILED\n" : "all checks passed\n", failures);
    return failures ? 1 : 0;
}
