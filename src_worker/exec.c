/* Job runner: fork + execvp with isolation and limits (§5, §5A, §5B).
 *
 * The parent only forks. Everything else happens in the child, in the order
 * §5A gives, before execvp():
 *   1. chdir into /tmp/osn_job_<id> (staged by cache.c) and chown it to nobody
 *   2. setgid, then setuid, to nobody (skipped with a warning when not root)
 *   3. RLIMIT_CPU  = time limit in seconds
 *   4. RLIMIT_AS   = ram limit in bytes
 *   5. RLIMIT_NPROC = EXEC_NPROC_LIMIT
 * and stdout/stderr go to output.log (§5B). system() is never used.
 *
 * Any setup failure in the child is written to output.log and the child exits
 * with EXEC_SETUP_FAILED without running the job. A failed execvp() exits 127
 * ("command not found", §5E).
 */
#include "worker.h"
#include "log.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <grp.h>
#include <pwd.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif

static int   g_is_root = -1;            /* -1 until exec_init() */
static uid_t g_nobody_uid;
static gid_t g_nobody_gid;

int exec_init(void) {
    g_is_root = (geteuid() == 0);
    if (!g_is_root) {
        log_line(WORKER_TAG, "WARNING: not running as root. Jobs will run as the current user "
                             "without dropping privileges (run with sudo for isolation).");
        return 0;
    }
    struct passwd *pw = getpwnam(EXEC_JOB_USER);
    if (!pw) {
        log_line(WORKER_TAG, "ERROR: user '%s' not found; cannot drop privileges for jobs.",
                 EXEC_JOB_USER);
        return -1;
    }
    g_nobody_uid = pw->pw_uid;
    g_nobody_gid = pw->pw_gid;
    return 0;
}

int exec_is_root(void) { return g_is_root == 1; }

/* ---------------------------------------------------------------- child side */

/* Write a setup error into output.log (fd 2 once redirected) and leave. Only
 * async-signal-safe calls after fork(): snprintf on a stack buffer + write. */
static void child_fail(const char *fmt, ...) __attribute__((format(printf, 1, 2), noreturn));
static void child_fail(const char *fmt, ...) {
    char buf[512];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf, sizeof buf - 1, fmt, ap);
    va_end(ap);
    if (n < 0) n = 0;
    if ((size_t)n > sizeof buf - 2) n = (int)sizeof buf - 2;
    buf[n++] = '\n';
    ssize_t w = write(STDERR_FILENO, buf, (size_t)n);
    (void)w;
    _exit(EXEC_SETUP_FAILED);
}

/* chown the job dir and everything inside it, including checkpoint/ (§14). */
static void child_chown_dir(const char *dir) {
    if (chown(dir, g_nobody_uid, g_nobody_gid) < 0)
        child_fail("[worker] chown %s: %s", dir, strerror(errno));
    DIR *d = opendir(dir);
    if (!d) child_fail("[worker] opendir %s: %s", dir, strerror(errno));
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
        char p[PATH_MAX];
        int n = snprintf(p, sizeof p, "%s/%s", dir, e->d_name);
        if (n < 0 || (size_t)n >= sizeof p) continue;
        struct stat st;
        if (lstat(p, &st) == 0 && S_ISDIR(st.st_mode)) { child_chown_dir(p); continue; }
        if (lchown(p, g_nobody_uid, g_nobody_gid) < 0)
            child_fail("[worker] chown %s: %s", p, strerror(errno));
    }
    closedir(d);
}

static void child_setrlimit(int res, rlim_t soft, rlim_t hard, const char *name) {
    struct rlimit rl = { soft, hard };
    if (setrlimit(res, &rl) == 0) return;
#ifdef __APPLE__
    /* macOS does not enforce RLIMIT_AS (§5A); the RSS watchdog covers it later. */
    if (res == RLIMIT_AS) return;
#endif
    child_fail("[worker] setrlimit(%s): %s", name, strerror(errno));
}

static void run_child(const worker_job_spec_t *spec) __attribute__((noreturn));
static pid_t g_worker_pid;            /* set before fork(), read by the child */

static void run_child(const worker_job_spec_t *spec) {
    /* §5B first, so every later error lands in output.log, not the worker terminal. */
    char log_path[PATH_MAX];
    int n = snprintf(log_path, sizeof log_path, "%s/%s", spec->job_dir, EXEC_OUTPUT_LOG);
    if (n < 0 || (size_t)n >= sizeof log_path) _exit(EXEC_SETUP_FAILED);
    int fd = open(log_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) _exit(EXEC_SETUP_FAILED);
    int devnull = open("/dev/null", O_RDONLY);
    if (devnull >= 0) { dup2(devnull, STDIN_FILENO); if (devnull > 2) close(devnull); }
    if (dup2(fd, STDOUT_FILENO) < 0 || dup2(fd, STDERR_FILENO) < 0) _exit(EXEC_SETUP_FAILED);
    if (fd > 2) close(fd);

    /* Don't let the job inherit the worker's signal handlers' effects. */
    signal(SIGINT, SIG_DFL);
    signal(SIGTERM, SIG_DFL);
    signal(SIGPIPE, SIG_DFL);
    signal(SIGCHLD, SIG_DFL);
    sigset_t none;
    sigemptyset(&none);
    sigprocmask(SIG_SETMASK, &none, NULL);
    setpgid(0, 0);                      /* own process group, so a kill reaches its children */

    /* Step 1: own working directory, owned by nobody. */
    if (chdir(spec->job_dir) < 0)
        child_fail("[worker] chdir %s: %s", spec->job_dir, strerror(errno));

    /* Step 2: drop privileges, group first. Never run the job if this fails. */
    if (g_is_root == 1) {
        child_chown_dir(spec->job_dir);
        if (setgroups(0, NULL) < 0)
            child_fail("[worker] setgroups: %s", strerror(errno));
        if (setgid(g_nobody_gid) < 0)
            child_fail("[worker] setgid(%d): %s", (int)g_nobody_gid, strerror(errno));
        if (setuid(g_nobody_uid) < 0)
            child_fail("[worker] setuid(%d): %s", (int)g_nobody_uid, strerror(errno));
        if (setuid(0) == 0)             /* must not be able to get root back */
            child_fail("[worker] privilege drop did not stick");
    }

#ifdef __linux__
    /* A worker that is killed outright (kill -9, OOM) can't stop its jobs, and an
     * orphan would keep writing into /tmp/osn_job_<id> while the scheduler reruns
     * the job elsewhere, maybe on another worker on this machine (§4C, §14). So
     * the job dies with the worker. Set after setuid, which clears it; the
     * getppid() check covers a worker that died before prctl() ran. */
    if (prctl(PR_SET_PDEATHSIG, SIGKILL) < 0)
        child_fail("[worker] prctl(PR_SET_PDEATHSIG): %s", strerror(errno));
    if (getppid() != g_worker_pid) _exit(EXEC_SETUP_FAILED);
#endif

    /* Steps 3-5: limits. */
    /* Hard CPU limit one second above soft: the kernel sends SIGXCPU first, so
     * monitor.c can tell a CPU-limit kill apart and report it as a timeout. */
    rlim_t cpu = (rlim_t)spec->time_limit_s;
    child_setrlimit(RLIMIT_CPU, cpu, cpu + 1, "RLIMIT_CPU");
    /* Give RLIMIT_AS 32 MB of headroom above -ram so jobs that ignore malloc()==NULL
     * (like sample_test/leak) still cross -ram in RSS and get killed by the RSS watchdog
     * with "Memory limit exceeded", while RLIMIT_AS still caps runaway virtual allocations. */
    rlim_t mem = ((rlim_t)spec->ram_mb + 32) * 1024 * 1024;
    child_setrlimit(RLIMIT_AS, mem, mem, "RLIMIT_AS");
    child_setrlimit(RLIMIT_NPROC, (rlim_t)EXEC_NPROC_LIMIT, (rlim_t)EXEC_NPROC_LIMIT, "RLIMIT_NPROC");

    if (spec->ckpt_dir[0]) setenv(CKPT_ENV, spec->ckpt_dir, 1);   /* §14 */

    char *argv[] = { (char *)spec->exec_arg, NULL };
    execvp(argv[0], argv);
    /* Only reached on failure. */
    char buf[PATH_MAX + 64];
    int m = snprintf(buf, sizeof buf, "%s: %s\n", spec->exec_arg, strerror(errno));
    if (m > 0) { ssize_t w = write(STDERR_FILENO, buf, (size_t)m < sizeof buf ? (size_t)m : sizeof buf - 1); (void)w; }
    _exit(127);
}

/* --------------------------------------------------------------- parent side */

pid_t exec_start_job(const worker_job_spec_t *spec) {
    if (!spec || !spec->job_dir[0] || !spec->exec_arg[0] || g_is_root < 0) {
        errno = EINVAL;
        return -1;
    }
    fflush(stdout);
    fflush(stderr);
    g_worker_pid = getpid();
    pid_t pid = fork();
    if (pid < 0) return -1;
    if (pid == 0) run_child(spec);
    setpgid(pid, pid);                  /* also from the parent, to win the race */
    return pid;
}
