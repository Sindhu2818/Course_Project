#ifndef WORKER_H
#define WORKER_H
/*
 * Worker-wide types (§2B). Day 1 skeleton: argument parsing, capacity
 * clamping, scheduler discovery and the stdin admin-command reader.
 * Later days add conn.c, exec.c, monitor.c, cache.c and ckpt.c.
 */
#include <limits.h>
#include <signal.h>
#include <stddef.h>
#include <sys/types.h>
#include "net.h"
#include "protocol.h"

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

#define WORKER_TAG "WORKER"      /* log tag before registration; "WORKER <id>" after */

typedef struct {
    char sched_ip[64];           /* fallback address, only if has_fallback */
    int  sched_port;
    int  has_fallback;
    int  cores;                  /* capacity offered to the scheduler (after clamping) */
    int  ram_mb;
    int  gpu;                    /* plain counter, never clamped */
    int  discovery_port;
} worker_config_t;

extern worker_config_t   g_wcfg;
extern volatile sig_atomic_t g_stop;   /* set by SIGINT/SIGTERM */

/* sysinfo.c: real machine limits (Linux + macOS) */
int       sysinfo_cores(void);       /* sysconf(_SC_NPROCESSORS_ONLN), at least 1 */
long long sysinfo_ram_mb(void);      /* physical RAM in MB, 0 if it cannot be determined */

/* admin.c: non-blocking reader for local admin commands on stdin (§9) */
typedef struct {
    int    fd;                       /* -1 once stdin is closed or unusable */
    char   buf[256];
    size_t len;
    int    discarding;               /* inside an over-long line, skip to the next '\n' */
} admin_reader_t;

typedef void (*admin_handler_fn)(const char *cmd, void *ctx);

void admin_init(admin_reader_t *r, int fd);
int  admin_fd(const admin_reader_t *r);
void admin_close(admin_reader_t *r);
/* Call when poll() reports the fd readable. Reads once, then calls the handler
 * for every complete, non-empty line (trimmed). Never blocks. */
void admin_on_readable(admin_reader_t *r, admin_handler_fn h, void *ctx);

/* cache.c: MSG_ASSIGN_JOB unpacking and writing transferred binary into /tmp/osn_job_<id> (§1, §5A) */
typedef struct {
    int         id;
    int         cores;
    int         ram_mb;
    int         gpu;
    int         time_limit_s;
    int         is_path_cmd;          /* 1 = run cmd directly via execvp; 0 = binary file transferred */
    int         is_cached;            /* 1 = binary already cached on worker (§13) */
    char        hash[65];             /* content hash or "-" */
    char        cmd[PATH_MAX];        /* command or path as submitted */
    char        job_dir[PATH_MAX];    /* "/tmp/osn_job_<id>" */
    char        bin_path[PATH_MAX];   /* "/tmp/osn_job_<id>/<name>" if file written, else "" */
    char        ckpt_dir[PATH_MAX];   /* "<job_dir>/checkpoint", exported as $OSN_CHECKPOINT_DIR (§14) */
    char        exec_arg[PATH_MAX];   /* "./<name>" or cmd to pass to execvp() after chdir(job_dir) */
    const void *bin_data;             /* raw binary bytes inside msg_t payload */
    size_t      bin_len;              /* byte count of bin_data */
} worker_job_spec_t;

int  worker_parse_assign_job(const msg_t *m, worker_job_spec_t *out);
/* 0 = staged. WORKER_STAGE_MISS = the scheduler said "cached" but the file is not here
 * (send MSG_CACHE_MISS and wait for the full file). -1 = failed. */
#define WORKER_STAGE_MISS (-2)
int  worker_stage_job_binary(worker_job_spec_t *spec);

/* Executable cache (§13): <OSN_CACHE_DIR or ./cache>/<sha256 hex>, one file per binary. */
#define CACHE_DIR_ENV "OSN_CACHE_DIR"
int    worker_cache_init(void);                    /* create the directory; -1 = unusable (caching is then off) */
const char *worker_cache_dir(void);
int    worker_cache_has(const char *hash);
/* Blank-separated hashes of every cached binary for MSG_CACHE_HAVE. malloc'd, "" if none. */
char  *worker_cache_hash_list(void);
#define CACHE_SIZE_ENV "OSN_CACHE_SIZE_MB"
#define CACHE_DEFAULT_MB 512
long long worker_cache_limit_bytes(void);

/* ckpt.c: per-job checkpoint directory and restore (§14) */
#define CKPT_ENV    "OSN_CHECKPOINT_DIR"
#define CKPT_SUBDIR "checkpoint"        /* inside the job dir */
#define CKPT_FILE   "state"             /* the one file a job saves its progress in */
void worker_ckpt_receive(const msg_t *m);          /* MSG_CHECKPOINT from the scheduler: keep it for the job */
int  worker_ckpt_prepare(worker_job_spec_t *spec); /* create the dir, place a pending checkpoint */

/* exec.c: fork + execvp a staged job with §5A isolation and §5B output capture */
#define EXEC_JOB_USER      "nobody"     /* unprivileged user every job runs as */
#define EXEC_NPROC_LIMIT   64           /* RLIMIT_NPROC: per user, shared by all jobs (§5A) */
#define EXEC_OUTPUT_LOG    "output.log" /* stdout + stderr, inside the job dir (§5B) */
#define EXEC_SETUP_FAILED  126          /* child exit code when isolation setup failed */

int   exec_init(void);                  /* once at startup: root check, look up nobody. -1 = fatal */
int   exec_is_root(void);
/* Forks the job. Returns the child pid (the job's process group id too), or -1. */
pid_t exec_start_job(const worker_job_spec_t *spec);

/* telemetry.c: live usage of a running process (§5D). Linux /proc, macOS proc_pidinfo. */
typedef struct {
    long rss_kb;                        /* resident memory now */
    long cpu_ms;                        /* user + system CPU time so far */
    long faults;                        /* minor + major page faults so far */
} job_usage_t;

int telemetry_sample(pid_t pid, job_usage_t *out);   /* 0 = ok, -1 = process gone or unreadable */

/* monitor.c: running jobs, wall-clock deadlines, SIGCHLD reaping, output tail, JOB_DONE (§5A, §5B) */
#define MONITOR_MAX_JOBS 256
#define MONITOR_TAIL_MS  500            /* send new output.log bytes this often (§5B); also the telemetry sample period (§5D) */

int       monitor_init(void);           /* SIGCHLD self-pipe; -1 on failure */
int       monitor_fd(void);             /* poll() this for POLLIN, then call monitor_reap() */
int       monitor_count(void);          /* jobs currently running */
int       monitor_has_room(void);
int       monitor_hash_in_use(const char *hash);   /* a running job came from this cached binary (§13) */
int       monitor_add(const worker_job_spec_t *spec, pid_t pid);
void      monitor_reap(int sched_fd, const char *tag);   /* wait4 + final report + cleanup */
void      monitor_tick(int sched_fd, const char *tag);   /* deadlines + output tail; call every turn */
long long monitor_next_wake_ms(void);   /* earliest deadline or tail time */
long long monitor_now_ms(void);         /* CLOCK_MONOTONIC in ms */
void      monitor_kill_all(const char *tag);
#define MONITOR_MIGRATE_GRACE_MS 2000   /* §14: SIGTERM, then SIGKILL after 2 s */
/* The worker knows why these jobs ended, so the reason beats the signal number (§5E). */
int       monitor_stop_job(int id, const char *reason, const char *tag);   /* cancel / preempt: SIGKILL; -1 = no such job */
int       monitor_migrate_job(int id, const char *tag);                    /* SIGTERM, SIGKILL after the grace period */
/* Append one "job=<id> rss_kb=<n> cpu_ms=<n> faults=<n>\n" line per running job
 * (latest sample) to buf for the heartbeat (§4C, §5D). Returns bytes written. */
size_t    monitor_heartbeat_lines(char *buf, size_t cap);

#endif
