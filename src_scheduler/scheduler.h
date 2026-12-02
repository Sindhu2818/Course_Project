#ifndef SCHEDULER_H
#define SCHEDULER_H
/*
 * Scheduler-wide types and tables.
 *
 * The job struct carries every field any later section needs (deps, groups,
 * preemption, cron, caching, checkpoints, telemetry), so nothing frozen has to
 * be reopened later. Fields for unbuilt sections just stay at their defaults.
 */
#include <limits.h>
#include <stddef.h>
#include "protocol.h"

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

/* ---- tunables straight from the spec ---- */
#define MAX_QUEUED_JOBS      1024     /* §4A bounded queue; re-queued jobs bypass it */
#define MAX_ATTEMPTS         3        /* §4C retry limit before FAILED_PERMANENT */
#define AGING_INTERVAL_MS    10000    /* §4B +1 effective priority per 10 s waiting */
#define SCHED_TICK_MS        1000     /* §4A scheduling pass at least once a second */
#define HEARTBEAT_MS         2000     /* §4C worker heartbeat period */
#define SUSPECT_AFTER_MISSES 1        /* §4C ALIVE -> SUSPECTED */
#define DEAD_AFTER_MISSES    3        /* §4C SUSPECTED -> DEAD (~6 s) */
#define HEARTBEAT_GRACE_MS   500      /* slack so a slightly late heartbeat is not a miss */
#define FIRST_WORKER_ID      1001     /* §2B */
#define FIRST_JOB_ID         1
#define HASH_HEX_LEN         64       /* SHA-256 hex digest (§13), see sha256.h */
#define REASON_LEN           160
#define LOG_RING_CAP         (64u * 1024u) /* §6 per-job 64 KB output ring buffer */

typedef enum { ALGO_FIFO, ALGO_PRIORITY } sched_algo_t;

struct logbuf;                        /* §6 per-job output ring buffer, defined in logbuf.c */

typedef struct job {
    int          id;
    job_state_t  state;

    /* owner (§3): events go only to the submitting client */
    char         owner[MAX_USERNAME_LEN + 1];
    int          owner_conn;          /* connection id of the submitter, -1 if gone */

    /* request (§3 submit flags) */
    int          cores;
    int          ram_mb;
    int          gpu;
    int          time_limit_s;
    int          prio;                /* 1 (highest) .. 3 */
    char         binary[PATH_MAX];    /* path as submitted, or bare command name */
    int          is_path_cmd;         /* 1 = found in PATH, no file transfer (§1) */

    /* scheduling (§4) */
    long         submit_ms;           /* submission time: FIFO order and tiebreak */
    long         queued_since_ms;     /* aging baseline (§4B) */
    int          aged_logged;         /* effective priority last logged as "aged" (0 = none since QUEUED) */
    long         start_ms;
    long         end_ms;
    int          worker_id;           /* 0 = not assigned */
    int          attempts;            /* worker-death retries used (§4C) */
    int          exclude_worker;      /* skip this worker if another qualifies (§14), 0 = none */
    int          migrating;           /* MSG_MIGRATE sent; back to QUEUED when the worker reports (§14) */
    int          hash_tried;          /* bin_hash was computed for the §13 tiebreak (or cannot be) */
    int          nomatch_logged;      /* "waiting: no worker" already logged since it last changed */

    /* outcome (§5E) */
    int          exit_code;
    int          term_signal;
    char         reason[REASON_LEN];

    /* dependencies and groups (§8) */
    int         *deps;                /* job ids this one waits on */
    int          ndeps;
    int          group_id;            /* 0 = no group */

    /* preemption (§10) */
    int          preemptible;
    int          preempted_for;       /* victim: id of the priority-1 job it made room for */

    /* cron (§12) */
    int          cron_id;             /* template this copy came from, 0 = not cron */
    int          cron_run;

    /* executable caching (§13) */
    char         bin_hash[HASH_HEX_LEN + 1];

    /* checkpoints (§14): latest one only, numbered by the scheduler from 1 */
    void        *ckpt_data;
    size_t       ckpt_len;
    int          ckpt_seq;            /* 0 = none yet */
    long         ckpt_ms;             /* when it arrived (for the age in `status`) */

    /* live telemetry from heartbeats (§5D) */
    long         rss_kb;
    long         peak_rss_kb;
    long         cpu_ms;
    long         page_faults;
    int          have_telemetry;      /* a heartbeat line or JOB_DONE has filled the above */

    struct logbuf *log;               /* §6 */
} job_t;

typedef struct worker {
    int            id;
    int            conn;              /* connection id, -1 once disconnected */
    char           addr[64];
    worker_state_t state;

    /* capacity as advertised at registration */
    int            cores, ram_mb, gpu;
    /* what is still unallocated */
    int            free_cores, free_ram_mb, free_gpu;

    /* load (§4D), from heartbeats */
    int            cpu_pct;
    int            njobs;

    /* heartbeats (§4C) */
    long           last_hb_ms;
    int            missed_hb;

    /* preemption hold (§10): resources freed by victims, reserved for one job */
    int            held_for_job;      /* 0 = no hold */
    int            held_cores, held_ram_mb, held_gpu;

    /* binaries this worker has cached (§13) */
    char         (*hashes)[HASH_HEX_LEN + 1];
    int            nhashes;
} worker_t;

typedef struct {
    int           port;
    int           discovery_port;
    sched_algo_t  algo;
    int           listen_fd;
} sched_config_t;

extern sched_config_t g_cfg;

/* util */
long        now_ms(void);                       /* monotonic milliseconds */
const char *algo_name(sched_algo_t a);

/* jobs.c: table of every job ever submitted, indexed by id */
void   jobs_init(void);
job_t *job_create(const char *owner, int owner_conn); /* new QUEUED job with the next id, or NULL */
job_t *job_find(int id);                        /* NULL if no such job */
int    jobs_count(void);                        /* total jobs ever created */
int    jobs_queued_count(void);                 /* jobs counted against MAX_QUEUED_JOBS */
int    job_effective_prio(const job_t *j, long now);
int    job_state_is_terminal(job_state_t s);
void   job_set_state(job_t *j, job_state_t s);
void   log_job_state_change(const job_t *j, job_state_t from, job_state_t to, const char *detail);
void   log_sched_decision(const job_t *j, const worker_t *chosen,
                          const worker_t *other, const char *reason);
void   jobs_free_all(void);

/* workers.c: table of every worker ever registered, indexed by id */
void      workers_init(void);
worker_t *worker_add(int conn, const char *addr, int cores, int ram_mb, int gpu);
worker_t *worker_find(int id);
int       workers_count(void);
int       worker_fits(const worker_t *w, const job_t *j); /* ALIVE + enough free resources */
void      worker_allocate(worker_t *w, const job_t *j);
void      worker_release(worker_t *w, const job_t *j);
void      worker_set_state(worker_t *w, worker_state_t s, const char *reason);
void      worker_notify_job_owners(const worker_t *w, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
int       worker_has_hash(const worker_t *w, const char *hash);   /* §13 */
void      worker_forget_hash(worker_t *w, const char *hash);
int       worker_set_hashes(worker_t *w, const char *list);       /* MSG_CACHE_HAVE payload */
void      workers_check_heartbeats(long now); /* §4C: count misses, ALIVE -> SUSPECTED -> DEAD */
void      worker_rescue_jobs(worker_t *w);    /* §4C: RUNNING -> LOST -> QUEUED or FAILED_PERMANENT */
void      workers_free_all(void);

/* conn.c: every open TCP connection, with a non-blocking frame reader and a
 * buffered writer, so one slow or stalled peer never blocks the event loop (§4A). */
typedef enum { CONN_NEW, CONN_CLIENT, CONN_WORKER } conn_kind_t;

typedef struct conn {
    int          id;                  /* unique, never reused; jobs and workers store this */
    int          fd;
    conn_kind_t  kind;
    char         addr[64];            /* peer IP */
    char         user[MAX_USERNAME_LEN + 1];  /* CONN_CLIENT: logged-in name */
    int          worker_id;           /* CONN_WORKER: its worker table id */

    /* incoming frame being assembled */
    unsigned char hdr[6];
    size_t       hdr_got;
    uint16_t     rx_type;
    uint32_t     rx_len;
    char        *rx_body;
    size_t       rx_got;

    /* outgoing bytes not yet accepted by the kernel */
    char        *tx;
    size_t       tx_len, tx_off, tx_cap;

    int          close_after_flush;   /* close once tx is empty (e.g. after an error reply) */
    int          dead;                /* socket failed: destroy at the end of this loop turn */
} conn_t;

conn_t *conn_add(int fd, const char *addr);     /* takes ownership of fd; NULL on failure */
conn_t *conn_find(int id);                      /* NULL if gone */
int     conn_count(void);
conn_t *conn_at(int idx);                       /* 0 <= idx < conn_count() */
int     conn_send(conn_t *c, uint16_t type, const void *payload, uint32_t len); /* queue a frame */
int     conn_sendf(conn_t *c, uint16_t type, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
int     conn_flush(conn_t *c);                  /* write what the kernel takes now; -1 on error */
/* Read what is available; calls on_msg for every complete frame. -1 = peer closed or error. */
int     conn_read(conn_t *c, void (*on_msg)(conn_t *c, uint16_t type, char *payload, uint32_t len));
void    conn_reap(void (*on_close)(conn_t *c)); /* destroy dead / flushed-and-closing conns */
void    conns_free_all(void);

/* logbuf.c: per-job 64 KB output ring buffer and `logs -f` subscriptions (§6) */
void logbuf_append(job_t *j, const char *data, size_t len);
void logbuf_send_snapshot(const struct logbuf *lb, conn_t *c);
int  logbuf_subscribe(job_t *j, int conn_id);
void logbuf_unsubscribe(job_t *j, int conn_id);
void logbuf_unsubscribe_conn(int conn_id);
void logbuf_finish(job_t *j);
void logbuf_free(struct logbuf *lb);

/* handlers.c: message dispatch (§3, §4A, §2B) */
void handle_msg(conn_t *c, uint16_t type, char *payload, uint32_t len);
void handle_close(conn_t *c);                   /* called just before a connection is destroyed */
void notify_owner(const job_t *j, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
void notify_job_running(const job_t *j, int worker_id);
void notify_job_completed(const job_t *j);
void notify_job_failed(const job_t *j);

/* loop.c */
extern int g_pass_wanted;                       /* set when something happened that may start jobs */
int  sched_run(void);                           /* returns exit status */

/* deps.c: §8 job dependencies (-depends-on), groups (-group), WAITING -> QUEUED, cascade cancel */
int  deps_resolve(const char *spec, int **out_ids, int *out_n, char *err, size_t err_cap);
void deps_format_wait_note(const job_t *j, char *buf, size_t cap);
void deps_check_after_submit(job_t *j);
void deps_on_job_state(const job_t *changed);

/* cron.c: §12 recurring (cron) job templates (-every, crons, cancel-cron) */
void crons_init(void);
void crons_free_all(void);
int  cron_register(conn_t *c, int interval_s, int cores, int ram_mb, int gpu,
                   int time_s, int prio, int group_id, int preemptible,
                   int is_path_cmd, const char *binary);
void crons_tick(long now);
void cron_handle_list(conn_t *c);
void cron_handle_cancel(conn_t *c, const char *payload);

/* pass.c: one scheduling pass, order -> match -> choose -> no-match (§4B) */
void schedule_pass(void);

/* preempt.c: §10 preemption of lower-priority jobs by a priority-1 job */
int  preempt_try(job_t *p);                     /* 1 if victims were signalled */
void preempt_requeue_victim(job_t *v);          /* victim's kill reported: RUNNING -> QUEUED */
int  preempt_victim_blocked(job_t *v);          /* 1 while its priority-1 job still waits */
void preempt_sweep_holds(void);                 /* release holds nobody is waiting for */

/* cache.c: binary reading, PATH command detection and MSG_ASSIGN_JOB transfer (§1, §13) */
int  sched_is_bare_cmd(const char *cmd);
int  sched_find_in_path(const char *cmd, char *resolved_out, size_t cap);
int  sched_load_binary(job_t *j, void **data_out, size_t *len_out);
int  sched_send_assign_job(worker_t *w, const job_t *j, const void *bin_data, size_t bin_len);
int  sched_assign_job(worker_t *w, job_t *j);
int  sched_hash_binary(job_t *j);               /* fills j->bin_hash once; 1 if the job has a hash */
void sched_on_cache_miss(worker_t *w, int job_id, const char *hash);   /* §13: resend the full file */

/* ckpt.c: latest checkpoint per job, kept in memory and restored on the next worker (§14) */
#define CKPT_MAX_BYTES (1024u * 1024u)  /* checkpoints are meant to be a few KB */
void ckpt_on_msg(worker_t *w, char *payload, uint32_t len);   /* MSG_CHECKPOINT from a worker */
int  ckpt_send(conn_t *c, const job_t *j);   /* before ASSIGN_JOB; 0 if sent or none, -1 on error */

#endif
