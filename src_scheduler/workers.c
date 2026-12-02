/* Worker table (§2B, §4C). A reconnecting worker registers again under a new
 * ID, so entries are never reused; a gone worker just stays DEAD.
 * Worker N lives at index N - FIRST_WORKER_ID. */
#include "scheduler.h"
#include "log.h"
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static worker_t **workers;
static int        nworkers, cap;

void workers_init(void) {
    workers = NULL;
    nworkers = cap = 0;
}

worker_t *worker_add(int conn, const char *addr, int cores, int ram_mb, int gpu) {
    if (nworkers == cap) {
        int ncap = cap ? cap * 2 : 16;
        worker_t **n = realloc(workers, (size_t)ncap * sizeof *n);
        if (!n) return NULL;
        workers = n;
        cap = ncap;
    }
    worker_t *w = calloc(1, sizeof *w);
    if (!w) return NULL;

    w->id = FIRST_WORKER_ID + nworkers;
    w->conn = conn;
    strncpy(w->addr, addr ? addr : "?", sizeof w->addr - 1);
    w->state = WORKER_ALIVE;
    w->cores = w->free_cores = cores;
    w->ram_mb = w->free_ram_mb = ram_mb;
    w->gpu = w->free_gpu = gpu;
    w->last_hb_ms = now_ms();

    workers[nworkers++] = w;
    return w;
}

worker_t *worker_find(int id) {
    int i = id - FIRST_WORKER_ID;
    return (i >= 0 && i < nworkers) ? workers[i] : NULL;
}

int workers_count(void) { return nworkers; }

/* §4B match step: only ALIVE workers with enough free cores, RAM and GPUs. */
int worker_fits(const worker_t *w, const job_t *j) {
    /* §10: room freed by preempted victims is reserved for the priority-1 job. */
    int hc = 0, hr = 0, hg = 0;
    if (w->held_for_job && w->held_for_job != j->id) {
        hc = w->held_cores; hr = w->held_ram_mb; hg = w->held_gpu;
    }
    return w->state == WORKER_ALIVE
        && w->free_cores  - hc >= j->cores
        && w->free_ram_mb - hr >= j->ram_mb
        && w->free_gpu    - hg >= j->gpu;
}

void worker_allocate(worker_t *w, const job_t *j) {
    w->free_cores  -= j->cores;
    w->free_ram_mb -= j->ram_mb;
    w->free_gpu    -= j->gpu;
    w->njobs++;
}

void worker_release(worker_t *w, const job_t *j) {
    w->free_cores  += j->cores;
    w->free_ram_mb += j->ram_mb;
    w->free_gpu    += j->gpu;
    if (w->njobs > 0) w->njobs--;
    /* never hand back more than the worker advertised */
    if (w->free_cores  > w->cores)  w->free_cores  = w->cores;
    if (w->free_ram_mb > w->ram_mb) w->free_ram_mb = w->ram_mb;
    if (w->free_gpu    > w->gpu)    w->free_gpu    = w->gpu;
}

/* §7: log every worker state transition through log_line(). */
void worker_set_state(worker_t *w, worker_state_t s, const char *reason) {
    if (!w || w->state == s) return;
    worker_state_t prev = w->state;
    w->state = s;
    if (prev == WORKER_SUSPECTED && s == WORKER_ALIVE) {
        if (reason && reason[0])
            log_line("SCHEDULER", "Worker %d SUSPECTED -> ALIVE (%s)", w->id, reason);
        else
            log_line("SCHEDULER", "Worker %d SUSPECTED -> ALIVE", w->id);
    } else if (reason && reason[0]) {
        log_line("SCHEDULER", "Worker %d -> %s (%s)", w->id, worker_state_name(s), reason);
    } else {
        log_line("SCHEDULER", "Worker %d -> %s", w->id, worker_state_name(s));
    }
}

/* §3: warn every active client session whose user owns a job currently RUNNING on w. */
void worker_notify_job_owners(const worker_t *w, const char *fmt, ...) {
    if (!w) return;
    char text[1024];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(text, sizeof text, fmt, ap);
    va_end(ap);

    for (int i = 0; i < conn_count(); i++) {
        conn_t *c = conn_at(i);
        if (c->kind != CONN_CLIENT) continue;
        for (int id = FIRST_JOB_ID; id < FIRST_JOB_ID + jobs_count(); id++) {
            const job_t *j = job_find(id);
            if (j && j->state == JOB_RUNNING && j->worker_id == w->id &&
                !strcmp(j->owner, c->user)) {
                conn_sendf(c, MSG_EVENT, "%s", text);
                break;  /* send once per client session even if it has several jobs on w */
            }
        }
    }
}

/* §4C: a worker is DEAD, so every job RUNNING on it is LOST. Each loss costs an
 * attempt: below MAX_ATTEMPTS the job goes back to QUEUED (it keeps its place
 * in FIFO order and its priority, and re-queueing bypasses MAX_QUEUED_JOBS
 * because only submit checks the cap); at MAX_ATTEMPTS it is FAILED_PERMANENT. */
void worker_rescue_jobs(worker_t *w) {
    for (int id = FIRST_JOB_ID; id < FIRST_JOB_ID + jobs_count(); id++) {
        job_t *j = job_find(id);
        if (!j || j->state != JOB_RUNNING || j->worker_id != w->id) continue;

        j->attempts++;
        j->migrating = 0;                   /* a migrate in flight just becomes a normal rescue */
        job_set_state(j, JOB_LOST);
        log_job_state_change(j, JOB_RUNNING, JOB_LOST, "Worker died");
        j->worker_id = 0;
        j->rss_kb = 0;
        j->have_telemetry = 0;
        j->nomatch_logged = 0;
        worker_release(w, j);

        if (j->attempts >= MAX_ATTEMPTS) {
            snprintf(j->reason, sizeof j->reason, "Worker %d died; retry limit of %d attempts reached",
                     w->id, MAX_ATTEMPTS);
            j->end_ms = now_ms();
            job_set_state(j, JOB_FAILED_PERMANENT);
            log_job_state_change(j, JOB_LOST, JOB_FAILED_PERMANENT, j->reason);
            notify_owner(j, "Job %d FAILED_PERMANENT. Reason: %s.", j->id, j->reason);
            deps_on_job_state(j);
        } else {
            job_set_state(j, JOB_QUEUED);
            log_job_state_change(j, JOB_LOST, JOB_QUEUED, "re-queued");
            if (j->ckpt_seq > 0)            /* §14: picks up from its last checkpoint */
                notify_owner(j, "Job %d LOST (Worker %d is DEAD), re-queued (attempt %d of %d used); it resumes from checkpoint #%d.",
                             j->id, w->id, j->attempts, MAX_ATTEMPTS, j->ckpt_seq);
            else
                notify_owner(j, "Job %d LOST (Worker %d is DEAD), re-queued (attempt %d of %d used).",
                             j->id, w->id, j->attempts, MAX_ATTEMPTS);
        }
    }
    g_pass_wanted = 1;
}

/* §4C: run once per scheduling tick. A miss is one full heartbeat period (plus
 * a little grace) without a heartbeat. 1 miss -> SUSPECTED, 3 -> DEAD, and a DEAD
 * worker's connection is closed so a late heartbeat can't revive it; it must
 * register again under a new ID. ALIVE, SUSPECTED and DRAINING workers are timed (a silent DRAINING one goes
 * straight to DEAD and its jobs are rescued). */
void workers_check_heartbeats(long now) {
    for (int i = 0; i < nworkers; i++) {
        worker_t *w = workers[i];
        if (w->state != WORKER_ALIVE && w->state != WORKER_SUSPECTED && w->state != WORKER_DRAINING) continue;
        long late = now - w->last_hb_ms - HEARTBEAT_GRACE_MS;
        w->missed_hb = late < 0 ? 0 : (int)(late / HEARTBEAT_MS);

        if (w->missed_hb >= DEAD_AFTER_MISSES) {
            char why[64];
            snprintf(why, sizeof why, "%d heartbeats missed", w->missed_hb);
            worker_set_state(w, WORKER_DEAD, why);
            worker_notify_job_owners(w, "WARNING: Worker %d DEAD.", w->id);
            worker_rescue_jobs(w);
            conn_t *c = conn_find(w->conn);
            if (c) c->dead = 1;
        } else if (w->missed_hb >= SUSPECT_AFTER_MISSES && w->state == WORKER_ALIVE) {  /* DRAINING stays DRAINING until DEAD */
            worker_set_state(w, WORKER_SUSPECTED, "heartbeat missed");
            worker_notify_job_owners(w, "WARNING: Worker %d SUSPECTED (missed heartbeat).", w->id);
        }
    }
}

/* §13: binaries this worker has cached, as last reported by MSG_CACHE_HAVE. */
int worker_has_hash(const worker_t *w, const char *hash) {
    for (int i = 0; i < w->nhashes; i++)
        if (!strcmp(w->hashes[i], hash)) return 1;
    return 0;
}

void worker_forget_hash(worker_t *w, const char *hash) {
    for (int i = 0; i < w->nhashes; i++)
        if (!strcmp(w->hashes[i], hash)) {
            memmove(w->hashes[i], w->hashes[w->nhashes - 1], HASH_HEX_LEN + 1);
            w->nhashes--;
            return;
        }
}

/* Replace the list with the blank-separated hashes in list. Returns the count, -1 on OOM. */
int worker_set_hashes(worker_t *w, const char *list) {
    free(w->hashes);
    w->hashes = NULL;
    w->nhashes = 0;
    size_t cap = strlen(list) / (HASH_HEX_LEN + 1) + 1;
    w->hashes = malloc(cap * sizeof *w->hashes);
    if (!w->hashes) return -1;
    char *copy = strdup(list), *save = NULL;
    if (!copy) return -1;
    for (char *t = strtok_r(copy, " \t\r\n", &save); t && (size_t)w->nhashes < cap; t = strtok_r(NULL, " \t\r\n", &save)) {
        if (strlen(t) != HASH_HEX_LEN || strspn(t, "0123456789abcdef") != HASH_HEX_LEN) continue;
        strcpy(w->hashes[w->nhashes++], t);
    }
    free(copy);
    return w->nhashes;
}

void workers_free_all(void) {
    for (int i = 0; i < nworkers; i++) {
        free(workers[i]->hashes);
        free(workers[i]);
    }
    free(workers);
    workers_init();
}
