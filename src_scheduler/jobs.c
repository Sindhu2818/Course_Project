/* Job table (§4A). Jobs are never removed: `status` must work for finished
 * jobs too, so the table only grows. Job N lives at index N - FIRST_JOB_ID. */
#include "scheduler.h"
#include "log.h"
#include <stdlib.h>
#include <string.h>

static job_t **jobs;
static int     njobs, cap;
static int     nqueued;     /* jobs in QUEUED or WAITING, counted against MAX_QUEUED_JOBS */

static int counts_against_queue(job_state_t s) {
    return s == JOB_QUEUED || s == JOB_WAITING;
}

void jobs_init(void) {
    jobs = NULL;
    njobs = cap = nqueued = 0;
}

job_t *job_create(const char *owner, int owner_conn) {
    if (njobs == cap) {
        int ncap = cap ? cap * 2 : 64;
        job_t **n = realloc(jobs, (size_t)ncap * sizeof *n);
        if (!n) return NULL;
        jobs = n;
        cap = ncap;
    }
    job_t *j = calloc(1, sizeof *j);
    if (!j) return NULL;

    j->id = FIRST_JOB_ID + njobs;
    j->state = JOB_QUEUED;
    strncpy(j->owner, owner, MAX_USERNAME_LEN);
    j->owner_conn = owner_conn;
    j->gpu = 0;
    j->submit_ms = j->queued_since_ms = now_ms();

    jobs[njobs++] = j;
    nqueued++;
    return j;
}

job_t *job_find(int id) {
    int i = id - FIRST_JOB_ID;
    return (i >= 0 && i < njobs) ? jobs[i] : NULL;
}

int jobs_count(void)        { return njobs; }
int jobs_queued_count(void) { return nqueued; }

/* §4B: improves by 1 per AGING_INTERVAL_MS spent waiting, never better than 1. */
int job_effective_prio(const job_t *j, long now) {
    long waited = now - j->queued_since_ms;
    int p = j->prio - (int)(waited / AGING_INTERVAL_MS);
    return p < 1 ? 1 : p;
}

int job_state_is_terminal(job_state_t s) {
    return s == JOB_COMPLETED || s == JOB_FAILED ||
           s == JOB_CANCELLED || s == JOB_FAILED_PERMANENT;
}

/* Every state change goes through here so the queue count stays right.
 * Logging and events are added by the caller (§7). */
void job_set_state(job_t *j, job_state_t s) {
    if (counts_against_queue(j->state)) nqueued--;
    if (counts_against_queue(s))        nqueued++;
    if (s == JOB_QUEUED && j->state != JOB_QUEUED) { j->queued_since_ms = now_ms(); j->aged_logged = 0; }
    j->state = s;
    if (job_state_is_terminal(s)) logbuf_finish(j);
}

/* §7: log every job state transition through log_line(). */
void log_job_state_change(const job_t *j, job_state_t from, job_state_t to, const char *detail) {
    if (!j) return;
    if (detail && detail[0]) {
        log_line("SCHEDULER", "Job %d %s -> %s (%s)",
                 j->id, job_state_name(from), job_state_name(to), detail);
    } else {
        log_line("SCHEDULER", "Job %d %s -> %s",
                 j->id, job_state_name(from), job_state_name(to));
    }
}

/* §7, §4D, §13: log every scheduling decision (which worker was chosen, and why). */
void log_sched_decision(const job_t *j, const worker_t *chosen,
                        const worker_t *other, const char *reason) {
    if (!j || !chosen) return;
    if (other && reason && reason[0]) {
        log_line("SCHEDULER", "Job %d -> Worker %d (chosen over %d: %s)",
                 j->id, chosen->id, other->id, reason);
    } else if (other) {
        log_line("SCHEDULER", "Job %d -> Worker %d (chosen over %d: CPU %d%% vs %d%%)",
                 j->id, chosen->id, other->id, chosen->cpu_pct, other->cpu_pct);
    } else if (reason && reason[0]) {
        log_line("SCHEDULER", "Job %d -> Worker %d (%s)",
                 j->id, chosen->id, reason);
    } else {
        log_line("SCHEDULER", "Job %d -> Worker %d (free: %d/%d cores, %d/%dMB RAM, %d/%d GPU)",
                 j->id, chosen->id, chosen->free_cores, chosen->cores,
                 chosen->free_ram_mb, chosen->ram_mb, chosen->free_gpu, chosen->gpu);
    }
}

void jobs_free_all(void) {
    for (int i = 0; i < njobs; i++) {
        free(jobs[i]->deps);
        free(jobs[i]->ckpt_data);
        logbuf_free(jobs[i]->log);
        free(jobs[i]);
    }
    free(jobs);
    jobs_init();
}
