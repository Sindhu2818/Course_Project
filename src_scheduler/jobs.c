/* Job table (§4A). Jobs are never removed: `status` must work for finished
 * jobs too, so the table only grows. Job N lives at index N - FIRST_JOB_ID. */
#include "scheduler.h"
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

/* Every state change goes through here so the queue count stays right.
 * Logging and events are added by the caller (§7). */
void job_set_state(job_t *j, job_state_t s) {
    if (counts_against_queue(j->state)) nqueued--;
    if (counts_against_queue(s))        nqueued++;
    if (s == JOB_QUEUED && j->state != JOB_QUEUED) j->queued_since_ms = now_ms();
    j->state = s;
}

void jobs_free_all(void) {
    for (int i = 0; i < njobs; i++) {
        free(jobs[i]->deps);
        free(jobs[i]->ckpt_data);
        /* jobs[i]->log is owned by logbuf.c once it exists */
        free(jobs[i]);
    }
    free(jobs);
    jobs_init();
}
