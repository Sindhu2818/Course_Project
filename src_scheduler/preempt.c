/* Preemption (§10). A priority-1 job that finds no worker at step 4 of the pass
 * may kill running jobs that were submitted preemptible and have a lower priority.
 *
 *   - Victims: lowest priority first (3 before 2), newest first among equals,
 *     and only as many as it takes to make room on a single worker.
 *   - The worker with the fewest victims wins; ties go to the lower worker ID.
 *   - A victim costs no attempt: it goes RUNNING -> QUEUED once the worker
 *     reports the kill, and the scheduler skips it until the priority-1 job has
 *     started (or been cancelled or failed).
 *   - The freed room is held on the worker for the priority-1 job, so another
 *     job cannot slip into it while the victims are still dying.
 */
#include "scheduler.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TAG "SCHEDULER"
#define PREEMPT_REASON "preempted"

/* Worst victim first: lower priority (bigger number), then newer start, then id. */
static int cmp_victim(const void *a, const void *b) {
    const job_t *x = *(job_t *const *)a, *y = *(job_t *const *)b;
    if (x->prio != y->prio) return y->prio - x->prio;
    if (x->start_ms != y->start_ms) return x->start_ms < y->start_ms ? 1 : -1;
    return y->id - x->id;
}

static int holder_exists(const job_t *p) {
    for (int i = 0; i < workers_count(); i++)
        if (worker_find(FIRST_WORKER_ID + i)->held_for_job == p->id) return 1;
    return 0;
}

/* Victims on w that would make room for p: fills out[], returns the count, or
 * -1 if even every eligible job on w is not enough. */
static int plan_for_worker(const worker_t *w, const job_t *p, job_t **out, int cap) {
    if (w->state != WORKER_ALIVE || w->conn < 0 || w->held_for_job) return -1;
    if (w->cores < p->cores || w->ram_mb < p->ram_mb || w->gpu < p->gpu) return -1;

    int n = 0;
    for (int id = FIRST_JOB_ID; id < FIRST_JOB_ID + jobs_count() && n < cap; id++) {
        job_t *v = job_find(id);
        if (v && v->state == JOB_RUNNING && v->worker_id == w->id && v->preemptible
            && v->prio > p->prio && !v->preempted_for)
            out[n++] = v;
    }
    qsort(out, (size_t)n, sizeof *out, cmp_victim);

    int fc = w->free_cores, fr = w->free_ram_mb, fg = w->free_gpu;
    for (int k = 0; k < n; k++) {
        fc += out[k]->cores; fr += out[k]->ram_mb; fg += out[k]->gpu;
        if (fc >= p->cores && fr >= p->ram_mb && fg >= p->gpu) return k + 1;
    }
    return -1;
}

int preempt_try(job_t *p) {
    if (p->prio != 1 || holder_exists(p)) return 0;

    int cap = jobs_count();
    job_t **cur = malloc((size_t)(cap ? cap : 1) * sizeof *cur);
    job_t **best = malloc((size_t)(cap ? cap : 1) * sizeof *best);
    if (!cur || !best) { free(cur); free(best); return 0; }

    worker_t *bw = NULL;
    int bn = 0;
    for (int i = 0; i < workers_count(); i++) {
        worker_t *w = worker_find(FIRST_WORKER_ID + i);
        int n = plan_for_worker(w, p, cur, cap);
        if (n > 0 && (!bw || n < bn)) {
            bw = w; bn = n;
            memcpy(best, cur, (size_t)n * sizeof *cur);
        }
    }

    if (bw) {
        char list[256] = "";
        for (int k = 0; k < bn; k++) {
            size_t len = strlen(list);
            snprintf(list + len, sizeof list - len, "%sJob %d (prio %d)", k ? ", " : "", best[k]->id, best[k]->prio);
        }
        log_line(TAG, "Job %d (priority 1) preempts %s on Worker %d", p->id, list, bw->id);
        bw->held_for_job = p->id;
        bw->held_cores = p->cores;
        bw->held_ram_mb = p->ram_mb;
        bw->held_gpu = p->gpu;
        conn_t *c = conn_find(bw->conn);
        for (int k = 0; k < bn; k++) {
            job_t *v = best[k];
            v->preempted_for = p->id;
            if (c) conn_sendf(c, MSG_CANCEL_JOB, "%d %s", v->id, PREEMPT_REASON);
            notify_owner(v, "Job %d is being preempted by priority-1 Job %d on Worker %d; it will be re-queued.",
                         v->id, p->id, bw->id);
        }
    }
    free(cur);
    free(best);
    return bw != NULL;
}

/* The worker reported a preempted victim's kill: back to QUEUED, no attempt used. */
void preempt_requeue_victim(job_t *v) {
    int by = v->preempted_for;
    job_set_state(v, JOB_QUEUED);
    log_job_state_change(v, JOB_RUNNING, JOB_QUEUED, "preempted, no attempt used");
    v->worker_id = 0;
    v->rss_kb = 0;
    v->have_telemetry = 0;
    v->nomatch_logged = 0;
    v->reason[0] = '\0';
    v->exit_code = 0;
    v->term_signal = 0;
    if (v->ckpt_seq > 0)                    /* §14: it picks up from its last checkpoint */
        notify_owner(v, "Job %d PREEMPTED by priority-1 Job %d, re-queued (no attempt used); it resumes from checkpoint #%d.",
                     v->id, by, v->ckpt_seq);
    else
        notify_owner(v, "Job %d PREEMPTED by priority-1 Job %d, re-queued (no attempt used).", v->id, by);
}

/* A victim waits while its priority-1 job is still queued; once that job has
 * started, finished or been cancelled the hold ends. Returns 1 to skip v. */
int preempt_victim_blocked(job_t *v) {
    if (!v->preempted_for) return 0;
    const job_t *p = job_find(v->preempted_for);
    if (p && (p->state == JOB_QUEUED || p->state == JOB_WAITING)) return 1;
    v->preempted_for = 0;
    return 0;
}

/* Drop room reserved for a priority-1 job that is no longer waiting for it. */
void preempt_sweep_holds(void) {
    for (int i = 0; i < workers_count(); i++) {
        worker_t *w = worker_find(FIRST_WORKER_ID + i);
        if (!w->held_for_job) continue;
        const job_t *p = job_find(w->held_for_job);
        if (p && p->state == JOB_QUEUED && w->state != WORKER_DEAD) continue;
        if (p && p->state != JOB_QUEUED)
            log_line(TAG, "Hold on Worker %d released: Job %d is %s", w->id, p->id, job_state_name(p->state));
        else
            log_line(TAG, "Hold on Worker %d released", w->id);
        w->held_for_job = w->held_cores = w->held_ram_mb = w->held_gpu = 0;
        g_pass_wanted = 1;
    }
}
