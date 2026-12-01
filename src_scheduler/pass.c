/* The scheduling pass (§4B, "Order of Scheduling Decisions" p.18).
 *
 * One pass, four steps:
 *   1. Order:    QUEUED jobs only. FIFO = submission order. PRIORITY = effective
 *                priority (aged +1 per 10 s queued, floor 1), then older first.
 *   2. Match:    workers that are ALIVE with enough free cores, RAM and GPUs.
 *   3. Choose:   idle over busy, then lower CPU load, then fewer running jobs
 *                (§4D). §13 slots "binary already cached" in after "idle".
 *   4. No match: FIFO stops the pass (the head blocks everything behind it);
 *                PRIORITY moves on to the next job.
 *
 * The pass only reads and updates in-memory tables and queues frames on
 * non-blocking connections, so it never makes a `status` or `nodes` reply wait
 * (§4A). It runs from sched_run() whenever g_pass_wanted is set and at least
 * once per SCHED_TICK_MS.
 *
 * Later sections hook in where p.18 says: the preempted-job hold (§10) and user
 * quota (§11) before Match, DRAINING and migrate exclusion (§9, §14) inside
 * Match, cache preference (§13) inside Choose and preemption (§10) in No match.
 */
#include "scheduler.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TAG "SCHEDULER"

static long pass_now;                   /* one clock reading per pass, so sorting is consistent */

/* ------------------------------------------------------------------ step 1 */

static int cmp_fifo(const void *a, const void *b) {
    const job_t *x = *(job_t *const *)a, *y = *(job_t *const *)b;
    if (x->submit_ms != y->submit_ms) return x->submit_ms < y->submit_ms ? -1 : 1;
    return x->id - y->id;               /* ids grow with submission: exact tiebreak */
}

static int cmp_priority(const void *a, const void *b) {
    const job_t *x = *(job_t *const *)a, *y = *(job_t *const *)b;
    int px = job_effective_prio(x, pass_now), py = job_effective_prio(y, pass_now);
    if (px != py) return px - py;       /* 1 is the highest priority */
    return cmp_fifo(a, b);              /* same effective priority: older first */
}

/* Fills *out with the QUEUED jobs in pass order. Returns the count, -1 on OOM. */
static int ordered_queue(job_t ***out) {
    static job_t **buf;
    static int cap;
    int n = 0;
    for (int id = FIRST_JOB_ID; id < FIRST_JOB_ID + jobs_count(); id++) {
        job_t *j = job_find(id);
        if (!j || j->state != JOB_QUEUED) continue;   /* WAITING etc. are not considered */
        if (n == cap) {
            int ncap = cap ? cap * 2 : 256;
            job_t **nb = realloc(buf, (size_t)ncap * sizeof *nb);
            if (!nb) return -1;
            buf = nb;
            cap = ncap;
        }
        buf[n++] = j;
    }
    qsort(buf, (size_t)n, sizeof *buf, g_cfg.algo == ALGO_FIFO ? cmp_fifo : cmp_priority);
    *out = buf;
    return n;
}

/* ------------------------------------------------------------- steps 2 + 3 */

/* Does a beat b? Tiebreak order from p.18 step 4. When a wins, why gets the
 * deciding rule for the "chosen over" log line (§4D). */
static int better_worker(const worker_t *a, const worker_t *b, char *why, size_t cap) {
    if ((a->njobs == 0) != (b->njobs == 0)) {
        snprintf(why, cap, "idle vs %d running job%s", b->njobs, b->njobs == 1 ? "" : "s");
        return a->njobs == 0;
    }
    /* TODO(Pavan, §13): binary already cached on the worker beats not cached. */
    if (a->cpu_pct != b->cpu_pct) {
        snprintf(why, cap, "CPU %d%% vs %d%%", a->cpu_pct, b->cpu_pct);
        return a->cpu_pct < b->cpu_pct;
    }
    if (a->njobs != b->njobs) {
        snprintf(why, cap, "CPU %d%% vs %d%%, %d vs %d running jobs",
                 a->cpu_pct, b->cpu_pct, a->njobs, b->njobs);
        return a->njobs < b->njobs;
    }
    snprintf(why, cap, "tie, lower worker ID");
    return a->id < b->id;
}

/* §4B match: ALIVE, still connected, enough free cores/RAM/GPU. */
static int qualifies(const worker_t *w, const job_t *j, int skip_id) {
    return w->id != skip_id && w->conn >= 0 && worker_fits(w, j);
}

/* Best qualifying worker other than not_this, or NULL. */
static worker_t *best_worker(const job_t *j, int skip_id, const worker_t *not_this) {
    worker_t *best = NULL;
    char unused[96];
    for (int i = 0; i < workers_count(); i++) {
        worker_t *w = worker_find(FIRST_WORKER_ID + i);
        if (w == not_this || !qualifies(w, j, skip_id)) continue;
        if (!best || better_worker(w, best, unused, sizeof unused)) best = w;
    }
    return best;
}

/* Match + choose. Returns the chosen worker or NULL; *runner_up is the next
 * best qualifying worker (for the log) and *why the rule that separated them. */
static worker_t *choose_worker(const job_t *j, worker_t **runner_up, char *why, size_t cap) {
    why[0] = '\0';
    /* §14: skip the worker a migrated job just left, but only if another qualifies. */
    int skip = 0;
    if (j->exclude_worker && best_worker(j, j->exclude_worker, NULL)) skip = j->exclude_worker;

    worker_t *best = best_worker(j, skip, NULL);
    *runner_up = best ? best_worker(j, skip, best) : NULL;
    if (*runner_up) better_worker(best, *runner_up, why, cap);
    return best;
}

/* ------------------------------------------------------------------ step 4 */

/* Log a job that cannot start once while it waits (reset when it starts),
 * so the 1 s tick does not repeat the same line forever (§7). */
static void log_no_match(job_t *j, int blocks_pass) {
    if (j->nomatch_logged) return;
    j->nomatch_logged = 1;
    log_line(TAG, "Job %d waiting: no ALIVE worker with %d free cores, %dMB RAM, %d GPU%s",
             j->id, j->cores, j->ram_mb, j->gpu,
             blocks_pass ? " (FIFO: jobs behind it wait too)" : "");
}

/* Start j on w. Returns 0 if the job left the queue (started or failed), -1 if
 * it stays QUEUED and the worker should be considered unusable this pass. */
static int start_job(job_t *j, worker_t *w, const worker_t *runner_up, const char *why) {
    log_sched_decision(j, w, runner_up, why);
    worker_allocate(w, j);
    if (sched_assign_job(w, j) == 0) {
        j->nomatch_logged = 0;
        return 0;
    }

    worker_release(w, j);
    if (!conn_find(w->conn)) {
        /* Worker connection vanished between match and send: try again next pass. */
        log_line(TAG, "Job %d stays QUEUED: Worker %d is unreachable", j->id, w->id);
        return -1;
    }
    /* The binary itself could not be prepared (too large, read error): retrying won't help. */
    job_state_t prev = j->state;
    snprintf(j->reason, sizeof j->reason, "Scheduler could not send binary '%.100s'", j->binary);
    j->end_ms = now_ms();
    job_set_state(j, JOB_FAILED);
    log_job_state_change(j, prev, JOB_FAILED, j->reason);
    notify_job_failed(j);
    return 0;
}

/* ------------------------------------------------------------------- pass */

void schedule_pass(void) {
    g_pass_wanted = 0;
    pass_now = now_ms();

    preempt_sweep_holds();
    job_t **q;
    int n = ordered_queue(&q);
    if (n < 0) { log_line(TAG, "Out of memory ordering the queue; pass skipped"); return; }

    for (int i = 0; i < n; i++) {
        job_t *j = q[i];
        if (preempt_victim_blocked(j)) continue;   /* §10: victim waits for its priority-1 job */
        /* TODO(Hitesh, §11): user quota - skip users over 50% of cores when others are waiting. */

        worker_t *runner_up;
        char why[128];
        worker_t *w = choose_worker(j, &runner_up, why, sizeof why);
        if (w) {
            if (start_job(j, w, runner_up, why) < 0 && g_cfg.algo == ALGO_FIFO) break;
            continue;
        }

        if (j->prio == 1 && preempt_try(j)) {   /* §10: victims are dying; j starts when they are gone */
            if (g_cfg.algo == ALGO_FIFO) break;
            continue;
        }
        if (g_cfg.algo == ALGO_FIFO) {
            log_no_match(j, i + 1 < n);
            break;                      /* §4B: the oldest job blocks everything behind it */
        }
        log_no_match(j, 0);             /* PRIORITY: move on to the next job */
    }
}
