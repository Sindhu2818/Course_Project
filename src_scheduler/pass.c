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
 * Later sections hook in where p.18 says, and this is where each one lives:
 *   between 1 and 2   preempted-job hold (§10) and fair-share quota (§11), both
 *                     of which skip the job without ending the pass, even in FIFO
 *   inside 2 (Match)  worker_fits(): ALIVE only, so DRAINING is out (§9), minus the
 *                     room held for a priority-1 job; the migrate exclusion (§14)
 *   inside 3 (Choose) idle, then cache preference (§13), CPU, job count
 *   inside 4          priority-1 preemption (§10) before FIFO stops or PRIORITY moves on
 *
 * Fair share (§11): a user whose RUNNING jobs already hold more than half of the
 * cores of all non-DEAD workers has their queued jobs skipped while another user
 * has jobs waiting. With nobody else waiting the quota never applies.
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

/* §4B, §7: one line each time a waiting job's effective priority improves. */
static void log_aging(job_t **q, int n) {
    for (int i = 0; i < n; i++) {
        job_t *j = q[i];
        int eff = job_effective_prio(j, pass_now);
        int last = j->aged_logged ? j->aged_logged : j->prio;
        if (eff >= last) continue;
        log_line(TAG, "Job %d aged: priority %d -> %d (waiting %lds, submitted at %d)",
                 j->id, last, eff, (pass_now - j->queued_since_ms) / 1000, j->prio);
        j->aged_logged = eff;
    }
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
    if (g_cfg.algo != ALGO_FIFO) log_aging(buf, n);
    *out = buf;
    return n;
}

/* ------------------------------------------------------------- steps 2 + 3 */

/* Does a beat b? Tiebreak order from p.18 step 4. When a wins, why gets the
 * deciding rule for the "chosen over" log line (§4D). */
static int better_worker(const job_t *j, const worker_t *a, const worker_t *b, char *why, size_t cap) {
    if ((a->njobs == 0) != (b->njobs == 0)) {
        snprintf(why, cap, "idle vs %d running job%s", b->njobs, b->njobs == 1 ? "" : "s");
        return a->njobs == 0;
    }
    /* §13: a worker that already holds the binary beats one that would need the file. */
    if (sched_hash_binary((job_t *)j)) {
        int ca = worker_has_hash(a, j->bin_hash), cb = worker_has_hash(b, j->bin_hash);
        if (ca != cb) {
            snprintf(why, cap, "binary cached vs not cached");
            return ca;
        }
    }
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
        if (!best || better_worker(j, w, best, unused, sizeof unused)) best = w;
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
    if (*runner_up) better_worker(j, best, *runner_up, why, cap);
    return best;
}

/* ------------------------------------------------------ fair-share quota (§11) */

typedef struct { char name[MAX_USERNAME_LEN + 1]; int running_cores, queued; } user_load_t;
static user_load_t *users;
static int nusers, users_cap;
static int cluster_cores;               /* cores of every non-DEAD worker */

static user_load_t *user_slot(const char *name) {
    for (int i = 0; i < nusers; i++)
        if (!strcmp(users[i].name, name)) return &users[i];
    if (nusers == users_cap) {
        int ncap = users_cap ? users_cap * 2 : 16;
        user_load_t *n = realloc(users, (size_t)ncap * sizeof *n);
        if (!n) return NULL;
        users = n;
        users_cap = ncap;
    }
    user_load_t *u = &users[nusers++];
    snprintf(u->name, sizeof u->name, "%s", name);
    u->running_cores = u->queued = 0;
    return u;
}

static void load_users(void) {
    nusers = cluster_cores = 0;
    for (int i = 0; i < workers_count(); i++) {
        const worker_t *w = worker_find(FIRST_WORKER_ID + i);
        if (w->state != WORKER_DEAD) cluster_cores += w->cores;
    }
    for (int id = FIRST_JOB_ID; id < FIRST_JOB_ID + jobs_count(); id++) {
        const job_t *j = job_find(id);
        if (!j || (j->state != JOB_RUNNING && j->state != JOB_QUEUED)) continue;
        user_load_t *u = user_slot(j->owner);
        if (!u) continue;
        if (j->state == JOB_RUNNING) u->running_cores += j->cores;
        else u->queued++;
    }
}

/* Over quota while someone else is waiting? Returns the waiting user's name, else NULL. */
static const char *quota_blocker(const job_t *j, const user_load_t **me_out) {
    user_load_t *me = user_slot(j->owner);
    *me_out = me;
    if (!me || cluster_cores <= 0 || me->running_cores * 2 <= cluster_cores) return NULL;
    for (int i = 0; i < nusers; i++)
        if (users[i].queued > 0 && strcmp(users[i].name, j->owner)) return users[i].name;
    return NULL;
}

/* One log line per (skipped user, waiting user) pair per pass (§7). */
static char skip_logged[64][2][MAX_USERNAME_LEN + 1];
static int  nskip_logged;

static void log_quota_skip(const job_t *j, const user_load_t *me, const char *waiting) {
    for (int i = 0; i < nskip_logged; i++)
        if (!strcmp(skip_logged[i][0], j->owner) && !strcmp(skip_logged[i][1], waiting)) return;
    if (nskip_logged < 64) {
        snprintf(skip_logged[nskip_logged][0], MAX_USERNAME_LEN + 1, "%s", j->owner);
        snprintf(skip_logged[nskip_logged][1], MAX_USERNAME_LEN + 1, "%s", waiting);
        nskip_logged++;
    }
    log_line(TAG, "Job %d skipped: user %s holds %d of %d cores (over 50%%) and user %s is waiting",
             j->id, j->owner, me->running_cores, cluster_cores, waiting);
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
        j->exclude_worker = 0;                      /* §14: the migrate exclusion is for one placement only */
        user_load_t *u = user_slot(j->owner);       /* §11: count it for the rest of this pass */
        if (u) { u->running_cores += j->cores; if (u->queued > 0) u->queued--; }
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
    deps_on_job_state(j);
    return 0;
}

/* ------------------------------------------------------------------- pass */

void schedule_pass(void) {
    g_pass_wanted = 0;
    pass_now = now_ms();

    preempt_sweep_holds();
    load_users();
    nskip_logged = 0;
    job_t **q;
    int n = ordered_queue(&q);
    if (n < 0) { log_line(TAG, "Out of memory ordering the queue; pass skipped"); return; }

    for (int i = 0; i < n; i++) {
        job_t *j = q[i];
        if (preempt_victim_blocked(j)) continue;   /* §10: victim waits for its priority-1 job */
        const user_load_t *me;
        const char *waiting = quota_blocker(j, &me);
        if (waiting) { log_quota_skip(j, me, waiting); continue; }   /* §11: skipped, not blocking */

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
