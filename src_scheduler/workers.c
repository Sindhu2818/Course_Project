/* Worker table (§2B, §4C). A reconnecting worker registers again under a new
 * ID, so entries are never reused; a gone worker just stays DEAD.
 * Worker N lives at index N - FIRST_WORKER_ID. */
#include "scheduler.h"
#include "log.h"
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
    return w->state == WORKER_ALIVE
        && w->free_cores  >= j->cores
        && w->free_ram_mb >= j->ram_mb
        && w->free_gpu    >= j->gpu;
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

/* §4C: run once per scheduling tick. A miss is one full heartbeat period (plus
 * a little grace) without a heartbeat. 1 miss -> SUSPECTED, 3 -> DEAD, and a DEAD
 * worker's connection is closed so a late heartbeat can't revive it; it must
 * register again under a new ID. Only ALIVE and SUSPECTED workers are timed. */
void workers_check_heartbeats(long now) {
    for (int i = 0; i < nworkers; i++) {
        worker_t *w = workers[i];
        if (w->state != WORKER_ALIVE && w->state != WORKER_SUSPECTED) continue;
        long late = now - w->last_hb_ms - HEARTBEAT_GRACE_MS;
        w->missed_hb = late < 0 ? 0 : (int)(late / HEARTBEAT_MS);

        if (w->missed_hb >= DEAD_AFTER_MISSES) {
            char why[64];
            snprintf(why, sizeof why, "%d heartbeats missed", w->missed_hb);
            worker_set_state(w, WORKER_DEAD, why);
            /* TODO(Hitesh, Day 6, §4C): rescue its RUNNING jobs here. */
            conn_t *c = conn_find(w->conn);
            if (c) c->dead = 1;
        } else if (w->missed_hb >= SUSPECT_AFTER_MISSES && w->state == WORKER_ALIVE) {
            worker_set_state(w, WORKER_SUSPECTED, "heartbeat missed");
        }
    }
}

void workers_free_all(void) {
    for (int i = 0; i < nworkers; i++) {
        free(workers[i]->hashes);
        free(workers[i]);
    }
    free(workers);
    workers_init();
}
