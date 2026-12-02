/* Recurring (Cron) Jobs (§12).
 *
 *   - `submit ... -every <sec>` registers a template with its own ID numbering
 *     starting at 1 (separate from job IDs) and injects the first copy
 *     immediately.
 *   - A 1 s timer tick (`crons_tick`) injects a fresh copy into the normal job
 *     queue every `<every>` seconds, even if a previous copy is still running.
 *   - Each injected copy gets a new job ID and inherits command, resources,
 *     user, `-prio`, `-gpu`, `-group`, and `-preemptible`; the owner receives
 *     `Cron <id> injected Job <jid> (run #<n>).`
 *   - `crons` lists all templates (ID, status, interval, runs, user, command).
 *   - `cancel-cron <id>` stops future injections only; already queued or
 *     running copies continue untouched.
 */
#include "scheduler.h"
#include "log.h"
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TAG "SCHEDULER"
#define FIRST_CRON_ID 1

typedef struct {
    int  id;
    int  active;
    int  interval_s;
    int  runs;
    long next_run_ms;

    char owner[MAX_USERNAME_LEN + 1];
    int  owner_conn;

    int  cores;
    int  ram_mb;
    int  gpu;
    int  time_limit_s;
    int  prio;
    int  group_id;
    int  preemptible;
    int  is_path_cmd;
    char binary[PATH_MAX];
} cron_t;

static cron_t **crons;
static int      ncrons;
static int      crons_cap;

typedef struct { char *s; size_t len, cap; } cbuf_t;

static void cb_printf(cbuf_t *b, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void cb_printf(cbuf_t *b, const char *fmt, ...) {
    for (;;) {
        size_t room = b->cap - b->len;
        va_list ap;
        va_start(ap, fmt);
        int n = room ? vsnprintf(b->s + b->len, room, fmt, ap) : -1;
        va_end(ap);
        if (n >= 0 && (size_t)n < room) { b->len += (size_t)n; return; }
        size_t ncap = b->cap ? b->cap * 2 : 1024;
        if (n >= 0) while (ncap - b->len <= (size_t)n) ncap *= 2;
        char *p = realloc(b->s, ncap);
        if (!p) return;
        b->s = p;
        b->cap = ncap;
    }
}

static int parse_pos_int(const char *s, int *out) {
    if (!s || !isdigit((unsigned char)s[0])) return -1;
    char *end = NULL;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (errno || end == s || *end != '\0' || v < 1 || v > INT_MAX) return -1;
    *out = (int)v;
    return 0;
}

static cron_t *cron_find(int id) {
    int i = id - FIRST_CRON_ID;
    return (i >= 0 && i < ncrons) ? crons[i] : NULL;
}

static void notify_user(const char *user, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void notify_user(const char *user, const char *fmt, ...) {
    char text[1024];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(text, sizeof text, fmt, ap);
    va_end(ap);
    for (int i = 0; i < conn_count(); i++) {
        conn_t *c = conn_at(i);
        if (c->kind == CONN_CLIENT && !strcmp(c->user, user))
            conn_sendf(c, MSG_EVENT, "%s", text);
    }
}

static void cron_inject_one(cron_t *t) {
    if (jobs_queued_count() >= MAX_QUEUED_JOBS) {
        log_line(TAG, "Cron %d skipped injection for %s: QUEUE_FULL (%d jobs queued)",
                 t->id, t->owner, jobs_queued_count());
        notify_user(t->owner, "Cron %d skipped scheduled run (QUEUE_FULL).", t->id);
        return;
    }

    job_t *j = job_create(t->owner, t->owner_conn);
    if (!j) {
        log_line(TAG, "Cron %d failed to inject job: out of memory", t->id);
        return;
    }
    j->cores = t->cores;
    j->ram_mb = t->ram_mb;
    j->gpu = t->gpu;
    j->time_limit_s = t->time_limit_s;
    j->prio = t->prio;
    j->group_id = t->group_id;
    j->preemptible = t->preemptible;
    j->is_path_cmd = t->is_path_cmd;
    j->cron_id = t->id;
    j->cron_run = ++t->runs;
    snprintf(j->binary, sizeof j->binary, "%s", t->binary);

    log_line(TAG, "Cron %d injected Job %d (run #%d) for %s (%s)",
             t->id, j->id, j->cron_run, t->owner, t->binary);
    notify_owner(j, "Cron %d injected Job %d (run #%d).", t->id, j->id, j->cron_run);
    g_pass_wanted = 1;
}

void crons_init(void) {
    crons = NULL;
    ncrons = crons_cap = 0;
}

void crons_free_all(void) {
    for (int i = 0; i < ncrons; i++) free(crons[i]);
    free(crons);
    crons_init();
}

int cron_register(conn_t *c, int interval_s, int cores, int ram_mb, int gpu,
                  int time_s, int prio, int group_id, int preemptible,
                  int is_path_cmd, const char *binary) {
    if (ncrons == crons_cap) {
        int ncap = crons_cap ? crons_cap * 2 : 16;
        cron_t **nb = realloc(crons, (size_t)ncap * sizeof *nb);
        if (!nb) {
            conn_sendf(c, MSG_SUBMIT_REJECT, "Scheduler out of memory");
            return -1;
        }
        crons = nb;
        crons_cap = ncap;
    }
    cron_t *t = calloc(1, sizeof *t);
    if (!t) {
        conn_sendf(c, MSG_SUBMIT_REJECT, "Scheduler out of memory");
        return -1;
    }

    long now = now_ms();
    t->id = FIRST_CRON_ID + ncrons;
    t->active = 1;
    t->interval_s = interval_s;
    t->runs = 0;
    t->next_run_ms = now + (long)interval_s * 1000L;
    snprintf(t->owner, sizeof t->owner, "%s", c->user);
    t->owner_conn = c->id;
    t->cores = cores;
    t->ram_mb = ram_mb;
    t->gpu = gpu;
    t->time_limit_s = time_s;
    t->prio = prio;
    t->group_id = group_id;
    t->preemptible = preemptible;
    t->is_path_cmd = is_path_cmd;
    snprintf(t->binary, sizeof t->binary, "%s", binary);

    crons[ncrons++] = t;

    conn_sendf(c, MSG_SUBMIT_OK, "%d CRON every %ds", t->id, t->interval_s);
    log_line(TAG, "Cron %d registered by %s (%s, every %ds, %d cores, %dMB RAM, %d GPU, %ds, prio %d)",
             t->id, t->owner, t->binary, t->interval_s, cores, ram_mb, gpu, time_s, prio);

    /* §12: the first copy goes in immediately. */
    cron_inject_one(t);
    return t->id;
}

void crons_tick(long now) {
    for (int i = 0; i < ncrons; i++) {
        cron_t *t = crons[i];
        if (!t->active) continue;
        if (now >= t->next_run_ms) {
            cron_inject_one(t);
            long step = (long)t->interval_s * 1000L;
            t->next_run_ms += step;
            if (t->next_run_ms <= now) t->next_run_ms = now + step;
        }
    }
}

void cron_handle_list(conn_t *c) {
    cbuf_t b = {0};
    cb_printf(&b, "--- Cron Templates ---\n");
    cb_printf(&b, "%-6s %-10s %-10s %-6s %-16s %s\n",
              "ID", "Status", "Interval", "Runs", "User", "Command");
    if (ncrons == 0) cb_printf(&b, "(no cron templates registered)\n");
    for (int i = 0; i < ncrons; i++) {
        const cron_t *t = crons[i];
        char iv[24];
        snprintf(iv, sizeof iv, "%ds", t->interval_s);
        cb_printf(&b, "%-6d %-10s %-10s %-6d %-16s %s\n",
                  t->id, t->active ? "ACTIVE" : "CANCELLED",
                  iv, t->runs, t->owner, t->binary);
    }
    cb_printf(&b, "----------------------");
    if (b.s) conn_send(c, MSG_CRONS_RESP, b.s, (uint32_t)b.len);
    else     conn_sendf(c, MSG_ERROR, "Scheduler out of memory");
    free(b.s);
}

void cron_handle_cancel(conn_t *c, const char *payload) {
    int id = 0;
    if (parse_pos_int(payload, &id) < 0) {
        conn_sendf(c, MSG_ERROR, "Usage: cancel-cron <template_id>");
        return;
    }
    cron_t *t = cron_find(id);
    if (!t) {
        conn_sendf(c, MSG_ERROR, "Cron template %d does not exist", id);
        return;
    }
    if (!t->active) {
        conn_sendf(c, MSG_ERROR, "Cron template %d is already cancelled", id);
        return;
    }
    t->active = 0;
    log_line(TAG, "Cron %d CANCELLED (requested by %s)", t->id, c->user);
    conn_sendf(c, MSG_CANCEL_CRON_RESP, "[Client] Cron template %d cancelled.", t->id);
}
