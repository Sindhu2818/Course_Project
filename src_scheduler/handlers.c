/* Message dispatch and handlers (§2B, §3, §4A).
 *
 * A new connection says who it is with its first message: HELLO_CLIENT makes it
 * a client, REGISTER_WORKER makes it a worker. Every client request gets exactly
 * one reply, so the client never waits forever; commands from later sections
 * answer with MSG_ERROR until they are built.
 *
 * Handlers only touch in-memory tables and queue replies; nothing here blocks,
 * so `status` and `nodes` are never stuck behind a scheduling pass (§4A).
 */
#include "scheduler.h"
#include "log.h"
#include <errno.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define TAG "SCHEDULER"

/* ------------------------------------------------------------------ helpers */

/* Whole string must be a base-10 integer in [lo, hi]. */
static int parse_int(const char *s, long lo, long hi, int *out) {
    if (!s || !*s) return -1;
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (errno || end == s || *end || v < lo || v > hi) return -1;
    *out = (int)v;
    return 0;
}

static const char *conn_name(const conn_t *c) {
    static char buf[96];
    if (c->kind == CONN_CLIENT)      snprintf(buf, sizeof buf, "client '%s'", c->user);
    else if (c->kind == CONN_WORKER) snprintf(buf, sizeof buf, "Worker %d", c->worker_id);
    else                             snprintf(buf, sizeof buf, "connection from %s", c->addr);
    return buf;
}

/* Error reply that also closes the connection once it has been sent. */
static void reject_and_close(conn_t *c, const char *why) {
    log_line(TAG, "Rejected %s: %s", conn_name(c), why);
    conn_sendf(c, MSG_ERROR, "%s", why);
    c->close_after_flush = 1;
}

/* Growable text buffer for multi-line replies such as the nodes table. */
typedef struct { char *s; size_t len, cap; } sbuf_t;

static void sb_printf(sbuf_t *b, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void sb_printf(sbuf_t *b, const char *fmt, ...) {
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
        if (!p) return;                     /* out of memory: reply is truncated */
        b->s = p;
        b->cap = ncap;
    }
}

void notify_owner(const job_t *j, const char *fmt, ...) {
    char text[1024];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(text, sizeof text, fmt, ap);
    va_end(ap);
    /* §3: only the owner gets events. Every session logged in under that name
     * counts, so a reconnected client (new connection) still hears about its jobs. */
    for (int i = 0; i < conn_count(); i++) {
        conn_t *c = conn_at(i);
        if (c->kind == CONN_CLIENT && !strcmp(c->user, j->owner))
            conn_sendf(c, MSG_EVENT, "%s", text);
    }
}

void notify_job_running(const job_t *j, int worker_id) {
    if (!j) return;
    int wid = worker_id > 0 ? worker_id : j->worker_id;
    if (j->attempts > 0)
        notify_owner(j, "Job %d (attempt %d) RUNNING on Worker %d.", j->id, j->attempts + 1, wid);
    else
        notify_owner(j, "Job %d RUNNING on Worker %d.", j->id, wid);
}

void notify_job_completed(const job_t *j) {
    if (!j) return;
    notify_owner(j, "Job %d COMPLETED successfully.", j->id);
}

void notify_job_failed(const job_t *j) {
    if (!j) return;
    if (j->reason[0]) {
        size_t rlen = strlen(j->reason);
        const char *dot = (rlen > 0 && j->reason[rlen - 1] == '.') ? "" : ".";
        notify_owner(j, "Job %d FAILED. Reason: %s%s", j->id, j->reason, dot);
    } else {
        notify_owner(j, "Job %d FAILED.", j->id);
    }
}

/* ------------------------------------------------------------ login / register */

static void on_hello(conn_t *c, char *payload, uint32_t len) {
    if (c->kind == CONN_WORKER) { conn_sendf(c, MSG_ERROR, "Already registered as a worker"); return; }
    if (strlen(payload) != len || !protocol_valid_username(payload)) {
        /* The client keeps the connection and may log in again. */
        conn_sendf(c, MSG_ERROR, "Invalid username (1-31 characters: letters, digits, _ - .)");
        return;
    }
    int relogin = (c->kind == CONN_CLIENT);
    c->kind = CONN_CLIENT;
    snprintf(c->user, sizeof c->user, "%s", payload);
    conn_send(c, MSG_HELLO_OK, "", 0);
    /* Same-name logins are allowed and both kept (§3). */
    log_line(TAG, "Client '%s' %s from %s", c->user, relogin ? "logged in again" : "connected", c->addr);
}

/* "cores=4 ram=2048 gpu=1" */
static void on_register(conn_t *c, char *payload) {
    if (c->kind != CONN_NEW) { conn_sendf(c, MSG_ERROR, "Already identified on this connection"); return; }

    int cores = -1, ram = -1, gpu = 0, have_c = 0, have_r = 0;
    char *save = NULL;
    for (char *tok = strtok_r(payload, " \t\r\n", &save); tok; tok = strtok_r(NULL, " \t\r\n", &save)) {
        char *eq = strchr(tok, '=');
        if (!eq) { reject_and_close(c, "Malformed registration"); return; }
        *eq = '\0';
        const char *k = tok, *v = eq + 1;
        int ok;
        if (!strcmp(k, "cores"))     { ok = parse_int(v, 1, INT_MAX, &cores) == 0; have_c = 1; }
        else if (!strcmp(k, "ram"))  { ok = parse_int(v, 1, INT_MAX, &ram) == 0;   have_r = 1; }
        else if (!strcmp(k, "gpu"))  { ok = parse_int(v, 0, INT_MAX, &gpu) == 0; }
        else continue;                      /* unknown keys are ignored for forward compatibility */
        if (!ok) { reject_and_close(c, "Bad value in registration"); return; }
    }
    if (!have_c || !have_r) { reject_and_close(c, "Registration needs cores= and ram="); return; }

    worker_t *w = worker_add(c->id, c->addr, cores, ram, gpu);
    if (!w) { reject_and_close(c, "Scheduler out of memory"); return; }
    c->kind = CONN_WORKER;
    c->worker_id = w->id;
    conn_sendf(c, MSG_REGISTER_OK, "%d", w->id);
    log_line(TAG, "Worker %d connected. Cores: %d, RAM: %dMB, GPU: %d", w->id, cores, ram, gpu);
    g_pass_wanted = 1;                      /* §4A: a worker became available */
}

/* -------------------------------------------------------------- client commands */

static void on_nodes(conn_t *c) {
    sbuf_t b = {0};
    sb_printf(&b, "--- Cluster Status ---\n");
    sb_printf(&b, "%-6s %-10s %-19s %-19s %-17s %s\n",
              "ID", "Status", "Cores (Free/Total)", "RAM (Free/Total)", "GPU (Free/Total)", "Jobs");
    if (workers_count() == 0) sb_printf(&b, "(no workers registered)\n");
    for (int i = 0; i < workers_count(); i++) {
        const worker_t *w = worker_find(FIRST_WORKER_ID + i);
        char cores[32], ram[32], gpu[32];
        snprintf(cores, sizeof cores, "%d / %d", w->free_cores, w->cores);
        snprintf(ram, sizeof ram, "%d / %d", w->free_ram_mb, w->ram_mb);
        snprintf(gpu, sizeof gpu, "%d / %d", w->free_gpu, w->gpu);
        sb_printf(&b, "%-6d %-10s %-19s %-19s %-17s %d\n",
                  w->id, worker_state_name(w->state), cores, ram, gpu, w->njobs);
    }
    sb_printf(&b, "----------------------");
    if (b.s) conn_send(c, MSG_NODES_RESP, b.s, (uint32_t)b.len);
    else     conn_sendf(c, MSG_ERROR, "Scheduler out of memory");
    free(b.s);
}

static long kb_to_mb_ceil_nonzero(long kb) {
    if (kb <= 0) return 0;
    long mb = (kb + 512) / 1024;
    return mb > 0 ? mb : 1;
}

static void on_status(conn_t *c, char *payload) {
    int id;
    if (parse_int(payload, 1, INT_MAX, &id) < 0) { conn_sendf(c, MSG_ERROR, "Usage: status <job_id>"); return; }
    const job_t *j = job_find(id);
    if (!j) { conn_sendf(c, MSG_ERROR, "Job %d does not exist", id); return; }

    sbuf_t b = {0};
    /* §5D telemetry block in the spec's layout: Current RAM while running, Peak RAM once finished. */
    if (j->state == JOB_RUNNING || j->have_telemetry) {
        sb_printf(&b, "Job %d [%s]\n", j->id, job_state_name(j->state));
        if (j->state == JOB_RUNNING) {
            sb_printf(&b, "  - Current RAM: %ldMB / %dMB Limit\n",
                      kb_to_mb_ceil_nonzero(j->rss_kb), j->ram_mb);
        } else {
            sb_printf(&b, "  - Peak RAM: %ldMB / %dMB Limit\n",
                      kb_to_mb_ceil_nonzero(j->peak_rss_kb), j->ram_mb);
        }
        sb_printf(&b, "  - Page Faults: %ld\n", j->page_faults);
        sb_printf(&b, "  - CPU Time: %.1fs\n", j->cpu_ms / 1000.0);
    }
    sb_printf(&b, "[Job %d] Status: %s\n", j->id, job_state_name(j->state));
    sb_printf(&b, "[Job %d] User: %s\n", j->id, j->owner);
    if (j->worker_id) sb_printf(&b, "[Job %d] Assigned to: Worker %d\n", j->id, j->worker_id);
    else              sb_printf(&b, "[Job %d] Assigned to: None\n", j->id);
    sb_printf(&b, "[Job %d] Binary: %s\n", j->id, j->binary);
    sb_printf(&b, "[Job %d] Request: %d cores, %d MB RAM, %d GPU, %d s, priority %d",
              j->id, j->cores, j->ram_mb, j->gpu, j->time_limit_s, j->prio);
    if (j->state == JOB_QUEUED && g_cfg.algo == ALGO_PRIORITY) {
        int eff = job_effective_prio(j, now_ms());
        if (eff != j->prio) sb_printf(&b, " (effective %d)", eff);
    }
    if (j->group_id > 0)
        sb_printf(&b, "\n[Job %d] Group: %d", j->id, j->group_id);
    if (j->cron_id > 0)
        sb_printf(&b, "\n[Job %d] Cron: template %d (run #%d)", j->id, j->cron_id, j->cron_run);
    if (j->ndeps > 0) {
        sb_printf(&b, "\n[Job %d] Depends on: ", j->id);
        for (int i = 0; i < j->ndeps; i++)
            sb_printf(&b, "%s%d", i ? ", " : "", j->deps[i]);
    }
    if (j->attempts > 0)
        sb_printf(&b, "\n[Job %d] Attempts: %d / %d", j->id, j->attempts + 1, MAX_ATTEMPTS);
    if (j->state == JOB_COMPLETED) {
        sb_printf(&b, "\n[Job %d] Exit Code: %d", j->id, j->exit_code);
    } else if (j->state == JOB_FAILED || j->state == JOB_FAILED_PERMANENT) {
        if (j->term_signal > 0)
            sb_printf(&b, "\n[Job %d] Signal: %d", j->id, j->term_signal);
        else if (j->exit_code != 0)
            sb_printf(&b, "\n[Job %d] Exit Code: %d", j->id, j->exit_code);
    }
    if (j->reason[0]) sb_printf(&b, "\n[Job %d] Reason: %s", j->id, j->reason);
    if (j->ckpt_seq > 0) {                  /* §14: latest checkpoint: number, size, age */
        long age_s = (now_ms() - j->ckpt_ms) / 1000;
        sb_printf(&b, "\n[Job %d] Checkpoint: #%d, %zu bytes, %lds ago", j->id, j->ckpt_seq, j->ckpt_len, age_s);
    }
    if (b.s) conn_send(c, MSG_STATUS_RESP, b.s, (uint32_t)b.len);
    else     conn_sendf(c, MSG_ERROR, "Scheduler out of memory");
    free(b.s);
}

/* "cores=2 ram=1024 time=10 prio=1 gpu=0\n<binary path or command>" */
static void on_submit(conn_t *c, char *payload) {
    char *nl = strchr(payload, '\n');
    if (!nl) { conn_sendf(c, MSG_SUBMIT_REJECT, "Malformed submit request"); return; }
    *nl = '\0';
    const char *bin = nl + 1;

    int cores = 0, ram = 0, time_s = 0, prio = 0, gpu = 0, group_id = 0, every_s = 0;
    int seen_c = 0, seen_r = 0, seen_t = 0, seen_p = 0, seen_g = 0;
    int seen_pre = 0, preemptible = 0, seen_grp = 0, seen_dep = 0, seen_every = 0;
    const char *dep_spec = NULL;
    char *save = NULL;
    for (char *tok = strtok_r(payload, " \t\r", &save); tok; tok = strtok_r(NULL, " \t\r", &save)) {
        char *eq = strchr(tok, '=');
        if (!eq) { conn_sendf(c, MSG_SUBMIT_REJECT, "Malformed option '%s'", tok); return; }
        *eq = '\0';
        const char *k = tok, *v = eq + 1;
        if (!strcmp(k, "depends")) {
            if (seen_dep) { conn_sendf(c, MSG_SUBMIT_REJECT, "Option 'depends' given twice"); return; }
            dep_spec = v;
            seen_dep = 1;
            continue;
        }
        int *dst, *seen;
        long lo = 1, hi = INT_MAX;
        if (!strcmp(k, "cores"))      { dst = &cores;    seen = &seen_c; }
        else if (!strcmp(k, "ram"))   { dst = &ram;      seen = &seen_r; }
        else if (!strcmp(k, "time"))  { dst = &time_s;   seen = &seen_t; }
        else if (!strcmp(k, "prio"))  { dst = &prio;     seen = &seen_p; hi = 3; }
        else if (!strcmp(k, "gpu"))   { dst = &gpu;      seen = &seen_g; lo = 0; }
        else if (!strcmp(k, "group")) { dst = &group_id; seen = &seen_grp; }
        else if (!strcmp(k, "every")) { dst = &every_s;  seen = &seen_every; }
        else if (!strcmp(k, "preemptible")) { dst = &preemptible; seen = &seen_pre; lo = 0; hi = 1; }
        else {
            conn_sendf(c, MSG_SUBMIT_REJECT, "Option '%s' is not supported", k);
            return;
        }
        if (*seen) { conn_sendf(c, MSG_SUBMIT_REJECT, "Option '%s' given twice", k); return; }
        if (parse_int(v, lo, hi, dst) < 0) {
            if (hi == 3) conn_sendf(c, MSG_SUBMIT_REJECT, "prio must be 1, 2 or 3");
            else if (hi == 1) conn_sendf(c, MSG_SUBMIT_REJECT, "preemptible must be 0 or 1");
            else         conn_sendf(c, MSG_SUBMIT_REJECT, "%s must be a whole number >= %ld", k, lo);
            return;
        }
        *seen = 1;
    }
    if (!seen_c || !seen_r || !seen_t || !seen_p) {
        conn_sendf(c, MSG_SUBMIT_REJECT, "cores, ram, time and prio are required");
        return;
    }
    if (seen_every && seen_dep) {
        conn_sendf(c, MSG_SUBMIT_REJECT, "Cannot combine -every with -depends-on");
        return;
    }

    size_t blen = strlen(bin);
    if (blen == 0) { conn_sendf(c, MSG_SUBMIT_REJECT, "No binary given"); return; }
    if (blen >= PATH_MAX || strchr(bin, '\n')) { conn_sendf(c, MSG_SUBMIT_REJECT, "Invalid binary name"); return; }

    /* A path must be readable here, because the scheduler sends the file to the
     * worker (§1). A bare name is run from PATH on the worker. */
    int is_path_cmd = sched_is_bare_cmd(bin);
    if (!is_path_cmd) {
        struct stat st;
        if (stat(bin, &st) != 0) {
            conn_sendf(c, MSG_SUBMIT_REJECT, "Scheduler cannot find '%s': %s", bin, strerror(errno));
            return;
        }
        if (!S_ISREG(st.st_mode)) {
            conn_sendf(c, MSG_SUBMIT_REJECT, "'%s' is not a regular file", bin);
            return;
        }
        if (st.st_size <= 0) {
            conn_sendf(c, MSG_SUBMIT_REJECT, "'%s' is an empty file", bin);
            return;
        }
        if (access(bin, R_OK) != 0) {
            conn_sendf(c, MSG_SUBMIT_REJECT, "Scheduler cannot read '%s': %s", bin, strerror(errno));
            return;
        }
    } else if (sched_find_in_path(bin, NULL, 0) < 0) {
        conn_sendf(c, MSG_SUBMIT_REJECT, "Command '%s' not found in PATH", bin);
        return;
    }

    /* §12: -every registers a recurring template instead of a single job. */
    if (seen_every) {
        cron_register(c, every_s, cores, ram, gpu, time_s, prio,
                      group_id, preemptible, is_path_cmd, bin);
        return;
    }

    /* §8: resolve -depends-on (including gN group snapshots) at submit time;
     * reject any unknown job ID or nonexistent group ID before touching the queue. */
    int *deps = NULL, ndeps = 0;
    if (seen_dep) {
        char dep_err[128] = "";
        if (deps_resolve(dep_spec, &deps, &ndeps, dep_err, sizeof dep_err) < 0) {
            log_line(TAG, "Submit by %s rejected: %s", c->user, dep_err);
            conn_sendf(c, MSG_SUBMIT_REJECT, "%s", dep_err);
            return;
        }
    }

    /* §4A: bounded queue. Reject right away; never block, never drop silently. */
    if (jobs_queued_count() >= MAX_QUEUED_JOBS) {
        free(deps);
        log_line(TAG, "Submit by %s rejected: QUEUE_FULL (%d jobs queued)", c->user, jobs_queued_count());
        conn_send(c, MSG_SUBMIT_REJECT, "QUEUE_FULL", 10);
        return;
    }

    job_t *j = job_create(c->user, c->id);
    if (!j) { free(deps); conn_sendf(c, MSG_SUBMIT_REJECT, "Scheduler out of memory"); return; }
    j->cores = cores;
    j->ram_mb = ram;
    j->gpu = gpu;
    j->time_limit_s = time_s;
    j->prio = prio;
    j->group_id = group_id;
    j->deps = deps;
    j->ndeps = ndeps;
    j->preemptible = preemptible;
    j->is_path_cmd = is_path_cmd;
    snprintf(j->binary, sizeof j->binary, "%s", bin);

    char grp_info[32] = "";
    if (group_id > 0) snprintf(grp_info, sizeof grp_info, ", group %d", group_id);

    if (ndeps > 0) {
        job_set_state(j, JOB_WAITING);
        char note[220];
        deps_format_wait_note(j, note, sizeof note);
        conn_sendf(c, MSG_SUBMIT_OK, "%d %s", j->id, note);
        log_line(TAG, "Job %d SUBMITTED by %s (%s, %d cores, %dMB RAM, %d GPU, %ds, prio %d%s) -> WAITING (%s)",
                 j->id, j->owner, j->binary, cores, ram, gpu, time_s, prio, grp_info, note);
        deps_check_after_submit(j);
    } else {
        conn_sendf(c, MSG_SUBMIT_OK, "%d", j->id);
        log_line(TAG, "Job %d SUBMITTED by %s (%s, %d cores, %dMB RAM, %d GPU, %ds, prio %d%s) -> QUEUED",
                 j->id, j->owner, j->binary, cores, ram, gpu, time_s, prio, grp_info);
        g_pass_wanted = 1;                  /* §4A: a job was submitted */
    }
}

/* ------------------------------------------------------------- worker messages */

static void migrate_requeue(job_t *j, int from_worker);   /* §14, below with on_migrate */

/* "cpu=12 jobs=1\njob=<id> rss_kb=<n> cpu_ms=<n> faults=<n>\n..." (§4C, §5D) */
static void on_heartbeat(conn_t *c, char *payload) {
    worker_t *w = worker_find(c->worker_id);
    if (!w || w->state == WORKER_DEAD) return;     /* DEAD stays dead: register again */
    w->last_hb_ms = now_ms();
    w->missed_hb = 0;
    if (w->state == WORKER_SUSPECTED) worker_set_state(w, WORKER_ALIVE, "heartbeat received");
    int cpu, njobs;
    if (sscanf(payload, "cpu=%d jobs=%d", &cpu, &njobs) == 2) {
        w->cpu_pct = cpu < 0 ? 0 : cpu > 100 ? 100 : cpu;
    }
    /* §5D: live telemetry, one line per running job. Only lines for jobs that
     * really are RUNNING on this worker count, so a stale line can't overwrite
     * a finished job's figures. */
    for (char *line = strchr(payload, '\n'); line; line = strchr(line, '\n')) {
        line++;
        int id;
        long rss_kb, cpu_ms, faults;
        if (sscanf(line, "job=%d rss_kb=%ld cpu_ms=%ld faults=%ld", &id, &rss_kb, &cpu_ms, &faults) != 4)
            continue;
        job_t *j = job_find(id);
        if (!j || j->state != JOB_RUNNING || j->worker_id != w->id) continue;
        j->rss_kb = rss_kb;
        if (rss_kb > j->peak_rss_kb) j->peak_rss_kb = rss_kb;
        j->cpu_ms = cpu_ms;
        j->page_faults = faults;
        j->have_telemetry = 1;
    }
    g_pass_wanted = 1;                      /* §4A: a heartbeat arrived */
}

/* §9: the worker will take no new jobs and exits once its running jobs finish.
 * DRAINING is skipped by the match step (worker_fits wants ALIVE); its running
 * jobs keep their resources until they report. */
static void on_drain(conn_t *c) {
    worker_t *w = worker_find(c->worker_id);
    if (!w || (w->state != WORKER_ALIVE && w->state != WORKER_SUSPECTED)) return;
    w->last_hb_ms = now_ms();
    worker_set_state(w, WORKER_DRAINING, w->njobs ? "no new jobs; waiting for running jobs" : "no running jobs");
    g_pass_wanted = 1;
}

/* "id=<id> state=<COMPLETED|FAILED> exit=<code> sig=<sig> peak_rss_kb=<n> cpu_ms=<n> faults=<n>\n<reason>" */
static void on_job_done(conn_t *c, char *payload) {
    char *nl = strchr(payload, '\n');
    char *reason_str = "";
    if (nl) {
        *nl = '\0';
        reason_str = nl + 1;
        size_t rlen = strlen(reason_str);
        while (rlen > 0 && (reason_str[rlen - 1] == '\r' || reason_str[rlen - 1] == '\n'))
            reason_str[--rlen] = '\0';
    }

    int id = -1, exit_code = 0, term_signal = 0;
    long peak_rss_kb = 0, cpu_ms = 0, faults = 0;
    job_state_t done_state = JOB_COMPLETED;
    int have_id = 0, have_state = 0;

    char *save = NULL;
    for (char *tok = strtok_r(payload, " \t\r", &save); tok; tok = strtok_r(NULL, " \t\r", &save)) {
        char *eq = strchr(tok, '=');
        if (!eq) continue;
        *eq = '\0';
        const char *k = tok, *v = eq + 1;
        if (!strcmp(k, "id")) {
            if (parse_int(v, 1, INT_MAX, &id) == 0) have_id = 1;
        } else if (!strcmp(k, "state")) {
            if (!strcmp(v, "COMPLETED"))   { done_state = JOB_COMPLETED; have_state = 1; }
            else if (!strcmp(v, "FAILED")) { done_state = JOB_FAILED;    have_state = 1; }
        } else if (!strcmp(k, "exit")) {
            (void)parse_int(v, INT_MIN, INT_MAX, &exit_code);
        } else if (!strcmp(k, "sig")) {
            (void)parse_int(v, 0, INT_MAX, &term_signal);
        } else if (!strcmp(k, "peak_rss_kb")) {
            peak_rss_kb = strtol(v, NULL, 10);
        } else if (!strcmp(k, "cpu_ms")) {
            cpu_ms = strtol(v, NULL, 10);
        } else if (!strcmp(k, "faults")) {
            faults = strtol(v, NULL, 10);
        }
    }

    if (!have_id || !have_state) {
        log_line(TAG, "Malformed JOB_DONE from Worker %d", c->worker_id);
        return;
    }

    job_t *j = job_find(id);
    worker_t *w = worker_find(c->worker_id);
    if (!j) {
        log_line(TAG, "Worker %d reported JOB_DONE for unknown Job %d", c->worker_id, id);
        return;
    }

    if (j->state == JOB_RUNNING && j->worker_id == c->worker_id) {
        if (w) worker_release(w, j);
    } else if (j->state == JOB_CANCELLED && j->worker_id == c->worker_id) {
        /* Worker reaped a job we just cancelled: record final telemetry only. */
        j->exit_code = exit_code;
        j->term_signal = term_signal;
        if (peak_rss_kb > j->peak_rss_kb) j->peak_rss_kb = peak_rss_kb;
        if (peak_rss_kb > 0) j->rss_kb = peak_rss_kb;
        if (cpu_ms >= 0) j->cpu_ms = cpu_ms;
        if (faults >= 0) j->page_faults = faults;
        j->have_telemetry = 1;
        return;
    } else {
        log_line(TAG, "Ignoring stale JOB_DONE for Job %d from Worker %d (state %s, assigned %d)",
                 j->id, c->worker_id, job_state_name(j->state), j->worker_id);
        return;
    }

    if (j->migrating && done_state == JOB_FAILED) {
        migrate_requeue(j, c->worker_id);   /* §14: no attempt used, avoids this worker next time */
        g_pass_wanted = 1;
        return;
    }
    j->migrating = 0;                       /* finished on its own before the SIGTERM landed */

    if (j->preempted_for && done_state == JOB_FAILED && strstr(reason_str, "preempt")) {
        preempt_requeue_victim(j);          /* §10: no attempt used, held until its priority-1 job starts */
        g_pass_wanted = 1;
        return;
    }
    if (done_state == JOB_COMPLETED) j->preempted_for = 0;   /* finished before the kill landed */

    j->end_ms = now_ms();
    j->exit_code = exit_code;
    j->term_signal = term_signal;
    if (peak_rss_kb > j->peak_rss_kb) j->peak_rss_kb = peak_rss_kb;
    if (peak_rss_kb > 0) j->rss_kb = peak_rss_kb;
    if (cpu_ms >= 0) j->cpu_ms = cpu_ms;
    if (faults >= 0) j->page_faults = faults;
    j->have_telemetry = 1;

    job_state_t prev = j->state;
    if (done_state == JOB_COMPLETED) {
        j->reason[0] = '\0';
        job_set_state(j, JOB_COMPLETED);
        char detail[96];
        snprintf(detail, sizeof detail, "Worker %d, exit %d", c->worker_id, j->exit_code);
        log_job_state_change(j, prev, JOB_COMPLETED, detail);
        notify_job_completed(j);
        deps_on_job_state(j);
    } else {
        if (reason_str[0]) {
            snprintf(j->reason, sizeof j->reason, "%s", reason_str);
        } else if (term_signal > 0) {
            snprintf(j->reason, sizeof j->reason, "Terminated by signal %d", term_signal);
        } else if (exit_code == 127) {
            snprintf(j->reason, sizeof j->reason, "Exited with code 127 (command not found)");
        } else if (exit_code != 0) {
            snprintf(j->reason, sizeof j->reason, "Exited with code %d", exit_code);
        } else {
            snprintf(j->reason, sizeof j->reason, "Execution failed");
        }
        job_set_state(j, JOB_FAILED);
        char detail[REASON_LEN + 48];
        snprintf(detail, sizeof detail, "Worker %d, Reason: %s", c->worker_id, j->reason);
        log_job_state_change(j, prev, JOB_FAILED, detail);
        notify_job_failed(j);
        deps_on_job_state(j);
    }

    g_pass_wanted = 1;                      /* §4A: a job finished */
}

/* "<job_id>\n<raw bytes>" (§5B, §6) */
static void on_job_output(conn_t *c, char *payload, uint32_t len) {
    char *nl = memchr(payload, '\n', len);
    if (!nl) {
        log_line(TAG, "Malformed JOB_OUTPUT from Worker %d", c->worker_id);
        return;
    }
    *nl = '\0';
    int id = -1;
    if (parse_int(payload, 1, INT_MAX, &id) < 0) {
        log_line(TAG, "Malformed job id in JOB_OUTPUT from Worker %d", c->worker_id);
        return;
    }
    job_t *j = job_find(id);
    if (!j || (j->state != JOB_RUNNING && j->state != JOB_CANCELLED) ||
        j->worker_id != c->worker_id) {
        return;     /* ignore stale output from an old or finished run */
    }
    size_t hdr_len = (size_t)(nl - payload) + 1;
    size_t data_len = len > hdr_len ? (size_t)len - hdr_len : 0;
    if (data_len > 0) {
        logbuf_append(j, payload + hdr_len, data_len);
    }
}

/* "<job_id> <follow 0|1>" (§6) */
static void on_logs_req(conn_t *c, char *payload) {
    int id = -1, follow = 0;
    char extra;
    if (sscanf(payload, "%d %d %c", &id, &follow, &extra) != 2 || id < 1 ||
        (follow != 0 && follow != 1)) {
        conn_sendf(c, MSG_ERROR, "Usage: logs <job_id> [-f]");
        return;
    }
    job_t *j = job_find(id);
    if (!j) {
        conn_sendf(c, MSG_ERROR, "Job %d does not exist", id);
        return;
    }

    logbuf_unsubscribe_conn(c->id);
    logbuf_send_snapshot(j->log, c);

    if (!follow) {
        conn_sendf(c, MSG_LOGS_END, "%d 0", j->id);
        log_line(TAG, "Client '%s' requested Job %d logs", c->user, j->id);
        return;
    }

    log_line(TAG, "Client '%s' following Job %d logs", c->user, j->id);
    if (job_state_is_terminal(j->state)) {
        conn_sendf(c, MSG_LOGS_END, "%d 1", j->id);
        return;
    }
    if (logbuf_subscribe(j, c->id) < 0) {
        conn_sendf(c, MSG_ERROR, "Scheduler out of memory");
    }
}

/* "<job_id>" (§6): client pressed Ctrl+C while following */
static void on_logs_stop(conn_t *c, char *payload) {
    int id = -1;
    if (parse_int(payload, 1, INT_MAX, &id) == 0) {
        job_t *j = job_find(id);
        if (j) logbuf_unsubscribe(j, c->id);
        log_line(TAG, "Client '%s' stopped following Job %d logs", c->user, id);
    } else {
        logbuf_unsubscribe_conn(c->id);
    }
}

/* "<job_id>" (§5C): cancel a QUEUED, WAITING, or RUNNING job. */
static void on_cancel(conn_t *c, char *payload) {
    int id = -1;
    if (parse_int(payload, 1, INT_MAX, &id) < 0) {
        conn_sendf(c, MSG_ERROR, "Usage: cancel <job_id>");
        return;
    }
    job_t *j = job_find(id);
    if (!j) {
        conn_sendf(c, MSG_ERROR, "Job %d does not exist", id);
        return;
    }
    if (job_state_is_terminal(j->state)) {
        conn_sendf(c, MSG_ERROR, "Job %d cannot be cancelled (already %s)",
                   j->id, job_state_name(j->state));
        return;
    }

    job_state_t prev = j->state;
    j->migrating = 0;
    snprintf(j->reason, sizeof j->reason, "Cancelled by %s", c->user);
    j->end_ms = now_ms();

    if (prev == JOB_RUNNING) {
        worker_t *w = worker_find(j->worker_id);
        if (w) {
            conn_t *wc = conn_find(w->conn);
            if (wc) conn_sendf(wc, MSG_CANCEL_JOB, "%d Cancelled by %s", j->id, c->user);
            worker_release(w, j);
        }
        job_set_state(j, JOB_CANCELLED);
        char detail[96];
        snprintf(detail, sizeof detail, "kill sent, requested by %s", c->user);
        log_job_state_change(j, prev, JOB_CANCELLED, detail);
    } else {
        job_set_state(j, JOB_CANCELLED);
        char detail[96];
        snprintf(detail, sizeof detail, "requested by %s", c->user);
        log_job_state_change(j, prev, JOB_CANCELLED, detail);
    }

    g_pass_wanted = 1;
    conn_sendf(c, MSG_CANCEL_RESP, "[Client] Job %d cancelled.", j->id);
    notify_owner(j, "Job %d %s -> CANCELLED (requested by %s).",
                 j->id, job_state_name(prev), c->user);
    deps_on_job_state(j);
}

/* "<job_id>" (§14): stop a RUNNING job (SIGTERM, SIGKILL 2 s later on the worker)
 * and put it back in the queue with no attempt used. It goes back to QUEUED only
 * when the worker reports the job gone, so its last checkpoint (saved on SIGTERM)
 * has arrived first. The pass then avoids the worker it left if another qualifies. */
static void resume_note(const job_t *j, char *buf, size_t cap) {
    if (j->ckpt_seq > 0) snprintf(buf, cap, "resume from checkpoint #%d", j->ckpt_seq);
    else                 snprintf(buf, cap, "restart from the beginning (no checkpoint yet)");
}

static void on_migrate(conn_t *c, char *payload) {
    int id = -1;
    if (parse_int(payload, 1, INT_MAX, &id) < 0) { conn_sendf(c, MSG_ERROR, "Usage: migrate <job_id>"); return; }
    job_t *j = job_find(id);
    if (!j) { conn_sendf(c, MSG_ERROR, "Job %d does not exist", id); return; }
    if (j->state != JOB_RUNNING) {
        conn_sendf(c, MSG_ERROR, "Job %d is not RUNNING (it is %s); only a RUNNING job can be migrated",
                   j->id, job_state_name(j->state));
        return;
    }
    if (j->migrating) { conn_sendf(c, MSG_ERROR, "Job %d is already being migrated", j->id); return; }
    if (j->preempted_for) {
        conn_sendf(c, MSG_ERROR, "Job %d is being preempted by Job %d and will be re-queued anyway",
                   j->id, j->preempted_for);
        return;
    }
    worker_t *w = worker_find(j->worker_id);
    conn_t *wc = w ? conn_find(w->conn) : NULL;
    if (!wc) { conn_sendf(c, MSG_ERROR, "Job %d: Worker %d is unreachable", j->id, j->worker_id); return; }

    conn_sendf(wc, MSG_MIGRATE, "%d", j->id);
    j->migrating = 1;
    j->exclude_worker = w->id;
    char note[64];
    resume_note(j, note, sizeof note);
    log_line(TAG, "Job %d MIGRATE requested by %s: stopping it on Worker %d (SIGTERM, SIGKILL after 2 s); it will %s",
             j->id, c->user, w->id, note);
    conn_sendf(c, MSG_MIGRATE_RESP, "[Client] Migrating Job %d off Worker %d. It will %s.", j->id, w->id, note);
}

/* The worker reported a migrating job gone: RUNNING -> QUEUED, no attempt used. */
static void migrate_requeue(job_t *j, int from_worker) {
    j->migrating = 0;
    j->worker_id = 0;
    j->rss_kb = 0;
    j->have_telemetry = 0;
    j->nomatch_logged = 0;
    j->reason[0] = '\0';
    j->exit_code = 0;
    j->term_signal = 0;
    job_set_state(j, JOB_QUEUED);
    char note[64], detail[128];
    resume_note(j, note, sizeof note);
    snprintf(detail, sizeof detail, "migrated off Worker %d, no attempt used; will %s", from_worker, note);
    log_job_state_change(j, JOB_RUNNING, JOB_QUEUED, detail);
    if (j->ckpt_seq > 0)
        notify_owner(j, "Job %d stopped on Worker %d and moved back to QUEUED; it resumes from checkpoint #%d.",
                     j->id, from_worker, j->ckpt_seq);
    else
        notify_owner(j, "Job %d stopped on Worker %d and moved back to QUEUED; it has no checkpoint, so it restarts from the beginning.",
                     j->id, from_worker);
}

/* ------------------------------------------------------------------ dispatch */

static int is_client_request(uint16_t t) {
    return t >= MSG_NODES_REQ && t <= MSG_MIGRATE_REQ;
}

void handle_msg(conn_t *c, uint16_t type, char *payload, uint32_t len) {
    if (type == MSG_HELLO_CLIENT)    { on_hello(c, payload, len); return; }
    if (type == MSG_REGISTER_WORKER) { on_register(c, payload); return; }

    if (c->kind == CONN_NEW) {
        reject_and_close(c, "First message must be HELLO_CLIENT or REGISTER_WORKER");
        return;
    }

    if (c->kind == CONN_CLIENT) {
        switch (type) {
        case MSG_NODES_REQ:  on_nodes(c); return;
        case MSG_STATUS_REQ: on_status(c, payload); return;
        case MSG_SUBMIT:     on_submit(c, payload); return;
        case MSG_LOGS_REQ:   on_logs_req(c, payload); return;
        case MSG_LOGS_STOP:       on_logs_stop(c, payload); return;
        case MSG_CANCEL_REQ:      on_cancel(c, payload); return;
        case MSG_CRONS_REQ:       cron_handle_list(c); return;
        case MSG_CANCEL_CRON_REQ: cron_handle_cancel(c, payload); return;
        case MSG_MIGRATE_REQ:     on_migrate(c, payload); return;
        default:
            if (is_client_request(type)) conn_sendf(c, MSG_ERROR, "Command not available yet");
            else conn_sendf(c, MSG_ERROR, "Unexpected message type %u from a client", type);
            return;
        }
    }

    /* CONN_WORKER */
    switch (type) {
    case MSG_HEARTBEAT:  on_heartbeat(c, payload); return;
    case MSG_JOB_DONE:   on_job_done(c, payload); return;
    case MSG_JOB_OUTPUT: on_job_output(c, payload, len); return;
    case MSG_DRAIN:      on_drain(c); return;
    case MSG_CACHE_HAVE: {                  /* §13: full list of cached hashes, replaces the old one */
        worker_t *w = worker_find(c->worker_id);
        if (w && worker_set_hashes(w, payload) >= 0)
            log_line(TAG, "Worker %d has %d cached binar%s", w->id, w->nhashes, w->nhashes == 1 ? "y" : "ies");
        return;
    }
    case MSG_CACHE_MISS: {                  /* "<job_id> <hash>" */
        worker_t *w = worker_find(c->worker_id);
        int id; char hash[HASH_HEX_LEN + 1];
        if (w && sscanf(payload, "%d %64s", &id, hash) == 2) sched_on_cache_miss(w, id, hash);
        return;
    }
    case MSG_CHECKPOINT: {                  /* §14 */
        worker_t *w = worker_find(c->worker_id);
        if (w) ckpt_on_msg(w, payload, len);
        return;
    }
    default:
        log_line(TAG, "Ignoring unexpected message type %u from Worker %d", type, c->worker_id);
        return;
    }
}

void handle_close(conn_t *c) {
    if (c->kind == CONN_CLIENT) {
        log_line(TAG, "Client '%s' disconnected", c->user);
        logbuf_unsubscribe_conn(c->id);
        for (int id = FIRST_JOB_ID; id < FIRST_JOB_ID + jobs_count(); id++) {
            job_t *j = job_find(id);
            if (j->owner_conn == c->id) j->owner_conn = -1;
        }
    } else if (c->kind == CONN_WORKER) {
        worker_t *w = worker_find(c->worker_id);
        if (w && w->state == WORKER_DRAINING && w->njobs == 0) {
            /* §9: a drained worker leaves on purpose; there is nothing to rescue. */
            worker_set_state(w, WORKER_DEAD, "drained and exited");
        } else if (w && w->state != WORKER_DEAD) {
            /* §4C: a dropped connection counts as missed heartbeats, not instant death.
             * The worker goes SUSPECTED now, and workers_check_heartbeats() declares it
             * DEAD and rescues its jobs about 6 s after its last heartbeat, as in the
             * spec's example session. It can't come back under this ID: it has no
             * connection, and a reconnecting worker registers with a new ID. */
            if (w->state == WORKER_ALIVE) {
                worker_set_state(w, WORKER_SUSPECTED, "connection lost");
                worker_notify_job_owners(w, "WARNING: Worker %d SUSPECTED (connection lost).", w->id);
            } else {
                log_line(TAG, "Worker %d connection lost (%s); DEAD when its heartbeats time out",
                         w->id, worker_state_name(w->state));
            }
        }
        if (w) w->conn = -1;
    }
}
