/* Job dependencies and groups (§8).
 *
 *   - `-group <id>` tags a job with a positive group ID.
 *   - `-depends-on <list>` accepts job IDs and `g<id>` group references.
 *     Group references `g<id>` are resolved at submit time into the set of job
 *     IDs currently in that group; jobs joining the group later have no effect.
 *   - Unknown job IDs or empty/nonexistent groups are rejected at submit time.
 *   - A job with dependencies starts in WAITING (ignored by step 1 of the pass).
 *     Once every dependency is COMPLETED, it transitions WAITING -> QUEUED.
 *   - If any dependency ends up FAILED, FAILED_PERMANENT, or CANCELLED, the
 *     waiting job transitions WAITING -> CANCELLED, cascading down the chain.
 */
#include "scheduler.h"
#include "log.h"
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int parse_pos_int(const char *s, int *out) {
    if (!s || !isdigit((unsigned char)s[0])) return -1;
    char *end = NULL;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (errno || end == s || *end != '\0' || v < 1 || v > INT_MAX) return -1;
    *out = (int)v;
    return 0;
}

static int add_unique_id(int **arr, int *n, int *cap, int id) {
    for (int i = 0; i < *n; i++) {
        if ((*arr)[i] == id) return 0;
    }
    if (*n == *cap) {
        int ncap = *cap ? *cap * 2 : 8;
        int *nb = realloc(*arr, (size_t)ncap * sizeof *nb);
        if (!nb) return -1;
        *arr = nb;
        *cap = ncap;
    }
    (*arr)[(*n)++] = id;
    return 0;
}

int deps_resolve(const char *spec, int **out_ids, int *out_n, char *err, size_t err_cap) {
    *out_ids = NULL;
    *out_n = 0;
    if (!spec || !*spec) {
        snprintf(err, err_cap, "Malformed depends list");
        return -1;
    }

    int *ids = NULL;
    int n = 0, cap = 0;
    const char *p = spec;

    for (;;) {
        const char *comma = strchr(p, ',');
        size_t len = comma ? (size_t)(comma - p) : strlen(p);
        if (len == 0 || len >= 64) {
            snprintf(err, err_cap, "Malformed depends list");
            free(ids);
            return -1;
        }

        char tok[64];
        memcpy(tok, p, len);
        tok[len] = '\0';

        if (tok[0] == 'g') {
            int gid = 0;
            if (parse_pos_int(tok + 1, &gid) < 0) {
                snprintf(err, err_cap, "Invalid group '%s' in depends", tok);
                free(ids);
                return -1;
            }
            int found = 0;
            int total = jobs_count();
            for (int id = FIRST_JOB_ID; id < FIRST_JOB_ID + total; id++) {
                const job_t *gj = job_find(id);
                if (gj && gj->group_id == gid) {
                    if (add_unique_id(&ids, &n, &cap, gj->id) < 0) {
                        snprintf(err, err_cap, "Scheduler out of memory");
                        free(ids);
                        return -1;
                    }
                    found++;
                }
            }
            if (found == 0) {
                snprintf(err, err_cap, "Group g%d does not exist", gid);
                free(ids);
                return -1;
            }
        } else {
            int jid = 0;
            if (parse_pos_int(tok, &jid) < 0) {
                snprintf(err, err_cap, "Invalid job ID '%s' in depends", tok);
                free(ids);
                return -1;
            }
            if (!job_find(jid)) {
                snprintf(err, err_cap, "Job %d does not exist", jid);
                free(ids);
                return -1;
            }
            if (add_unique_id(&ids, &n, &cap, jid) < 0) {
                snprintf(err, err_cap, "Scheduler out of memory");
                free(ids);
                return -1;
            }
        }

        if (!comma) break;
        p = comma + 1;
    }

    *out_ids = ids;
    *out_n = n;
    return 0;
}

void deps_format_wait_note(const job_t *j, char *buf, size_t cap) {
    if (!buf || cap == 0) return;
    buf[0] = '\0';
    if (!j || j->ndeps <= 0) return;

    /* List dependencies not yet COMPLETED; if all already finished, list all deps. */
    int unmet = 0, first_id = 0;
    for (int i = 0; i < j->ndeps; i++) {
        const job_t *d = job_find(j->deps[i]);
        if (!d || d->state != JOB_COMPLETED) {
            if (unmet == 0) first_id = j->deps[i];
            unmet++;
        }
    }
    int use_unmet = (unmet > 0);
    int count = use_unmet ? unmet : j->ndeps;
    if (count == 1) {
        int only_id = use_unmet ? first_id : j->deps[0];
        snprintf(buf, cap, "WAITING on Job %d", only_id);
        return;
    }

    int pos = snprintf(buf, cap, "WAITING on Jobs ");
    if (pos < 0 || (size_t)pos >= cap) return;
    int printed = 0;
    for (int i = 0; i < j->ndeps; i++) {
        const job_t *d = job_find(j->deps[i]);
        if (use_unmet && d && d->state == JOB_COMPLETED) continue;
        char item[24];
        int ilen = snprintf(item, sizeof item, "%s%d", printed ? ", " : "", j->deps[i]);
        if (ilen < 0) break;
        if ((size_t)pos + (size_t)ilen + 6 >= cap) {
            snprintf(buf + pos, cap - (size_t)pos, ", ...");
            return;
        }
        memcpy(buf + pos, item, (size_t)ilen + 1);
        pos += ilen;
        printed++;
    }
}

static int job_depends_on(const job_t *j, int dep_id) {
    for (int i = 0; i < j->ndeps; i++) {
        if (j->deps[i] == dep_id) return 1;
    }
    return 0;
}

static int all_deps_completed(const job_t *j) {
    for (int i = 0; i < j->ndeps; i++) {
        const job_t *d = job_find(j->deps[i]);
        if (!d || d->state != JOB_COMPLETED) return 0;
    }
    return 1;
}

static const job_t *first_failed_dep(const job_t *j) {
    for (int i = 0; i < j->ndeps; i++) {
        const job_t *d = job_find(j->deps[i]);
        if (d && (d->state == JOB_FAILED || d->state == JOB_FAILED_PERMANENT ||
                  d->state == JOB_CANCELLED)) {
            return d;
        }
    }
    return NULL;
}

static void promote_waiting_job(job_t *w) {
    job_set_state(w, JOB_QUEUED);
    log_job_state_change(w, JOB_WAITING, JOB_QUEUED, "dependency satisfied");
    notify_owner(w, "Job %d moved from WAITING to QUEUED (dependency satisfied).", w->id);
    g_pass_wanted = 1;
}

static void cancel_waiting_job(job_t *w, const job_t *bad_dep) {
    w->end_ms = now_ms();
    snprintf(w->reason, sizeof w->reason, "Dependency Job %d %s",
             bad_dep->id, job_state_name(bad_dep->state));
    job_set_state(w, JOB_CANCELLED);
    char detail[96];
    snprintf(detail, sizeof detail, "dependency Job %d %s",
             bad_dep->id, job_state_name(bad_dep->state));
    log_job_state_change(w, JOB_WAITING, JOB_CANCELLED, detail);
    notify_owner(w, "Job %d WAITING -> CANCELLED (dependency Job %d %s).",
                 w->id, bad_dep->id, job_state_name(bad_dep->state));
    g_pass_wanted = 1;
}

void deps_check_after_submit(job_t *j) {
    if (!j || j->state != JOB_WAITING) return;
    const job_t *bad = first_failed_dep(j);
    if (bad) {
        cancel_waiting_job(j, bad);
        deps_on_job_state(j);
        return;
    }
    if (all_deps_completed(j)) {
        promote_waiting_job(j);
    }
}

void deps_on_job_state(const job_t *changed) {
    if (!changed) return;
    int total = jobs_count();

    if (changed->state == JOB_COMPLETED) {
        for (int id = FIRST_JOB_ID; id < FIRST_JOB_ID + total; id++) {
            job_t *w = job_find(id);
            if (!w || w->state != JOB_WAITING) continue;
            if (job_depends_on(w, changed->id) && all_deps_completed(w)) {
                promote_waiting_job(w);
            }
        }
        return;
    }

    if (changed->state == JOB_FAILED || changed->state == JOB_FAILED_PERMANENT ||
        changed->state == JOB_CANCELLED) {
        const job_t **q = malloc((size_t)(total + 1) * sizeof *q);
        if (!q) {
            /* Fallback fixed-point cascade if malloc ever fails. */
            int progressed = 1;
            while (progressed) {
                progressed = 0;
                for (int id = FIRST_JOB_ID; id < FIRST_JOB_ID + total; id++) {
                    job_t *w = job_find(id);
                    if (!w || w->state != JOB_WAITING) continue;
                    const job_t *bad = first_failed_dep(w);
                    if (bad) {
                        cancel_waiting_job(w, bad);
                        progressed = 1;
                    }
                }
            }
            return;
        }

        int head = 0, tail = 0;
        q[tail++] = changed;
        while (head < tail) {
            const job_t *u = q[head++];
            for (int id = FIRST_JOB_ID; id < FIRST_JOB_ID + total; id++) {
                job_t *w = job_find(id);
                if (!w || w->state != JOB_WAITING) continue;
                if (job_depends_on(w, u->id)) {
                    cancel_waiting_job(w, u);
                    q[tail++] = w;
                }
            }
        }
        free(q);
    }
}
