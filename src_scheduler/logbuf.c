/* Per-job 64 KB output ring buffer and live log-follow subscriptions (§6).
 *
 * Workers stream stdout/stderr chunks as MSG_JOB_OUTPUT while a job runs.
 * Each job retains up to LOG_RING_CAP (64 KB) of its most recent output in a
 * circular buffer so plain `logs <id>` works even after the job has finished,
 * while clients subscribed via `logs <id> -f` receive live MSG_LOGS_DATA pushes
 * immediately and a final MSG_LOGS_END ("<id> 1") when the job terminates.
 */
#include "scheduler.h"
#include <stdlib.h>
#include <string.h>

struct logbuf {
    char   buf[LOG_RING_CAP];
    size_t head;        /* index of oldest valid byte (0 .. LOG_RING_CAP - 1) */
    size_t len;         /* count of valid bytes stored (0 .. LOG_RING_CAP) */
    int   *subs;        /* connection IDs actively following this job (`logs -f`) */
    int    nsubs;
    int    sub_cap;
};

static struct logbuf *logbuf_ensure(job_t *j) {
    if (!j) return NULL;
    if (!j->log) {
        j->log = calloc(1, sizeof *j->log);
    }
    return j->log;
}

void logbuf_append(job_t *j, const char *data, size_t len) {
    if (!j || !data || len == 0) return;
    struct logbuf *lb = logbuf_ensure(j);
    if (!lb) return;

    /* 1. Store into the 64 KB circular buffer, evicting oldest bytes if needed. */
    if (len >= LOG_RING_CAP) {
        memcpy(lb->buf, data + (len - LOG_RING_CAP), LOG_RING_CAP);
        lb->head = 0;
        lb->len = LOG_RING_CAP;
    } else {
        if (lb->len + len > LOG_RING_CAP) {
            size_t drop = (lb->len + len) - LOG_RING_CAP;
            lb->head = (lb->head + drop) % LOG_RING_CAP;
            lb->len -= drop;
        }
        size_t write_pos = (lb->head + lb->len) % LOG_RING_CAP;
        size_t first = LOG_RING_CAP - write_pos;
        if (first > len) first = len;
        memcpy(lb->buf + write_pos, data, first);
        if (len > first) {
            memcpy(lb->buf, data + first, len - first);
        }
        lb->len += len;
    }

    /* 2. Push new bytes immediately to every active `logs -f` subscriber. */
    int i = 0;
    while (i < lb->nsubs) {
        conn_t *sc = conn_find(lb->subs[i]);
        if (!sc || sc->dead || sc->close_after_flush) {
            lb->subs[i] = lb->subs[--lb->nsubs];
            continue;
        }
        size_t off = 0;
        while (off < len) {
            size_t chunk = len - off;
            if (chunk > MAX_FRAME_PAYLOAD) chunk = MAX_FRAME_PAYLOAD;
            if (conn_send(sc, MSG_LOGS_DATA, data + off, (uint32_t)chunk) < 0) break;
            off += chunk;
        }
        i++;
    }
}

void logbuf_send_snapshot(const struct logbuf *lb, conn_t *c) {
    if (!lb || lb->len == 0 || !c || c->dead) return;

    size_t first = LOG_RING_CAP - lb->head;
    if (lb->len <= first) {
        (void)conn_send(c, MSG_LOGS_DATA, lb->buf + lb->head, (uint32_t)lb->len);
        return;
    }

    /* Wrapped around: linearize into one contiguous frame so a snapshot is one MSG_LOGS_DATA. */
    static char linear[LOG_RING_CAP];
    memcpy(linear, lb->buf + lb->head, first);
    memcpy(linear + first, lb->buf, lb->len - first);
    (void)conn_send(c, MSG_LOGS_DATA, linear, (uint32_t)lb->len);
}

int logbuf_subscribe(job_t *j, int conn_id) {
    if (!j || conn_id <= 0) return -1;
    struct logbuf *lb = logbuf_ensure(j);
    if (!lb) return -1;

    for (int i = 0; i < lb->nsubs; i++) {
        if (lb->subs[i] == conn_id) return 0;
    }
    if (lb->nsubs == lb->sub_cap) {
        int ncap = lb->sub_cap ? lb->sub_cap * 2 : 4;
        int *ns = realloc(lb->subs, (size_t)ncap * sizeof *ns);
        if (!ns) return -1;
        lb->subs = ns;
        lb->sub_cap = ncap;
    }
    lb->subs[lb->nsubs++] = conn_id;
    return 0;
}

void logbuf_unsubscribe(job_t *j, int conn_id) {
    if (!j || !j->log) return;
    struct logbuf *lb = j->log;
    for (int i = 0; i < lb->nsubs; i++) {
        if (lb->subs[i] == conn_id) {
            lb->subs[i] = lb->subs[--lb->nsubs];
            return;
        }
    }
}

void logbuf_unsubscribe_conn(int conn_id) {
    if (conn_id <= 0) return;
    for (int id = FIRST_JOB_ID; id < FIRST_JOB_ID + jobs_count(); id++) {
        job_t *j = job_find(id);
        if (j && j->log) logbuf_unsubscribe(j, conn_id);
    }
}

void logbuf_finish(job_t *j) {
    if (!j || !j->log) return;
    struct logbuf *lb = j->log;
    for (int i = 0; i < lb->nsubs; i++) {
        conn_t *sc = conn_find(lb->subs[i]);
        if (sc && !sc->dead && !sc->close_after_flush) {
            conn_sendf(sc, MSG_LOGS_END, "%d 1", j->id);
        }
    }
    lb->nsubs = 0;
}

void logbuf_free(struct logbuf *lb) {
    if (!lb) return;
    free(lb->subs);
    free(lb);
}
