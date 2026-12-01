/* Checkpoint directory and restore on the worker (§14).
 *
 * Every job gets <job_dir>/checkpoint, owned by nobody and exported to the job
 * as $OSN_CHECKPOINT_DIR. A job that saves its progress there as the single file
 * "state" can be restarted elsewhere: the scheduler sends the latest checkpoint
 * as MSG_CHECKPOINT ("<job_id> <seq>\n<bytes>") before the job's ASSIGN_JOB, the
 * worker keeps it here, and staging writes it back as checkpoint/state before exec.
 */
#include "worker.h"
#include "log.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct { int id, seq; char *data; size_t len; } pending_t;
static pending_t *g_pend;
static int g_npend, g_pend_cap;

static pending_t *find_pending(int id) {
    for (int i = 0; i < g_npend; i++)
        if (g_pend[i].id == id) return &g_pend[i];
    return NULL;
}

static void drop_pending(pending_t *p) {
    free(p->data);
    *p = g_pend[--g_npend];
}

/* MSG_CHECKPOINT from the scheduler. Keeps the newest one per job. */
void worker_ckpt_receive(const msg_t *m) {
    int id = 0, seq = 0, off = 0;
    const char *nl = m->payload ? memchr(m->payload, '\n', m->len) : NULL;
    if (!nl || sscanf(m->payload, "%d %d%n", &id, &seq, &off) < 2 || id < 1) {
        log_line(WORKER_TAG, "ERROR: malformed CHECKPOINT ignored.");
        return;
    }
    size_t hdr = (size_t)(nl - m->payload) + 1, len = m->len - hdr;
    char *copy = malloc(len ? len : 1);
    if (!copy) return;
    memcpy(copy, m->payload + hdr, len);

    pending_t *p = find_pending(id);
    if (!p) {
        if (g_npend == g_pend_cap) {
            int ncap = g_pend_cap ? g_pend_cap * 2 : 8;
            pending_t *n = realloc(g_pend, (size_t)ncap * sizeof *n);
            if (!n) { free(copy); return; }
            g_pend = n;
            g_pend_cap = ncap;
        }
        p = &g_pend[g_npend++];
        p->data = NULL;
    }
    free(p->data);
    p->id = id; p->seq = seq; p->data = copy; p->len = len;
    log_line(WORKER_TAG, "Job %d: checkpoint #%d (%zu bytes) received, waiting for the job.", id, seq, len);
}

/* Create <job_dir>/checkpoint and put a pending checkpoint in it. Called by
 * staging once the job is certain to start here. 0 = ok, -1 = failed. */
int worker_ckpt_prepare(worker_job_spec_t *spec) {
    int n = snprintf(spec->ckpt_dir, sizeof spec->ckpt_dir, "%s/%s", spec->job_dir, CKPT_SUBDIR);
    if (n < 0 || (size_t)n >= sizeof spec->ckpt_dir) return -1;
    if (mkdir(spec->ckpt_dir, 0755) < 0 && errno != EEXIST) {
        log_line(WORKER_TAG, "Job %d: cannot create %s: %s", spec->id, spec->ckpt_dir, strerror(errno));
        return -1;
    }
    (void)chmod(spec->ckpt_dir, 0755);

    pending_t *p = find_pending(spec->id);
    if (!p) return 0;
    char path[PATH_MAX + 32], tmp[PATH_MAX + 48];
    snprintf(path, sizeof path, "%s/%s", spec->ckpt_dir, CKPT_FILE);
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    int ok = fd >= 0;
    for (size_t off = 0; ok && off < p->len;) {
        ssize_t w = write(fd, p->data + off, p->len - off);
        if (w < 0 && errno == EINTR) continue;
        if (w <= 0) ok = 0; else off += (size_t)w;
    }
    if (fd >= 0 && close(fd) < 0) ok = 0;
    if (ok && rename(tmp, path) < 0) ok = 0;
    if (!ok) {
        unlink(tmp);
        log_line(WORKER_TAG, "Job %d: could not place the checkpoint: %s", spec->id, strerror(errno));
        return -1;
    }
    log_line(WORKER_TAG, "Job %d: restored checkpoint #%d (%zu bytes) into %s.", spec->id, p->seq, p->len, spec->ckpt_dir);
    drop_pending(p);
    return 0;
}
