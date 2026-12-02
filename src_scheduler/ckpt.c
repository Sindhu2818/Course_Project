/* Checkpoints on the scheduler (§14).
 *
 * Workers stat() each job's $OSN_CHECKPOINT_DIR/state every 500 ms and send a
 * changed file as MSG_CHECKPOINT "<job_id> <seq>\n<bytes>". The scheduler keeps
 * only the newest one per job, in memory, and numbers them itself (#1, #2, ...)
 * so the count carries on across workers: a job restored from #5 saves #6 next.
 *
 * Whenever the job starts on a worker again (migrate, preemption, dead worker),
 * ckpt_send() goes out right after step 3 of the pass picked that worker and
 * before MSG_ASSIGN_JOB, so the worker can put it in place before exec
 * ("After a worker is chosen", p.18).
 */
#include "scheduler.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TAG "SCHEDULER"

void ckpt_on_msg(worker_t *w, char *payload, uint32_t len) {
    char *nl = memchr(payload, '\n', len);
    int id = 0, wseq = 0;
    if (!nl || sscanf(payload, "%d %d", &id, &wseq) != 2 || id < 1) {
        log_line(TAG, "Malformed CHECKPOINT from Worker %d", w->id);
        return;
    }
    job_t *j = job_find(id);
    /* A migrating job's last checkpoint arrives just before its JOB_DONE, while it
     * is still RUNNING. Anything from a worker the job is not on is stale. */
    if (!j || j->state != JOB_RUNNING || j->worker_id != w->id) {
        log_line(TAG, "Ignoring stale CHECKPOINT for Job %d from Worker %d", id, w->id);
        return;
    }
    size_t hdr = (size_t)(nl - payload) + 1;
    size_t n = len - hdr;
    if (n > CKPT_MAX_BYTES) {
        log_line(TAG, "Job %d: checkpoint of %zu bytes from Worker %d is over the %u byte limit; ignored",
                 id, n, w->id, CKPT_MAX_BYTES);
        return;
    }
    void *copy = malloc(n ? n : 1);
    if (!copy) { log_line(TAG, "Job %d: out of memory storing a checkpoint", id); return; }
    memcpy(copy, payload + hdr, n);
    free(j->ckpt_data);
    j->ckpt_data = copy;
    j->ckpt_len = n;
    j->ckpt_seq++;
    j->ckpt_ms = now_ms();
    log_line(TAG, "Job %d: checkpoint #%d (%zu bytes) from Worker %d", j->id, j->ckpt_seq, n, w->id);
}

int ckpt_send(conn_t *c, const job_t *j) {
    if (!j->ckpt_seq || !j->ckpt_data) return 0;
    char hdr[48];
    int hl = snprintf(hdr, sizeof hdr, "%d %d\n", j->id, j->ckpt_seq);
    size_t total = (size_t)hl + j->ckpt_len;
    char *frame = malloc(total);
    if (!frame) return -1;
    memcpy(frame, hdr, (size_t)hl);
    memcpy(frame + hl, j->ckpt_data, j->ckpt_len);
    int rc = conn_send(c, MSG_CHECKPOINT, frame, (uint32_t)total);
    free(frame);
    if (rc == 0)
        log_line(TAG, "Job %d: sent checkpoint #%d (%zu bytes) -> Worker %d", j->id, j->ckpt_seq, j->ckpt_len, c->worker_id);
    return rc;
}
