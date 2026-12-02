/* Binary transfer and PATH command detection on the scheduler (§1, §13).
 *
 * Day 2: detects bare PATH commands vs local executable files, reads the
 * binary from disk, and packs MSG_ASSIGN_JOB with the metadata header line
 * followed by raw binary bytes. Day 8 adds SHA-256 content hashing and per-worker
 * cache tracking: a worker that already has the hash gets a header and no bytes (§13).
 */
#include "scheduler.h"
#include "log.h"
#include "net.h"
#include "sha256.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define MAX_BINARY_BYTES (MAX_FRAME_PAYLOAD - 4096u)

int sched_is_bare_cmd(const char *cmd) {
    if (!cmd || !cmd[0]) return 0;
    return strchr(cmd, '/') == NULL;
}

int sched_find_in_path(const char *cmd, char *resolved_out, size_t cap) {
    if (!sched_is_bare_cmd(cmd)) return -1;

    const char *path_env = getenv("PATH");
    if (!path_env || !path_env[0]) path_env = "/usr/local/bin:/usr/bin:/bin";

    char *copy = strdup(path_env);
    if (!copy) return -1;

    int found = -1;
    char *save = NULL;
    for (char *dir = strtok_r(copy, ":", &save); dir; dir = strtok_r(NULL, ":", &save)) {
        if (!dir[0]) dir = ".";
        char candidate[PATH_MAX];
        int n = snprintf(candidate, sizeof candidate, "%s/%s", dir, cmd);
        if (n < 0 || (size_t)n >= sizeof candidate) continue;

        struct stat st;
        if (stat(candidate, &st) == 0 && S_ISREG(st.st_mode) && access(candidate, X_OK) == 0) {
            if (resolved_out && cap > 0) {
                snprintf(resolved_out, cap, "%s", candidate);
            }
            found = 0;
            break;
        }
    }
    free(copy);
    return found;
}

int sched_load_binary(job_t *j, void **data_out, size_t *len_out) {
    if (!j || !data_out || !len_out) return -1;
    *data_out = NULL;
    *len_out = 0;

    /* Bare command name (e.g. `ls`): worker runs it directly via execvp() in PATH (§1). */
    if (sched_is_bare_cmd(j->binary)) {
        j->is_path_cmd = 1;
        return 0;
    }

    struct stat st;
    if (stat(j->binary, &st) != 0 || !S_ISREG(st.st_mode) || access(j->binary, R_OK) != 0) {
        /* Spec §13: if the scheduler cannot read the program, run it by path on the worker
         * without file transfer (worker's execvp will run it or report exit code 127). */
        j->is_path_cmd = 1;
        return 0;
    }

    if (st.st_size < 0 || (uint64_t)st.st_size > MAX_BINARY_BYTES) {
        log_line("SCHEDULER", "Job %d: binary '%s' is too large (%lld bytes)",
                 j->id, j->binary, (long long)st.st_size);
        return -1;
    }

    size_t size = (size_t)st.st_size;
    FILE *fp = fopen(j->binary, "rb");
    if (!fp) {
        j->is_path_cmd = 1;
        return 0;
    }

    unsigned char *buf = malloc(size ? size : 1);
    if (!buf) {
        fclose(fp);
        return -1;
    }

    if (size > 0 && fread(buf, 1, size, fp) != size) {
        free(buf);
        fclose(fp);
        return -1;
    }
    fclose(fp);

    j->is_path_cmd = 0;
    *data_out = buf;
    *len_out = size;
    return 0;
}

int sched_send_assign_job(worker_t *w, const job_t *j, const void *bin_data, size_t bin_len) {
    if (!w || !j) return -1;
    conn_t *c = conn_find(w->conn);
    if (!c) return -1;

    int has_file = (!j->is_path_cmd && bin_data != NULL && bin_len > 0);
    const char *hash = (has_file && j->bin_hash[0]) ? j->bin_hash : "-";
    int cached = has_file && worker_has_hash(w, hash);   /* §13: worker already has these bytes */
    int send_bytes = has_file && !cached;

    char hdr[PATH_MAX + 256];
    int hdr_len = snprintf(hdr, sizeof hdr,
                           "id=%d cores=%d ram=%d gpu=%d time=%d path_cmd=%d cached=%d hash=%s cmd=%s\n",
                           j->id, j->cores, j->ram_mb, j->gpu, j->time_limit_s,
                           j->is_path_cmd ? 1 : 0, cached, hash, j->binary);
    if (hdr_len < 0 || (size_t)hdr_len >= sizeof hdr) return -1;

    size_t payload_len = (size_t)hdr_len + (send_bytes ? bin_len : 0);
    if (payload_len > MAX_FRAME_PAYLOAD) return -1;

    unsigned char *frame = malloc(payload_len);
    if (!frame) return -1;

    memcpy(frame, hdr, (size_t)hdr_len);
    if (send_bytes) {
        memcpy(frame + hdr_len, bin_data, bin_len);
    }

    int rc = conn_send(c, MSG_ASSIGN_JOB, frame, (uint32_t)payload_len);
    free(frame);
    if (rc < 0) return -1;

    if (cached) {
        log_line("SCHEDULER", "Job %d: Worker %d already has %s (%.8s), not sending the file",
                 j->id, w->id, j->binary, hash);
    } else if (send_bytes) {
        log_line("SCHEDULER", "Job %d: sent %s (%zu bytes) -> Worker %d",
                 j->id, j->binary, bin_len, w->id);
    } else {
        log_line("SCHEDULER", "Job %d: assigned command %s (no file transfer) -> Worker %d",
                 j->id, j->binary, w->id);
    }
    return 0;
}

/* Loads binary, queues MSG_ASSIGN_JOB on w->conn, marks j RUNNING on w,
 * logs the job state transition (§7), and pushes the RUNNING [Event] to j's owner (§3). */
int sched_assign_job(worker_t *w, job_t *j) {
    if (!w || !j) return -1;
    void *bin_data = NULL;
    size_t bin_len = 0;
    if (sched_load_binary(j, &bin_data, &bin_len) < 0) return -1;
    if (bin_len > 0) sha256_hex(bin_data, bin_len, j->bin_hash);   /* §13: hash by content */
    else j->bin_hash[0] = '\0';
    /* p.18 "After a worker is chosen": the saved checkpoint first (§14), then the binary. */
    conn_t *wc = conn_find(w->conn);
    int rc = wc ? ckpt_send(wc, j) : -1;
    if (rc == 0) rc = sched_send_assign_job(w, j, bin_data, bin_len);
    free(bin_data);
    if (rc < 0) return -1;

    job_state_t prev = (j->state == JOB_RUNNING) ? JOB_QUEUED : j->state;
    j->worker_id = w->id;
    if (!j->start_ms) j->start_ms = now_ms();
    job_set_state(j, JOB_RUNNING);

    char detail[64];
    if (j->attempts > 0)
        snprintf(detail, sizeof detail, "on Worker %d, attempt %d", w->id, j->attempts + 1);
    else
        snprintf(detail, sizeof detail, "on Worker %d", w->id);
    log_job_state_change(j, prev, JOB_RUNNING, detail);
    notify_job_running(j, w->id);
    return 0;
}

/* §13: the worker had the hash on record but not the file (evicted or deleted).
 * Forget the hash and send the whole file; the job stays RUNNING and the miss
 * costs no attempt. If the file cannot be sent the job fails. */
void sched_on_cache_miss(worker_t *w, int job_id, const char *hash) {
    job_t *j = job_find(job_id);
    if (!j || j->state != JOB_RUNNING || j->worker_id != w->id) {
        log_line("SCHEDULER", "Ignoring stale CACHE_MISS for Job %d from Worker %d", job_id, w->id);
        return;
    }
    worker_forget_hash(w, hash);
    log_line("SCHEDULER", "Job %d: Worker %d lost cached %.8s, resending the full file (no attempt used)",
             j->id, w->id, hash);

    void *data = NULL;
    size_t len = 0;
    int rc = sched_load_binary(j, &data, &len);
    if (rc == 0 && len > 0) {
        sha256_hex(data, len, j->bin_hash);
        rc = sched_send_assign_job(w, j, data, len);
    } else if (rc == 0) {
        rc = -1;                        /* the file vanished on the scheduler too */
    }
    free(data);
    if (rc == 0) return;

    snprintf(j->reason, sizeof j->reason, "Scheduler could not resend binary '%.100s'", j->binary);
    worker_release(w, j);
    j->end_ms = now_ms();
    job_set_state(j, JOB_FAILED);
    log_job_state_change(j, JOB_RUNNING, JOB_FAILED, j->reason);
    notify_job_failed(j);
    deps_on_job_state(j);
    g_pass_wanted = 1;
}

/* §13 tiebreak needs the hash before the job is assigned. Computed once per job
 * (assignment hashes again from the bytes it sends). 1 = j->bin_hash is valid. */
int sched_hash_binary(job_t *j) {
    if (j->hash_tried) return j->bin_hash[0] != '\0';
    j->hash_tried = 1;
    j->bin_hash[0] = '\0';
    if (sched_is_bare_cmd(j->binary)) return 0;
    void *data = NULL;
    size_t len = 0;
    if (sched_load_binary(j, &data, &len) == 0 && len > 0) sha256_hex(data, len, j->bin_hash);
    free(data);
    return j->bin_hash[0] != '\0';
}
