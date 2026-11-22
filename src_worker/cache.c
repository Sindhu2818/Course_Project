/* Worker-side MSG_ASSIGN_JOB unpacking and binary staging into /tmp/osn_job_<id> (§1, §5A, §13).
 *
 * Day 2: parses the MSG_ASSIGN_JOB header and raw binary payload, creates
 * /tmp/osn_job_<id>, and writes transferred executables into the job directory
 * with 0755 permissions (or skips the copy for bare PATH commands).
 * Day 8 extends this file with local cache/ lookup and LRU eviction (§13).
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

static const char *safe_basename(const char *path) {
    if (!path || !path[0]) return "job_bin";
    const char *slash = strrchr(path, '/');
    const char *base = slash ? slash + 1 : path;
    if (!base[0] || !strcmp(base, ".") || !strcmp(base, "..")) return "job_bin";
    return base;
}

static int write_all_fd(int fd, const void *buf, size_t len) {
    const unsigned char *p = (const unsigned char *)buf;
    while (len > 0) {
        ssize_t w = write(fd, p, len);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += (size_t)w;
        len -= (size_t)w;
    }
    return 0;
}

int worker_parse_assign_job(const msg_t *m, worker_job_spec_t *out) {
    if (!m || !m->payload || !out || m->type != MSG_ASSIGN_JOB) return -1;
    memset(out, 0, sizeof *out);

    const char *nl = memchr(m->payload, '\n', m->len);
    if (!nl) return -1;

    size_t hdr_len = (size_t)(nl - m->payload);
    char hdr[PATH_MAX + 256];
    if (hdr_len >= sizeof hdr) return -1;
    memcpy(hdr, m->payload, hdr_len);
    hdr[hdr_len] = '\0';

    int matched = sscanf(hdr,
                         "id=%d cores=%d ram=%d gpu=%d time=%d path_cmd=%d cached=%d hash=%64s cmd=%4095[^\r\n]",
                         &out->id, &out->cores, &out->ram_mb, &out->gpu, &out->time_limit_s,
                         &out->is_path_cmd, &out->is_cached, out->hash, out->cmd);
    if (matched != 9) return -1;
    if (out->id < 1 || out->cores < 1 || out->ram_mb < 1 || out->gpu < 0 || out->time_limit_s < 1)
        return -1;

    size_t offset = hdr_len + 1;
    out->bin_len = (m->len > offset) ? (m->len - offset) : 0;
    out->bin_data = (out->bin_len > 0) ? (const void *)(m->payload + offset) : NULL;

    int dn = snprintf(out->job_dir, sizeof out->job_dir, "/tmp/osn_job_%d", out->id);
    if (dn < 0 || (size_t)dn >= sizeof out->job_dir) return -1;

    return 0;
}

int worker_stage_job_binary(worker_job_spec_t *spec) {
    if (!spec || spec->id < 1 || !spec->job_dir[0]) return -1;

    if (mkdir(spec->job_dir, 0755) < 0 && errno != EEXIST) {
        log_line(WORKER_TAG, "Job %d: failed to create %s: %s",
                 spec->id, spec->job_dir, strerror(errno));
        return -1;
    }
    (void)chmod(spec->job_dir, 0755);

    /* §5A step 1: For PATH commands where nothing was transferred, skip the copy
     * since execvp() finds them by name. */
    if (spec->is_path_cmd) {
        spec->bin_path[0] = '\0';
        int en = snprintf(spec->exec_arg, sizeof spec->exec_arg, "%s", spec->cmd);
        if (en < 0 || (size_t)en >= sizeof spec->exec_arg) return -1;
        return 0;
    }

    if (!spec->bin_data || spec->bin_len == 0) {
        log_line(WORKER_TAG, "Job %d: missing binary payload for '%s'", spec->id, spec->cmd);
        return -1;
    }

    const char *base = safe_basename(spec->cmd);
    int bn = snprintf(spec->bin_path, sizeof spec->bin_path, "%s/%s", spec->job_dir, base);
    int en = snprintf(spec->exec_arg, sizeof spec->exec_arg, "./%s", base);
    if (bn < 0 || (size_t)bn >= sizeof spec->bin_path ||
        en < 0 || (size_t)en >= sizeof spec->exec_arg) {
        return -1;
    }

    int fd = open(spec->bin_path, O_WRONLY | O_CREAT | O_TRUNC, 0755);
    if (fd < 0) {
        log_line(WORKER_TAG, "Job %d: cannot create %s: %s",
                 spec->id, spec->bin_path, strerror(errno));
        return -1;
    }

    if (write_all_fd(fd, spec->bin_data, spec->bin_len) < 0) {
        log_line(WORKER_TAG, "Job %d: failed writing binary %s: %s",
                 spec->id, spec->bin_path, strerror(errno));
        close(fd);
        unlink(spec->bin_path);
        return -1;
    }

    (void)fchmod(fd, 0755);
    if (close(fd) < 0) {
        unlink(spec->bin_path);
        return -1;
    }
    return 0;
}
