/* Worker-side MSG_ASSIGN_JOB unpacking and binary staging into /tmp/osn_job_<id> (§1, §5A, §13).
 *
 * Day 2: parses the MSG_ASSIGN_JOB header and raw binary payload, creates
 * /tmp/osn_job_<id>, and writes transferred executables into the job directory
 * with 0755 permissions (or skips the copy for bare PATH commands).
 * Day 8 adds the content-addressed executable cache (§13); LRU eviction comes on Day 9.
 */
#include "worker.h"
#include "log.h"
#include "sha256.h"
#include <dirent.h>
#include <sys/time.h>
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

/* ------------------------------------------------------------ cache (§13) */

static char g_cache_dir[PATH_MAX];
static int  g_cache_on;
static long long g_cache_limit;         /* bytes (OSN_CACHE_SIZE_MB, default 512) */

/* LRU bookkeeping: every cached file with its size and a use counter. Files are
 * also touched on disk so the order survives a restart (§13). */
typedef struct { char hash[SHA256_HEX_LEN + 1]; long long size; long long mtime; unsigned long seq; } centry_t;
static centry_t *g_ent;
static int g_nent, g_ent_cap;
static unsigned long g_seq;

static int is_hash(const char *s) {
    return strlen(s) == SHA256_HEX_LEN && strspn(s, "0123456789abcdef") == SHA256_HEX_LEN;
}

const char *worker_cache_dir(void) { return g_cache_dir; }

long long worker_cache_limit_bytes(void) { return g_cache_limit; }

static int cmp_mtime(const void *a, const void *b) {
    const centry_t *x = a, *y = b;
    if (x->mtime != y->mtime) return x->mtime < y->mtime ? -1 : 1;
    return strcmp(x->hash, y->hash);
}

static int cache_path(const char *hash, char *out, size_t cap);

static centry_t *ent_find(const char *hash) {
    for (int i = 0; i < g_nent; i++)
        if (!strcmp(g_ent[i].hash, hash)) return &g_ent[i];
    return NULL;
}

static centry_t *ent_add(const char *hash, long long size) {
    centry_t *e = ent_find(hash);
    if (!e) {
        if (g_nent == g_ent_cap) {
            int ncap = g_ent_cap ? g_ent_cap * 2 : 32;
            centry_t *n = realloc(g_ent, (size_t)ncap * sizeof *n);
            if (!n) return NULL;
            g_ent = n;
            g_ent_cap = ncap;
        }
        e = &g_ent[g_nent++];
        snprintf(e->hash, sizeof e->hash, "%s", hash);
    }
    e->size = size;
    e->seq = ++g_seq;
    return e;
}

/* Rescan the directory after a restart: oldest mtime becomes least recently used. */
static void cache_rescan(void) {
    g_nent = 0;
    DIR *d = opendir(g_cache_dir);
    if (!d) return;
    struct dirent *de;
    while ((de = readdir(d))) {
        if (!is_hash(de->d_name)) continue;
        char p[PATH_MAX];
        struct stat st;
        if (snprintf(p, sizeof p, "%s/%s", g_cache_dir, de->d_name) >= (int)sizeof p) continue;
        if (stat(p, &st) < 0 || !S_ISREG(st.st_mode)) continue;
        centry_t *e = ent_add(de->d_name, st.st_size);
        if (e) e->mtime = (long long)st.st_mtime;
    }
    closedir(d);
    qsort(g_ent, (size_t)g_nent, sizeof *g_ent, cmp_mtime);
    for (int i = 0; i < g_nent; i++) g_ent[i].seq = ++g_seq;
}

static void cache_touch(const char *hash) {
    centry_t *e = ent_find(hash);
    if (e) e->seq = ++g_seq;
    char p[PATH_MAX];
    if (cache_path(hash, p, sizeof p) == 0) (void)utimes(p, NULL);
}

/* Evict least recently used binaries until the cache fits its limit. Never the
 * newest one (keep) and never one a running job came from. Returns how many went. */
static int cache_evict(const char *keep) {
    int evicted = 0;
    for (;;) {
        long long total = 0;
        for (int i = 0; i < g_nent; i++) total += g_ent[i].size;
        if (total <= g_cache_limit) break;
        centry_t *victim = NULL;
        for (int i = 0; i < g_nent; i++) {
            centry_t *e = &g_ent[i];
            if (!strcmp(e->hash, keep) || monitor_hash_in_use(e->hash)) continue;
            if (!victim || e->seq < victim->seq) victim = e;
        }
        if (!victim) break;             /* everything left is protected */
        char p[PATH_MAX];
        if (cache_path(victim->hash, p, sizeof p) == 0) unlink(p);
        log_line(WORKER_TAG, "Cache over its %lld MB limit (%lld bytes): evicted %.8s (%lld bytes).",
                 g_cache_limit >> 20, total, victim->hash, victim->size);
        *victim = g_ent[--g_nent];
        evicted++;
    }
    return evicted;
}

int worker_cache_init(void) {
    const char *env = getenv(CACHE_DIR_ENV);
    snprintf(g_cache_dir, sizeof g_cache_dir, "%s", env && *env ? env : "cache");
    g_cache_on = 0;
    if (mkdir(g_cache_dir, 0755) < 0 && errno != EEXIST) {
        log_line(WORKER_TAG, "WARNING: cache dir %s unusable (%s): binaries will not be cached.",
                 g_cache_dir, strerror(errno));
        return -1;
    }
    long mb = CACHE_DEFAULT_MB;
    const char *sz = getenv(CACHE_SIZE_ENV);
    if (sz && *sz) {
        char *end;
        long v = strtol(sz, &end, 10);
        if (*end || v < 1) log_line(WORKER_TAG, "WARNING: bad %s='%s', using %d MB.", CACHE_SIZE_ENV, sz, CACHE_DEFAULT_MB);
        else mb = v;
    }
    g_cache_limit = (long long)mb << 20;
    g_cache_on = 1;
    cache_rescan();
    cache_evict("");                    /* a smaller limit than last run */
    return 0;
}

static int cache_path(const char *hash, char *out, size_t cap) {
    if (!g_cache_on || !is_hash(hash)) return -1;
    int n = snprintf(out, cap, "%s/%s", g_cache_dir, hash);
    return (n < 0 || (size_t)n >= cap) ? -1 : 0;
}

int worker_cache_has(const char *hash) {
    char p[PATH_MAX];
    struct stat st;
    return cache_path(hash, p, sizeof p) == 0 && stat(p, &st) == 0 && S_ISREG(st.st_mode);
}

char *worker_cache_hash_list(void) {
    size_t cap = 1, len = 0;
    char *out = calloc(1, cap);
    DIR *d = g_cache_on ? opendir(g_cache_dir) : NULL;
    if (!out || !d) { if (d) closedir(d); return out; }
    struct dirent *e;
    while ((e = readdir(d))) {
        if (!is_hash(e->d_name)) continue;
        char *n = realloc(out, len + SHA256_HEX_LEN + 2);
        if (!n) break;
        out = n;
        len += (size_t)sprintf(out + len, "%s%s", len ? " " : "", e->d_name);
    }
    closedir(d);
    return out;
}

/* Write data to dest atomically (temp file + rename). */
static int write_file(const char *dest, const void *data, size_t len, mode_t mode) {
    char tmp[PATH_MAX + 32];
    int tn = snprintf(tmp, sizeof tmp, "%s.tmp%d", dest, (int)getpid());
    if (tn < 0 || (size_t)tn >= sizeof tmp) return -1;
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, mode);
    if (fd < 0) return -1;
    if (write_all_fd(fd, data, len) < 0 || fchmod(fd, mode) < 0 || close(fd) < 0) {
        close(fd); unlink(tmp); return -1;
    }
    if (rename(tmp, dest) < 0) { unlink(tmp); return -1; }
    return 0;
}

/* Keep a transferred binary under its content hash. A hash that does not match
 * the bytes is not trusted: the job still runs, but nothing is cached. */
static void cache_store(const worker_job_spec_t *spec) {
    char p[PATH_MAX], actual[SHA256_HEX_LEN + 1];
    if (cache_path(spec->hash, p, sizeof p) < 0) return;
    sha256_hex(spec->bin_data, spec->bin_len, actual);
    if (strcmp(actual, spec->hash)) {
        log_line(WORKER_TAG, "Job %d: binary hash %.8s does not match its contents, not caching.", spec->id, spec->hash);
        return;
    }
    if (worker_cache_has(spec->hash)) { cache_touch(spec->hash); return; }
    if (write_file(p, spec->bin_data, spec->bin_len, 0644) < 0)
        log_line(WORKER_TAG, "Job %d: could not cache the binary: %s", spec->id, strerror(errno));
    else {
        log_line(WORKER_TAG, "Job %d: cached %s as %.8s (%zu bytes).", spec->id, spec->cmd, spec->hash, spec->bin_len);
        ent_add(spec->hash, (long long)spec->bin_len);
        cache_evict(spec->hash);
    }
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

/* Remove dir and everything under it (job dirs are only a couple of levels deep). */
static void remove_tree(const char *dir) {
    DIR *d = opendir(dir);
    if (!d) { unlink(dir); return; }
    struct dirent *e;
    while ((e = readdir(d))) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
        char p[PATH_MAX];
        if (snprintf(p, sizeof p, "%s/%s", dir, e->d_name) >= (int)sizeof p) continue;
        struct stat st;
        if (lstat(p, &st) == 0 && S_ISDIR(st.st_mode)) remove_tree(p);
        else unlink(p);
    }
    closedir(d);
    rmdir(dir);
}

int worker_stage_job_binary(worker_job_spec_t *spec) {
    if (!spec || spec->id < 1 || !spec->job_dir[0]) return -1;

    /* A dir left by an earlier run (a killed worker, a restarted scheduler reusing
     * job ids) could hand this job someone else's checkpoint/state: start clean (§14). */
    struct stat old;
    if (lstat(spec->job_dir, &old) == 0) {
        log_line(WORKER_TAG, "Job %d: removing leftover %s from an earlier run.", spec->id, spec->job_dir);
        remove_tree(spec->job_dir);
    }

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
        return worker_ckpt_prepare(spec);
    }

    const void *data = spec->bin_data;
    size_t dlen = spec->bin_len;
    void *cached = NULL;
    if (spec->is_cached) {
        /* §13: no bytes came with the job, take them from the cache. */
        char cp[PATH_MAX];
        struct stat cst;
        FILE *fp = NULL;
        if (cache_path(spec->hash, cp, sizeof cp) == 0 && stat(cp, &cst) == 0 && cst.st_size > 0)
            fp = fopen(cp, "rb");
        if (fp) {
            cached = malloc((size_t)cst.st_size);
            if (cached && fread(cached, 1, (size_t)cst.st_size, fp) == (size_t)cst.st_size) {
                data = cached;
                dlen = (size_t)cst.st_size;
            } else { free(cached); cached = NULL; }
            fclose(fp);
        }
        if (!cached) {
            log_line(WORKER_TAG, "Job %d: %.8s is not in the cache, asking the scheduler for the file.", spec->id, spec->hash);
            rmdir(spec->job_dir);
            return WORKER_STAGE_MISS;
        }
        cache_touch(spec->hash);
        log_line(WORKER_TAG, "Job %d: using cached binary %.8s.", spec->id, spec->hash);
    } else if (spec->bin_data && spec->bin_len > 0 && spec->hash[0] && strcmp(spec->hash, "-")) {
        cache_store(spec);
    }

    if (!data || dlen == 0) {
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
        free(cached);
        return -1;
    }

    int wr = write_all_fd(fd, data, dlen);
    free(cached);
    if (wr < 0) {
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
    return worker_ckpt_prepare(spec);
}
