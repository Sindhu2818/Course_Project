#ifndef WORKER_H
#define WORKER_H
/*
 * Worker-wide types (§2B). Day 1 skeleton: argument parsing, capacity
 * clamping, scheduler discovery and the stdin admin-command reader.
 * Later days add conn.c, exec.c, monitor.c, cache.c and ckpt.c.
 */
#include <signal.h>
#include <stddef.h>
#include "protocol.h"

#define WORKER_TAG "WORKER"      /* log tag before registration; "WORKER <id>" after */

typedef struct {
    char sched_ip[64];           /* fallback address, only if has_fallback */
    int  sched_port;
    int  has_fallback;
    int  cores;                  /* capacity offered to the scheduler (after clamping) */
    int  ram_mb;
    int  gpu;                    /* plain counter, never clamped */
    int  discovery_port;
} worker_config_t;

extern worker_config_t   g_wcfg;
extern volatile sig_atomic_t g_stop;   /* set by SIGINT/SIGTERM */

/* sysinfo.c: real machine limits (Linux + macOS) */
int       sysinfo_cores(void);       /* sysconf(_SC_NPROCESSORS_ONLN), at least 1 */
long long sysinfo_ram_mb(void);      /* physical RAM in MB, 0 if it cannot be determined */

/* admin.c: non-blocking reader for local admin commands on stdin (§9) */
typedef struct {
    int    fd;                       /* -1 once stdin is closed or unusable */
    char   buf[256];
    size_t len;
    int    discarding;               /* inside an over-long line, skip to the next '\n' */
} admin_reader_t;

typedef void (*admin_handler_fn)(const char *cmd, void *ctx);

void admin_init(admin_reader_t *r, int fd);
int  admin_fd(const admin_reader_t *r);
void admin_close(admin_reader_t *r);
/* Call when poll() reports the fd readable. Reads once, then calls the handler
 * for every complete, non-empty line (trimmed). Never blocks. */
void admin_on_readable(admin_reader_t *r, admin_handler_fn h, void *ctx);

#endif
