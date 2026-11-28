/* Live resource telemetry for a running job (§5D).
 *
 * getrusage(RUSAGE_CHILDREN) only covers children that have already exited,
 * so a running job's numbers come straight from the OS:
 *   Linux: /proc/<pid>/stat  -> minflt, majflt, utime, stime (clock ticks)
 *          /proc/<pid>/statm -> resident pages
 *   macOS: proc_pidinfo(PROC_PIDTASKINFO) -> resident bytes, faults, CPU time
 *          (CPU time is in Mach absolute-time units; mach_timebase_info converts)
 *
 * Only the job's main process is measured, which covers the single-process
 * test programs. The worker runs as root under sudo, so it may read the
 * figures of jobs that run as nobody.
 */
#include "worker.h"
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#ifdef __APPLE__
#include <libproc.h>
#include <mach/mach_time.h>
#include <sys/proc_info.h>
#endif

#ifdef __APPLE__
int telemetry_sample(pid_t pid, job_usage_t *out) {
    struct proc_taskinfo ti;
    int n = proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &ti, sizeof ti);
    if (n != (int)sizeof ti) return -1;

    static mach_timebase_info_data_t tb;
    if (tb.denom == 0) mach_timebase_info(&tb);
    unsigned long long ticks = ti.pti_total_user + ti.pti_total_system;
    unsigned long long ns = tb.denom ? ticks * tb.numer / tb.denom : ticks;

    out->rss_kb = (long)(ti.pti_resident_size / 1024);
    out->cpu_ms = (long)(ns / 1000000ULL);
    out->faults = (long)ti.pti_faults;
    return 0;
}
#else
int telemetry_sample(pid_t pid, job_usage_t *out) {
    char path[64], buf[1024];

    snprintf(path, sizeof path, "/proc/%d/stat", (int)pid);
    FILE *f = fopen(path, "r");
    if (!f) return -1;
    size_t len = fread(buf, 1, sizeof buf - 1, f);
    fclose(f);
    buf[len] = '\0';

    /* The command name (field 2) is in parentheses and may contain spaces or
     * ')', so parse from the last ')'. Fields after it start at 3 (state). */
    char *p = strrchr(buf, ')');
    if (!p) return -1;
    unsigned long minflt, majflt, utime, stime;
    if (sscanf(p + 1, " %*c %*d %*d %*d %*d %*d %*u %lu %*u %lu %*u %lu %lu",
               &minflt, &majflt, &utime, &stime) != 4)
        return -1;

    snprintf(path, sizeof path, "/proc/%d/statm", (int)pid);
    f = fopen(path, "r");
    if (!f) return -1;
    unsigned long size, resident;
    int ok = fscanf(f, "%lu %lu", &size, &resident) == 2;
    fclose(f);
    if (!ok) return -1;

    static long hz, page_kb;
    if (!hz) { hz = sysconf(_SC_CLK_TCK); if (hz <= 0) hz = 100; }
    if (!page_kb) { page_kb = sysconf(_SC_PAGESIZE) / 1024; if (page_kb <= 0) page_kb = 4; }

    out->rss_kb = (long)(resident * (unsigned long)page_kb);
    out->cpu_ms = (long)((utime + stime) * 1000UL / (unsigned long)hz);
    out->faults = (long)(minflt + majflt);
    return 0;
}
#endif
