/* Real machine limits for clamping (§2B). */
#include "worker.h"
#include <limits.h>
#include <unistd.h>
#ifdef __APPLE__
#include <stdint.h>
#include <sys/sysctl.h>
#include <sys/types.h>
#endif

int sysinfo_cores(void) {
    long n = sysconf(_SC_NPROCESSORS_ONLN);
    if (n < 1) return 1;
    if (n > INT_MAX) return INT_MAX;
    return (int)n;
}

long long sysinfo_ram_mb(void) {
    long long bytes = 0;
#ifdef __APPLE__
    /* sysctl HW_MEMSIZE ("hw.memsize") is the reliable source on macOS. */
    uint64_t mem = 0;
    size_t len = sizeof mem;
    if (sysctlbyname("hw.memsize", &mem, &len, NULL, 0) == 0 && mem > 0)
        bytes = (long long)mem;
#endif
    if (bytes <= 0) {
        long pages = sysconf(_SC_PHYS_PAGES);
        long psize = sysconf(_SC_PAGESIZE);
        if (pages > 0 && psize > 0) bytes = (long long)pages * (long long)psize;
    }
    return bytes > 0 ? bytes / (1024LL * 1024LL) : 0;
}
