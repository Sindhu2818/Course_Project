/* Gradually allocates and touches memory in chunks (§5A RLIMIT_AS / macOS RSS
 * watchdog, and §5D live resource telemetry).
 *
 * Usage: ./mem_leak [chunk_mb [max_mb]]
 * Defaults: 16 MB every 500 ms until allocation fails or killed by worker. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static void sleep_ms(int ms) {
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

static volatile void *g_sink;

int main(int argc, char **argv) {
    size_t chunk_mb = (argc > 1 && atoi(argv[1]) > 0) ? (size_t)atoi(argv[1]) : 16;
    size_t max_mb   = (argc > 2 && atoi(argv[2]) > 0) ? (size_t)atoi(argv[2]) : 0;
    size_t chunk_bytes = chunk_mb * 1024u * 1024u;
    size_t total_mb = 0;

    printf("mem_leak: allocating %zu MB every 500 ms...\n", chunk_mb);
    fflush(stdout);

    for (;;) {
        unsigned char *buf = malloc(chunk_bytes);
        if (!buf) {
            fprintf(stderr, "mem_leak: malloc failed after %zu MB (memory limit reached)\n", total_mb);
            fflush(stderr);
            return 1;
        }
        /* Touch every 4 KB page so RSS and page faults actually climb. */
        memset(buf, 0xA5, chunk_bytes);
        g_sink = buf;
        total_mb += chunk_mb;

        printf("mem_leak: resident %zu MB\n", total_mb);
        fflush(stdout);

        if (max_mb > 0 && total_mb >= max_mb) {
            printf("mem_leak: reached target %zu MB, exiting.\n", total_mb);
            fflush(stdout);
            return 0;
        }
        sleep_ms(500);
    }
}
