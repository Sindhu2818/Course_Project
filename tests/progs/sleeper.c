/* Sleeps for N seconds (default 5), printing a line every second (§5A, §5B, §6).
 * Uses ~0 CPU time so wall-clock timeouts, live log streaming, cancellation,
 * dependencies, and draining can be tested reliably. */
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

int main(int argc, char **argv) {
    int seconds = (argc > 1) ? atoi(argv[1]) : 5;
    if (seconds <= 0) seconds = 5;

    printf("sleeper: running for %d second(s)...\n", seconds);
    fflush(stdout);

    for (int i = 1; i <= seconds; i++) {
        sleep(1);
        printf("sleeper: tick %d/%d\n", i, seconds);
        fflush(stdout);
    }

    printf("sleeper: finished.\n");
    fflush(stdout);
    return 0;
}
