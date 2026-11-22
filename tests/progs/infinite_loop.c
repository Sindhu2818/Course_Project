/* CPU-bound infinite loop for testing wall-clock and RLIMIT_CPU timeouts (§5A). */
#include <stdio.h>

/* File scope so the compiler keeps the loop and doesn't warn it is unused. */
static volatile unsigned long counter;

int main(void) {
    printf("infinite_loop: starting busy loop...\n");
    fflush(stdout);
    for (;;) {
        counter++;
    }
    return 0;
}
