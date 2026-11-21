/* CPU-bound infinite loop for testing wall-clock and RLIMIT_CPU timeouts (§5A). */
#include <stdio.h>

int main(void) {
    printf("infinite_loop: starting busy loop...\n");
    fflush(stdout);
    volatile unsigned long counter = 0;
    for (;;) {
        counter++;
    }
    return 0;
}
