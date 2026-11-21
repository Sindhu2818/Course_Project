/* Triggers SIGSEGV (signal 11) for crash diagnosis testing (§5E). */
#include <signal.h>
#include <stdio.h>

int main(void) {
    printf("segfault: triggering SIGSEGV...\n");
    fflush(stdout);

    volatile int *p = (volatile int *)0;
    *p = 42;

    raise(SIGSEGV);
    return 1;
}
