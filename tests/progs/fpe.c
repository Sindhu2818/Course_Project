/* Triggers SIGFPE (signal 8) for crash diagnosis testing (§5E).
 * Note: ARM64 (Apple Silicon macOS) hardware integer division by zero returns 0
 * without trapping, so raise(SIGFPE) is called as a fallback to behave
 * identically on both x86_64 and ARM64. */
#include <signal.h>
#include <stdio.h>

int main(void) {
    printf("fpe: triggering SIGFPE...\n");
    fflush(stdout);

    volatile int a = 1;
    volatile int b = 0;
    volatile int c = a / b;
    (void)c;

    raise(SIGFPE);
    return 1;
}
