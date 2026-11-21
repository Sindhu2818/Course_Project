/* Basic test job: prints a greeting and exits with code 0. */
#include <stdio.h>
#include <unistd.h>

int main(int argc, char **argv) {
    printf("Hello from OSN job (pid=%d)", (int)getpid());
    for (int i = 1; i < argc; i++) {
        printf(" %s", argv[i]);
    }
    printf("\n");
    fflush(stdout);
    return 0;
}
