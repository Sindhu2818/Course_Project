/* Ignores SIGTERM and runs forever: checks that migration escalates to SIGKILL after 2 s (§14). */
#include <signal.h>
#include <unistd.h>

int main(void) {
    signal(SIGTERM, SIG_IGN);
    for (;;) sleep(1);
}
