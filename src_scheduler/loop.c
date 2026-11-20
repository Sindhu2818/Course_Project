/* Main event loop (§4A). Day 1 stub: waits on the listening socket with the
 * 1 s scheduling tick as the poll timeout and exits cleanly on Ctrl+C.
 * Day 2 adds accept, per-connection frame readers and message dispatch. */
#include "scheduler.h"
#include "log.h"
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <string.h>
#include <unistd.h>

static volatile sig_atomic_t g_stop;

static void on_sigint(int sig) { (void)sig; g_stop = 1; }

int sched_run(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigint;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    while (!g_stop) {
        struct pollfd p = { g_cfg.listen_fd, POLLIN, 0 };
        int n = poll(&p, 1, SCHED_TICK_MS);
        if (n < 0) {
            if (errno == EINTR) continue;
            log_line("SCHEDULER", "poll failed: %s", strerror(errno));
            return 1;
        }
        /* TODO(Day 2): accept connections, read frames, dispatch by msg type,
         * run the scheduling pass on events and on every tick. */
    }

    log_line("SCHEDULER", "Shutting down.");
    return 0;
}
