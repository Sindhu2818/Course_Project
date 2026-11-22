/* Main event loop (§4A): one thread, one poll() over the listening socket, a
 * self-pipe for signals, and every client/worker connection.
 *
 * The poll timeout is the time left until the next 1 s scheduling tick, so the
 * pass runs at least once a second (§4A) and also right after any event that
 * set g_pass_wanted (submit, register, heartbeat, job finished).
 */
#include "scheduler.h"
#include "log.h"
#include "net.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int g_pass_wanted = 0;

static int sig_pipe[2] = {-1, -1};          /* [0] read end in poll, [1] written by handlers */
static volatile sig_atomic_t g_stop;

static void on_signal(int sig) {
    (void)sig;
    g_stop = 1;
    int saved = errno;
    char b = 1;
    (void)!write(sig_pipe[1], &b, 1);       /* wake poll(); a full pipe is fine */
    errno = saved;
}

static int setup_signals(void) {
    if (pipe(sig_pipe) < 0) return -1;
    for (int i = 0; i < 2; i++) {
        net_set_nonblock(sig_pipe[i], 1);
        fcntl(sig_pipe[i], F_SETFD, FD_CLOEXEC);
    }
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    return 0;
}

static void accept_all(void) {
    for (;;) {
        struct sockaddr_in a;
        socklen_t al = sizeof a;
        int fd = accept(g_cfg.listen_fd, (struct sockaddr *)&a, &al);
        if (fd < 0) {
            if (errno == EINTR) continue;
            /* EAGAIN: nothing left. EMFILE etc.: try again next turn. */
            if (errno != EAGAIN && errno != EWOULDBLOCK)
                log_line("SCHEDULER", "accept failed: %s", strerror(errno));
            return;
        }
        fcntl(fd, F_SETFD, FD_CLOEXEC);
        int yes = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof yes);   /* small replies go out at once */
        setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &yes, sizeof yes);
        char ip[INET_ADDRSTRLEN] = "?";
        inet_ntop(AF_INET, &a.sin_addr, ip, sizeof ip);
        if (!conn_add(fd, ip)) {
            log_line("SCHEDULER", "Dropping connection from %s: out of memory", ip);
            close(fd);
        }
    }
}

/* One scheduling pass: order -> match -> choose -> no-match (§4B). */
static void schedule_pass(void) {
    g_pass_wanted = 0;
    /* TODO(Hitesh, Day 3): §4B pass. */
}

int sched_run(void) {
    if (setup_signals() < 0) {
        log_line("SCHEDULER", "Cannot create signal pipe: %s", strerror(errno));
        return 1;
    }
    net_set_nonblock(g_cfg.listen_fd, 1);

    struct pollfd *pfds = NULL;
    int *pidx = NULL;                       /* pfds[i] -> conn index, for i >= 2 */
    int pcap = 0;
    long next_tick = now_ms() + SCHED_TICK_MS;

    while (!g_stop) {
        int want = conn_count() + 2;
        if (want > pcap) {
            int ncap = want * 2;
            struct pollfd *np = realloc(pfds, (size_t)ncap * sizeof *np);
            if (!np) { log_line("SCHEDULER", "Out of memory in event loop"); break; }
            pfds = np;
            int *ni = realloc(pidx, (size_t)ncap * sizeof *ni);
            if (!ni) { log_line("SCHEDULER", "Out of memory in event loop"); break; }
            pidx = ni;
            pcap = ncap;
        }

        int n = 0;
        pfds[n++] = (struct pollfd){ g_cfg.listen_fd, POLLIN, 0 };
        pfds[n++] = (struct pollfd){ sig_pipe[0], POLLIN, 0 };
        for (int i = 0; i < conn_count(); i++) {
            conn_t *c = conn_at(i);
            short ev = c->close_after_flush ? 0 : POLLIN;   /* stop reading from a conn we are closing */
            if (c->tx_off < c->tx_len) ev |= POLLOUT;
            pidx[n] = i;
            pfds[n++] = (struct pollfd){ c->fd, ev, 0 };
        }

        long now = now_ms();
        int timeout = g_pass_wanted ? 0 : (int)(next_tick > now ? next_tick - now : 0);
        int r = poll(pfds, (nfds_t)n, timeout);
        if (r < 0) {
            if (errno == EINTR) continue;
            log_line("SCHEDULER", "poll failed: %s", strerror(errno));
            break;
        }

        if (pfds[1].revents & POLLIN) {
            char buf[64];
            while (read(sig_pipe[0], buf, sizeof buf) > 0) {}
        }
        if (g_stop) break;

        /* Existing connections first (indices are stable until conn_reap), then new ones. */
        for (int k = 2; k < n; k++) {
            short re = pfds[k].revents;
            if (!re) continue;
            conn_t *c = conn_at(pidx[k]);
            if (re & POLLNVAL) { c->dead = 1; continue; }
            if (re & POLLOUT) conn_flush(c);
            if (re & (POLLIN | POLLHUP | POLLERR)) {
                if (c->close_after_flush) c->dead = 1;      /* not listening any more */
                else conn_read(c, handle_msg);
            }
        }
        conn_reap(handle_close);

        if (pfds[0].revents & POLLIN) accept_all();

        now = now_ms();
        if (now >= next_tick) {
            next_tick = now + SCHED_TICK_MS;
            g_pass_wanted = 1;
        }
        if (g_pass_wanted) schedule_pass();
    }

    log_line("SCHEDULER", "Shutting down.");
    free(pfds);
    free(pidx);
    conns_free_all();
    close(sig_pipe[0]);
    close(sig_pipe[1]);
    return 0;
}
