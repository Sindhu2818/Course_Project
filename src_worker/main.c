/* Worker entry point: argument parsing, capacity clamping, discovery (§2B, §2C).
 *
 *   ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB>
 *            [-gpu <num>] [-discovery-port <port>]
 *
 * Day 1 skeleton: it finds the scheduler and then idles on stdin. Connecting,
 * registering and running jobs are added on the following days.
 */
#include "worker.h"
#include "discovery.h"
#include "log.h"
#include "net.h"
#include <errno.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>

worker_config_t g_wcfg;
volatile sig_atomic_t g_stop = 0;

static void on_signal(int s) { (void)s; g_stop = 1; }

static void usage(const char *prog) {
    fprintf(stderr,
            "Usage: %s [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> "
            "[-gpu <num>] [-discovery-port <port>]\n", prog);
}

/* Whole string must be an integer in [lo, hi]. */
static int parse_int(const char *s, long lo, long hi, int *out) {
    if (!s || !*s) return -1;
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (errno || end == s || *end || v < lo || v > hi) return -1;
    *out = (int)v;
    return 0;
}

/* Reads the value after a flag; prints an error and returns -1 if bad. */
static int flag_value(int argc, char **argv, int *i, long lo, long hi, const char *what, int *out) {
    if (*i + 1 >= argc || parse_int(argv[*i + 1], lo, hi, out) < 0) {
        fprintf(stderr, "%s needs %s.\n", argv[*i], what);
        return -1;
    }
    (*i)++;
    return 0;
}

static int parse_args(int argc, char **argv) {
    memset(&g_wcfg, 0, sizeof g_wcfg);
    g_wcfg.discovery_port = DEFAULT_DISCOVERY_PORT;
    int have_cores = 0, have_ram = 0, positional = 0;

    for (int i = 1; i < argc; i++) {
        const char *a = argv[i];
        if (!strcmp(a, "-cores")) {
            if (flag_value(argc, argv, &i, 1, INT_MAX, "a positive whole number", &g_wcfg.cores) < 0) return -1;
            have_cores = 1;
        } else if (!strcmp(a, "-ram")) {
            if (flag_value(argc, argv, &i, 1, INT_MAX, "a positive number of MB", &g_wcfg.ram_mb) < 0) return -1;
            have_ram = 1;
        } else if (!strcmp(a, "-gpu")) {
            if (flag_value(argc, argv, &i, 0, INT_MAX, "a whole number (0 or more)", &g_wcfg.gpu) < 0) return -1;
        } else if (!strcmp(a, "-discovery-port")) {
            if (flag_value(argc, argv, &i, 1, 65535, "a port number (1-65535)", &g_wcfg.discovery_port) < 0) return -1;
        } else if (a[0] != '-' && positional == 0) {
            int n = snprintf(g_wcfg.sched_ip, sizeof g_wcfg.sched_ip, "%s", a);
            if (n < 0 || (size_t)n >= sizeof g_wcfg.sched_ip) {
                fprintf(stderr, "Scheduler address '%s' is too long.\n", a);
                return -1;
            }
            positional = 1;
        } else if (a[0] != '-' && positional == 1) {
            if (parse_int(a, 1, 65535, &g_wcfg.sched_port) < 0) {
                fprintf(stderr, "Invalid scheduler port '%s' (expected 1-65535).\n", a);
                return -1;
            }
            positional = 2;
        } else {
            fprintf(stderr, "Unknown or unexpected argument '%s'.\n", a);
            return -1;
        }
    }
    if (positional == 1) {
        fprintf(stderr, "A fallback scheduler needs both <scheduler_ip> and <scheduler_port>.\n");
        return -1;
    }
    g_wcfg.has_fallback = (positional == 2);
    if (!have_cores || !have_ram) {
        fprintf(stderr, "-cores and -ram are required.\n");
        return -1;
    }
    return 0;
}

/* Never advertise more than the machine has (§2B); warn when we clamp. gpu is untouched. */
static void clamp_capacity(void) {
    int real_cores = sysinfo_cores();
    if (g_wcfg.cores > real_cores) {
        log_line(WORKER_TAG, "WARNING: -cores %d exceeds the %d core(s) on this machine; clamping to %d.",
                 g_wcfg.cores, real_cores, real_cores);
        g_wcfg.cores = real_cores;
    }
    long long real_ram = sysinfo_ram_mb();
    if (real_ram <= 0) {
        log_line(WORKER_TAG, "WARNING: could not determine physical RAM; using -ram %d MB as given.",
                 g_wcfg.ram_mb);
    } else if ((long long)g_wcfg.ram_mb > real_ram) {
        log_line(WORKER_TAG, "WARNING: -ram %d MB exceeds the %lld MB on this machine; clamping to %lld MB.",
                 g_wcfg.ram_mb, real_ram, real_ram);
        g_wcfg.ram_mb = (int)(real_ram > INT_MAX ? INT_MAX : real_ram);
    }
}

/* Discovery first; the command-line address is only a fallback (§2B, §2C).
 * Returns 0 with ip/port filled, -1 if nothing usable. */
static int find_scheduler(char *ip, size_t ip_len, int *port) {
    log_line(WORKER_TAG, "Looking for scheduler via UDP discovery (port %d)...", g_wcfg.discovery_port);
    if (discover_scheduler(g_wcfg.discovery_port, ip, ip_len, port) == 0) {
        log_line(WORKER_TAG, "Scheduler found at %s:%d.", ip, *port);
        return 0;
    }
    if (!g_wcfg.has_fallback) {
        fprintf(stderr, "Error: no discovery reply and no fallback <scheduler_ip> <scheduler_port> given.\n");
        return -1;
    }
    snprintf(ip, ip_len, "%s", g_wcfg.sched_ip);
    *port = g_wcfg.sched_port;
    log_line(WORKER_TAG, "No discovery reply, using fallback %s:%d.", ip, *port);
    return 0;
}

static void on_admin_command(const char *cmd, void *ctx) {
    (void)ctx;
    if (!strcasecmp(cmd, "drain")) {
        /* Real draining (DRAIN message, finish jobs, exit) is section 9. */
        log_line(WORKER_TAG, "Drain requested (stub): exiting.");
        g_stop = 1;
    } else {
        log_line(WORKER_TAG, "Unknown command '%s'. Available: drain", cmd);
    }
}

static void install_signals(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;                    /* no SA_RESTART: poll() must wake up on a signal */
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
}

int main(int argc, char **argv) {
    if (parse_args(argc, argv) < 0) { usage(argv[0]); return 1; }

    net_init();
    clamp_capacity();
    log_line(WORKER_TAG, "Capacity to offer: %d core(s), %d MB RAM, %d GPU.",
             g_wcfg.cores, g_wcfg.ram_mb, g_wcfg.gpu);

    char ip[64];
    int port = 0;
    if (find_scheduler(ip, sizeof ip, &port) < 0) return 1;

    /* Our handlers go in only now. Discovery (shared code, up to 6 s) cannot be
     * interrupted, so until here the default Ctrl+C action ends the worker at once. */
    install_signals();

    log_line(WORKER_TAG, "Day 1 skeleton: not connecting yet. Type 'drain' or press Ctrl+C to exit.");

    admin_reader_t admin;
    admin_init(&admin, STDIN_FILENO);
    while (!g_stop) {
        struct pollfd p[1];
        nfds_t n = 0;
        if (admin_fd(&admin) >= 0) { p[0].fd = admin_fd(&admin); p[0].events = POLLIN; p[0].revents = 0; n = 1; }
        int r = poll(p, n, 1000);       /* later days: this loop also owns sockets + the self-pipe */
        if (r < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (n == 1 && r > 0) {
            if (p[0].revents & POLLNVAL) admin_close(&admin);        /* e.g. stdin is /dev/null on old macOS */
            else if (p[0].revents & (POLLIN | POLLHUP | POLLERR)) admin_on_readable(&admin, on_admin_command, NULL);
        }
    }

    log_line(WORKER_TAG, "Shutting down.");
    return 0;
}
