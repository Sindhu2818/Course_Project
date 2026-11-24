/* Worker entry point: argument parsing, capacity clamping, discovery (§2B, §2C).
 *
 *   ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB>
 *            [-gpu <num>] [-discovery-port <port>]
 *
 * Day 2: finds the scheduler, registers, sends a heartbeat every 2 s and runs
 * each ASSIGN_JOB with exec_start_job(). Finished jobs are reaped with a
 * non-blocking waitpid() on every loop turn; the SIGCHLD self-pipe, output
 * streaming and JOB_DONE come on Day 3.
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
#include <time.h>
#include <sys/wait.h>
#include <unistd.h>

#define HEARTBEAT_MS   2000            /* §4C */
#define MAX_LOCAL_JOBS 256

worker_config_t g_wcfg;
static int  g_worker_id = 0;
static char g_tag[32] = WORKER_TAG;    /* "WORKER <id>" once registered */

typedef struct { int id; pid_t pid; } running_job_t;
static running_job_t g_jobs[MAX_LOCAL_JOBS];
static int g_njobs = 0;
volatile sig_atomic_t g_stop = 0;

static void on_signal(int s) { (void)s; g_stop = 1; }

static long long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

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
        log_line(g_tag, "Drain requested (stub): exiting.");
        g_stop = 1;
    } else {
        log_line(g_tag, "Unknown command '%s'. Available: drain", cmd);
    }
}

/* cpu% for the heartbeat: 1-minute load average / cores x 100, capped (§4D). */
static int cpu_load_pct(void) {
    double la[1];
    if (getloadavg(la, 1) < 1) return 0;
    int cores = sysinfo_cores();
    int pct = (int)(la[0] / cores * 100.0 + 0.5);
    return pct < 0 ? 0 : pct > 100 ? 100 : pct;
}

/* Connect and register; returns the socket or -1. Fills g_worker_id and g_tag. */
static int connect_and_register(const char *ip, int port) {
    log_line(g_tag, "Connecting to scheduler at %s:%d...", ip, port);
    int fd = tcp_connect_timeout(ip, port, 5000, &g_stop);
    if (fd < 0) {
        log_line(g_tag, "ERROR: cannot connect to scheduler at %s:%d.", ip, port);
        return -1;
    }
    if (send_msgf(fd, MSG_REGISTER_WORKER, "cores=%d ram=%d gpu=%d",
                  g_wcfg.cores, g_wcfg.ram_mb, g_wcfg.gpu) < 0) {
        log_line(g_tag, "ERROR: failed to send registration.");
        close(fd);
        return -1;
    }
    msg_t m;
    if (recv_msg(fd, &m) < 0) {
        log_line(g_tag, "ERROR: scheduler closed the connection during registration.");
        close(fd);
        return -1;
    }
    if (m.type != MSG_REGISTER_OK || sscanf(m.payload, "%d", &g_worker_id) != 1 || g_worker_id < 1) {
        log_line(g_tag, "ERROR: registration rejected: %s", m.type == MSG_ERROR ? m.payload : "unexpected reply");
        msg_free(&m);
        close(fd);
        return -1;
    }
    msg_free(&m);
    snprintf(g_tag, sizeof g_tag, "%s %d", WORKER_TAG, g_worker_id);
    log_line(g_tag, "Registered successfully. ID: %d. Capacity: %d Cores, %dMB RAM, %d GPU.",
             g_worker_id, g_wcfg.cores, g_wcfg.ram_mb, g_wcfg.gpu);
    return fd;
}

static void send_heartbeat(int fd) {
    if (send_msgf(fd, MSG_HEARTBEAT, "cpu=%d jobs=%d", cpu_load_pct(), g_njobs) < 0)
        log_line(g_tag, "WARNING: heartbeat send failed.");
}

static void on_assign_job(const msg_t *m) {
    worker_job_spec_t spec;
    if (worker_parse_assign_job(m, &spec) < 0) {
        log_line(g_tag, "ERROR: malformed ASSIGN_JOB ignored.");
        return;
    }
    log_line(g_tag, "Job %d ASSIGNED (%s), forking...", spec.id, spec.cmd);
    if (g_njobs >= MAX_LOCAL_JOBS) {
        log_line(g_tag, "ERROR: Job %d: too many local jobs, not started.", spec.id);
        return;
    }
    if (worker_stage_job_binary(&spec) < 0) {
        log_line(g_tag, "ERROR: Job %d: could not prepare %s, not started.", spec.id, spec.job_dir);
        return;
    }
    pid_t pid = exec_start_job(&spec);
    if (pid < 0) {
        log_line(g_tag, "ERROR: Job %d: fork failed: %s", spec.id, strerror(errno));
        return;
    }
    g_jobs[g_njobs].id = spec.id;
    g_jobs[g_njobs].pid = pid;
    g_njobs++;
    log_line(g_tag, "Job %d RUNNING (pid %d, %ds limit, %dMB).", spec.id, (int)pid,
             spec.time_limit_s, spec.ram_mb);
}

/* Non-blocking reap so finished jobs never linger as zombies. Day 3 replaces
 * this with the SIGCHLD self-pipe and reports JOB_DONE to the scheduler. */
static void reap_jobs(void) {
    int st;
    pid_t pid;
    while ((pid = waitpid(-1, &st, WNOHANG)) > 0) {
        for (int i = 0; i < g_njobs; i++) {
            if (g_jobs[i].pid != pid) continue;
            if (WIFEXITED(st))
                log_line(g_tag, "Job %d exited with code %d.", g_jobs[i].id, WEXITSTATUS(st));
            else if (WIFSIGNALED(st))
                log_line(g_tag, "Job %d terminated by signal %d.", g_jobs[i].id, WTERMSIG(st));
            g_jobs[i] = g_jobs[--g_njobs];
            break;
        }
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

    if (exec_init() < 0) return 1;
    int sched_fd = connect_and_register(ip, port);
    if (sched_fd < 0) return 1;
    log_line(g_tag, "Heartbeat active. Waiting for jobs...");
    send_heartbeat(sched_fd);
    long long next_hb = now_ms() + HEARTBEAT_MS;

    admin_reader_t admin;
    admin_init(&admin, STDIN_FILENO);
    while (!g_stop) {
        struct pollfd p[2];
        nfds_t n = 0;
        p[n].fd = sched_fd; p[n].events = POLLIN; p[n].revents = 0; n++;
        int admin_i = -1;
        if (admin_fd(&admin) >= 0) {
            admin_i = (int)n;
            p[n].fd = admin_fd(&admin); p[n].events = POLLIN; p[n].revents = 0; n++;
        }
        long long wait = next_hb - now_ms();
        if (wait > 500) wait = 500;     /* short, so reap_jobs() runs often until Day 3's self-pipe */
        if (wait < 0) wait = 0;
        int r = poll(p, n, (int)wait);
        if (r < 0 && errno != EINTR) break;

        if (r > 0 && p[0].revents) {
            msg_t m;
            if (recv_msg(sched_fd, &m) < 0) {
                /* TODO(Pavan, §2B/§4C): kill running jobs and rediscover + re-register. */
                log_line(g_tag, "Lost connection to scheduler.");
                break;
            }
            if (m.type == MSG_ASSIGN_JOB) on_assign_job(&m);
            else if (m.type == MSG_ERROR) log_line(g_tag, "Scheduler error: %s", m.payload);
            else log_line(g_tag, "Ignoring message type %u from scheduler.", m.type);
            msg_free(&m);
        }
        if (r > 0 && admin_i >= 0) {
            short re = p[admin_i].revents;
            if (re & POLLNVAL) admin_close(&admin);    /* e.g. stdin is /dev/null on old macOS */
            else if (re & (POLLIN | POLLHUP | POLLERR)) admin_on_readable(&admin, on_admin_command, NULL);
        }

        reap_jobs();
        if (now_ms() >= next_hb) {
            send_heartbeat(sched_fd);
            next_hb = now_ms() + HEARTBEAT_MS;
        }
    }

    log_line(g_tag, "Shutting down.");
    close(sched_fd);
    return 0;
}
