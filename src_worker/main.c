/* Worker entry point: argument parsing, capacity clamping, discovery (§2B, §2C).
 *
 *   ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB>
 *            [-gpu <num>] [-discovery-port <port>]
 *
 * Finds the scheduler, registers, sends a heartbeat every 2 s and runs each
 * ASSIGN_JOB with exec_start_job(). monitor.c then owns the job: wall-clock
 * deadline, SIGCHLD reaping, output streaming, JOB_DONE and cleanup.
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
#include <unistd.h>

#define HEARTBEAT_MS   2000            /* §4C */

worker_config_t g_wcfg;
static int  g_worker_id = 0;
static char g_tag[32] = WORKER_TAG;    /* "WORKER <id>" once registered */

volatile sig_atomic_t g_stop = 0;

/* §9: the first Ctrl+C drains (finish running jobs, then exit); a second one,
 * or SIGTERM, stops at once and kills whatever is still running. */
static volatile sig_atomic_t g_sigint = 0;
static int g_draining = 0;             /* DRAIN sent: no new jobs, exit when idle */
static int g_drain_requested = 0;      /* "drain" typed on stdin */

static void on_signal(int s) {
    if (s == SIGINT && !g_sigint) { g_sigint = 1; return; }
    g_stop = 1;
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
        g_drain_requested = 1;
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

/* "cpu=<pct> jobs=<n>" then one telemetry line per running job (§4C, §5D). */
static void send_heartbeat(int fd) {
    static char buf[64 + MONITOR_MAX_JOBS * 96];
    int n = snprintf(buf, sizeof buf, "cpu=%d jobs=%d\n", cpu_load_pct(), monitor_count());
    size_t len = (size_t)n + monitor_heartbeat_lines(buf + n, sizeof buf - (size_t)n);
    if (send_msg(fd, MSG_HEARTBEAT, buf, (uint32_t)len) < 0)
        log_line(g_tag, "WARNING: heartbeat send failed.");
}

/* §13: tell the scheduler every binary in the cache (replaces its old list). */
static void send_cache_have(int fd) {
    char *list = worker_cache_hash_list();
    if (!list) return;
    if (send_msg(fd, MSG_CACHE_HAVE, list, (uint32_t)strlen(list)) < 0)
        log_line(g_tag, "WARNING: could not send CACHE_HAVE.");
    free(list);
}

/* Tell the scheduler a job never started, so its resources are released. */
static void report_not_started(int fd, int id, const char *reason) {
    log_line(g_tag, "Job %d FAILED: %s", id, reason);
    if (send_msgf(fd, MSG_JOB_DONE, "id=%d state=FAILED exit=-1 sig=0 peak_rss_kb=0 cpu_ms=0 faults=0\n%s",
                  id, reason) < 0)
        log_line(g_tag, "WARNING: Job %d: failed to send JOB_DONE.", id);
}

/* §9: tell the scheduler to stop sending work, keep running what we have. */
static void begin_drain(int fd, const char *why) {
    if (g_draining) return;
    g_draining = 1;
    log_line(g_tag, "Drain requested (%s): no new jobs, waiting for %d running job(s).", why, monitor_count());
    if (send_msg(fd, MSG_DRAIN, "", 0) < 0)
        log_line(g_tag, "WARNING: could not send DRAIN to the scheduler.");
}

/* "<job_id>[ <reason>]" (§5C, §10) */
static void on_cancel_job(const msg_t *m) {
    int id = 0, off = 0;
    if (sscanf(m->payload, "%d%n", &id, &off) < 1 || id < 1) {
        log_line(g_tag, "ERROR: malformed CANCEL_JOB ignored.");
        return;
    }
    const char *reason = m->payload + off;
    while (*reason == ' ') reason++;
    if (monitor_stop_job(id, reason, g_tag) < 0)
        log_line(g_tag, "CANCEL_JOB for Job %d ignored: not running here.", id);
}

static void on_migrate_job(const msg_t *m) {
    int id = 0;
    if (sscanf(m->payload, "%d", &id) < 1 || monitor_migrate_job(id, g_tag) < 0)
        log_line(g_tag, "MIGRATE for an unknown job ignored.");
}

static void on_assign_job(int fd, const msg_t *m) {
    worker_job_spec_t spec;
    if (worker_parse_assign_job(m, &spec) < 0) {
        log_line(g_tag, "ERROR: malformed ASSIGN_JOB ignored.");
        return;
    }
    if (g_draining) {                   /* assigned just before the scheduler saw DRAIN */
        report_not_started(fd, spec.id, "Worker is draining");
        return;
    }
    log_line(g_tag, "Job %d ASSIGNED (%s), forking...", spec.id, spec.cmd);
    if (!monitor_has_room()) {
        report_not_started(fd, spec.id, "Worker is running too many jobs");
        return;
    }
    int staged = worker_stage_job_binary(&spec);
    if (staged == WORKER_STAGE_MISS) {   /* §13: the scheduler sends the file again; no attempt is lost */
        if (send_msgf(fd, MSG_CACHE_MISS, "%d %s", spec.id, spec.hash) < 0)
            log_line(g_tag, "WARNING: Job %d: could not send CACHE_MISS.", spec.id);
        return;
    }
    if (staged == 0 && !spec.is_path_cmd && !spec.is_cached && spec.hash[0] && strcmp(spec.hash, "-"))
        send_cache_have(fd);
    if (staged < 0) {
        report_not_started(fd, spec.id, "Worker could not prepare the job directory");
        return;
    }
    pid_t pid = exec_start_job(&spec);
    if (pid < 0) {
        char why[160];
        snprintf(why, sizeof why, "Worker could not fork the job: %s", strerror(errno));
        report_not_started(fd, spec.id, why);
        return;
    }
    monitor_add(&spec, pid);            /* cannot fail: has_room checked, single-threaded */
    log_line(g_tag, "Job %d RUNNING (pid %d, %ds limit, %dMB).", spec.id, (int)pid,
             spec.time_limit_s, spec.ram_mb);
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
    if (monitor_init() < 0) {
        log_line(WORKER_TAG, "ERROR: cannot set up the SIGCHLD pipe: %s", strerror(errno));
        return 1;
    }
    int sched_fd = connect_and_register(ip, port);
    if (sched_fd < 0) return 1;
    log_line(g_tag, "Heartbeat active. Waiting for jobs...");
    send_heartbeat(sched_fd);
    if (worker_cache_init() == 0) {
        log_line(g_tag, "Executable cache: %s", worker_cache_dir());
        send_cache_have(sched_fd);       /* §13: whatever is left from an earlier run */
    }
    long long next_hb = monitor_now_ms() + HEARTBEAT_MS;

    admin_reader_t admin;
    admin_init(&admin, STDIN_FILENO);
    while (!g_stop) {
        if (g_sigint) begin_drain(sched_fd, "Ctrl+C");
        if (g_drain_requested) begin_drain(sched_fd, "drain command");
        if (g_draining && monitor_count() == 0) {
            log_line(g_tag, "Drain complete: no jobs left.");
            break;
        }
        struct pollfd p[3];
        nfds_t n = 0;
        p[n].fd = sched_fd; p[n].events = POLLIN; p[n].revents = 0; n++;
        p[n].fd = monitor_fd(); p[n].events = POLLIN; p[n].revents = 0; n++;
        int admin_i = -1;
        if (admin_fd(&admin) >= 0) {
            admin_i = (int)n;
            p[n].fd = admin_fd(&admin); p[n].events = POLLIN; p[n].revents = 0; n++;
        }
        long long wake = monitor_next_wake_ms();
        if (next_hb < wake) wake = next_hb;
        long long wait = wake - monitor_now_ms();
        if (wait < 0) wait = 0;
        int r = poll(p, n, (int)wait);
        if (r < 0 && errno != EINTR) break;

        if (r > 0 && p[0].revents) {
            msg_t m;
            if (recv_msg(sched_fd, &m) < 0) {
                /* TODO(Pavan, §2B/§4C): kill running jobs and rediscover + re-register. */
                log_line(g_tag, "Lost connection to scheduler.");
                close(sched_fd);
                sched_fd = -1;
                break;
            }
            if (m.type == MSG_ASSIGN_JOB) on_assign_job(sched_fd, &m);
            else if (m.type == MSG_CANCEL_JOB) on_cancel_job(&m);
            else if (m.type == MSG_MIGRATE) on_migrate_job(&m);
            else if (m.type == MSG_CHECKPOINT) worker_ckpt_receive(&m);
            else if (m.type == MSG_ERROR) log_line(g_tag, "Scheduler error: %s", m.payload);
            else log_line(g_tag, "Ignoring message type %u from scheduler.", m.type);
            msg_free(&m);
        }
        if (r > 0 && admin_i >= 0) {
            short re = p[admin_i].revents;
            if (re & POLLNVAL) admin_close(&admin);    /* e.g. stdin is /dev/null on old macOS */
            else if (re & (POLLIN | POLLHUP | POLLERR)) admin_on_readable(&admin, on_admin_command, NULL);
        }

        if (r > 0 && p[1].revents) monitor_reap(sched_fd, g_tag);
        monitor_tick(sched_fd, g_tag);
        if (monitor_now_ms() >= next_hb) {
            send_heartbeat(sched_fd);
            next_hb = monitor_now_ms() + HEARTBEAT_MS;
        }
    }

    /* §2B: never leave jobs behind. Kill, reap and report them before exiting. */
    if (monitor_count() > 0) {
        monitor_kill_all(g_tag);
        for (int i = 0; i < 40 && monitor_count() > 0; i++) {
            monitor_reap(sched_fd, g_tag);
            if (monitor_count() > 0) usleep(50 * 1000);
        }
    }
    log_line(g_tag, "Shutting down.");
    if (sched_fd >= 0) close(sched_fd);
    return 0;
}
