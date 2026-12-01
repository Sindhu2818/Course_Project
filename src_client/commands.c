#include "client.h"
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define WS_DELIMS " \t\r\v\f"

static int parse_int(const char *s, int min, int max, int *out) {
    if (!s || (*s != '-' && !isdigit((unsigned char)*s))) return -1;
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (errno || end == s || *end || v < min || v > max) return -1;
    *out = (int)v;
    return 0;
}

static cmd_result_t send_cmd(client_t *c, uint16_t type, const char *payload) {
    if (client_send_msg(c, type, payload, (uint32_t)strlen(payload), CLIENT_IO_TIMEOUT_MS) < 0) {
        return CMD_DISCONN;
    }
    c->waiting = 1;
    c->waiting_logs = 0;
    return CMD_SENT;
}

static void print_help(void) {
    puts("Commands:");
    puts("  nodes                        list workers and their resources");
    puts("  submit <binary> -cores <n> -ram <MB> -time <sec> -prio <1-3> [-gpu <n>] [-preemptible]");
    puts("  status <job_id>              state of a job");
    puts("  logs <job_id> [-f]           output so far (-f follows; Ctrl+C stops following)");
    puts("  cancel <job_id>              cancel a job");
    puts("  help, exit");
}

static cmd_result_t do_submit(client_t *c, char *rest) {
    char *save = NULL;
    char *bin = strtok_r(rest, WS_DELIMS, &save);
    if (!bin) { print_help(); return CMD_LOCAL; }

    int cores = -1, ram = -1, time_s = -1, prio = -1, gpu = 0;
    int seen_cores = 0, seen_ram = 0, seen_time = 0, seen_prio = 0, seen_gpu = 0;
    int preemptible = 0;
    char *flag;
    while ((flag = strtok_r(NULL, WS_DELIMS, &save))) {
        int *target, *seen, lo, hi = INT_MAX;
        if (!strcmp(flag, "-preemptible")) {        /* §10: no value */
            if (preemptible) { printf("[Client] Duplicate flag: %s\n", flag); return CMD_LOCAL; }
            preemptible = 1;
            continue;
        }
        if (!strcmp(flag, "-cores"))      { target = &cores;  seen = &seen_cores; lo = 1; }
        else if (!strcmp(flag, "-ram"))   { target = &ram;    seen = &seen_ram;   lo = 1; }
        else if (!strcmp(flag, "-time"))  { target = &time_s; seen = &seen_time;  lo = 1; }
        else if (!strcmp(flag, "-prio"))  { target = &prio;   seen = &seen_prio;  lo = 1; hi = 3; }
        else if (!strcmp(flag, "-gpu"))   { target = &gpu;    seen = &seen_gpu;   lo = 0; }
        else {
            printf("[Client] Unknown or not yet supported flag: %s\n", flag);
            return CMD_LOCAL;
        }
        if (*seen) {
            printf("[Client] Duplicate flag: %s\n", flag);
            return CMD_LOCAL;
        }
        char *val = strtok_r(NULL, WS_DELIMS, &save);
        if (!val || parse_int(val, lo, hi, target) < 0) {
            printf("[Client] Bad value for %s.\n", flag);
            return CMD_LOCAL;
        }
        *seen = 1;
    }
    if (!seen_cores || !seen_ram || !seen_time || !seen_prio) {
        printf("[Client] -cores, -ram, -time and -prio are required.\n");
        return CMD_LOCAL;
    }

    /* A file path (contains '/') is checked for readability and sent as submitted
     * (e.g. `/bin/ls` or `./tests/progs/hello`) so scheduler logs match the user's
     * command. A bare command name (like `ls`) is sent as-is and resolved in PATH. */
    char path[PATH_MAX];
    int pn = snprintf(path, sizeof path, "%s", bin);
    if (pn < 0 || (size_t)pn >= sizeof path) {
        printf("[Client] Binary path too long.\n");
        return CMD_LOCAL;
    }
    if (strchr(bin, '/')) {
        struct stat st;
        if (stat(path, &st) != 0) {
            printf("[Client] Cannot find '%s': %s\n", bin, strerror(errno));
            return CMD_LOCAL;
        }
        if (!S_ISREG(st.st_mode)) {
            printf("[Client] '%s' is not a regular file.\n", bin);
            return CMD_LOCAL;
        }
        if (access(path, R_OK) != 0) {
            printf("[Client] '%s' is not readable.\n", bin);
            return CMD_LOCAL;
        }
    }

    char payload[PATH_MAX + 128];
    int n = snprintf(payload, sizeof payload, "cores=%d ram=%d time=%d prio=%d gpu=%d%s\n%s",
                     cores, ram, time_s, prio, gpu, preemptible ? " preemptible=1" : "", path);
    if (n < 0 || (size_t)n >= sizeof payload) {
        printf("[Client] Submit payload too long.\n");
        return CMD_LOCAL;
    }
    return send_cmd(c, MSG_SUBMIT, payload);
}

static int need_job_id(char *rest, int *id, const char *cmd_name) {
    char *save = NULL;
    char *tok = strtok_r(rest, WS_DELIMS, &save);
    if (!tok || parse_int(tok, 1, INT_MAX, id) < 0) {
        printf("[Client] Usage: %s <job_id>\n", cmd_name);
        return -1;
    }
    if (strtok_r(NULL, WS_DELIMS, &save) != NULL) {
        printf("[Client] Usage: %s <job_id> (unexpected extra arguments)\n", cmd_name);
        return -1;
    }
    return 0;
}

static cmd_result_t do_logs(client_t *c, char *rest) {
    char *save = NULL;
    char *t1 = strtok_r(rest, WS_DELIMS, &save);
    char *t2 = strtok_r(NULL, WS_DELIMS, &save);
    if (!t1 || strtok_r(NULL, WS_DELIMS, &save) != NULL) {
        printf("[Client] Usage: logs <job_id> [-f]\n");
        return CMD_LOCAL;
    }
    int id = -1, follow = 0;
    if (!strcmp(t1, "-f")) {
        if (!t2 || parse_int(t2, 1, INT_MAX, &id) < 0) {
            printf("[Client] Usage: logs <job_id> [-f]\n");
            return CMD_LOCAL;
        }
        follow = 1;
    } else {
        if (parse_int(t1, 1, INT_MAX, &id) < 0) {
            printf("[Client] Usage: logs <job_id> [-f]\n");
            return CMD_LOCAL;
        }
        if (t2) {
            if (strcmp(t2, "-f") != 0) {
                printf("[Client] Usage: logs <job_id> [-f]\n");
                return CMD_LOCAL;
            }
            follow = 1;
        }
    }
    char payload[48];
    snprintf(payload, sizeof payload, "%d %d", id, follow);
    cmd_result_t r = send_cmd(c, MSG_LOGS_REQ, payload);
    if (r == CMD_SENT) {
        c->last_log_char = '\n';
        if (follow) {
            c->following_job = id;   /* the prompt stays hidden until the job ends, error, or Ctrl+C */
            c->waiting = 0;
            c->waiting_logs = 0;
        } else {
            c->waiting_logs = 1;
        }
    }
    return r;
}

cmd_result_t cmd_handle_line(client_t *c, char *line) {
    while (isspace((unsigned char)*line)) line++;
    size_t n = strlen(line);
    while (n > 0 && isspace((unsigned char)line[n - 1])) line[--n] = '\0';
    if (n == 0) return CMD_LOCAL;

    char *rest = line + n;                 /* empty string by default */
    char *sp = line;
    while (*sp && !isspace((unsigned char)*sp)) sp++;
    if (*sp) {
        *sp = '\0';
        rest = sp + 1;
        while (isspace((unsigned char)*rest)) rest++;
    }

    int id;
    if (!strcmp(line, "nodes")) {
        if (*rest) { printf("[Client] Usage: nodes\n"); return CMD_LOCAL; }
        return send_cmd(c, MSG_NODES_REQ, "");
    }
    if (!strcmp(line, "submit"))  return do_submit(c, rest);
    if (!strcmp(line, "logs"))    return do_logs(c, rest);
    if (!strcmp(line, "status")) {
        if (need_job_id(rest, &id, "status") < 0) return CMD_LOCAL;
        char p[32]; snprintf(p, sizeof p, "%d", id);
        return send_cmd(c, MSG_STATUS_REQ, p);
    }
    if (!strcmp(line, "cancel")) {
        if (need_job_id(rest, &id, "cancel") < 0) return CMD_LOCAL;
        char p[32]; snprintf(p, sizeof p, "%d", id);
        return send_cmd(c, MSG_CANCEL_REQ, p);
    }
    if (!strcmp(line, "help")) {
        if (*rest) { printf("[Client] Usage: help\n"); return CMD_LOCAL; }
        print_help();
        return CMD_LOCAL;
    }
    if (!strcmp(line, "exit") || !strcmp(line, "quit")) {
        if (*rest) { printf("[Client] Usage: %s\n", line); return CMD_LOCAL; }
        return CMD_QUIT;
    }

    printf("[Client] Unknown command '%s'. Type 'help'.\n", line);
    return CMD_LOCAL;
}
