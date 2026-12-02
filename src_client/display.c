#include "client.h"
#include <stdio.h>
#include <string.h>

void print_prompt(void) {
    fputs("client> ", stdout);
    fflush(stdout);
}

static int idle(const client_t *c) { return !c->waiting && c->following_job < 0; }

static void finish_reply(client_t *c) {
    c->waiting = 0;
    c->waiting_logs = 0;
    if (c->following_job < 0) print_prompt();
}

void display_message(client_t *c, const msg_t *m) {
    switch (m->type) {
    case MSG_EVENT:
        if (idle(c)) {
            fputs("\r\033[K", stdout);        /* wipe the "client> " prompt */
        } else if ((c->following_job >= 0 || c->waiting_logs) && c->last_log_char != '\n') {
            putchar('\n');
            c->last_log_char = '\n';
        }
        printf("[Event] %s\n", m->payload);
        if (idle(c)) print_prompt();
        fflush(stdout);
        break;

    case MSG_SUBMIT_OK: {
        if (c->discard_replies > 0) { c->discard_replies--; break; }
        if (idle(c)) fputs("\r\033[K", stdout);
        int id = 0;
        char note[256] = "";
        sscanf(m->payload, "%d %255[^\n]", &id, note);
        if (!strncmp(note, "CRON ", 5)) {
            printf("[Client] Cron template registered (%s).\n", note + 5);
            printf("[Client] Template ID assigned: %d\n", id);
        } else {
            if (note[0]) printf("[Client] Job submitted (%s).\n", note);
            else         puts("[Client] Job submitted.");
            printf("[Client] Job ID assigned: %d\n", id);
        }
        finish_reply(c);
        break;
    }
    case MSG_SUBMIT_REJECT:
        if (c->discard_replies > 0) { c->discard_replies--; break; }
        if (idle(c)) fputs("\r\033[K", stdout);
        if (!strcmp(m->payload, "QUEUE_FULL"))
            puts("[Client] QUEUE_FULL: the job queue is full. Try again later.");
        else
            printf("[Client] Submit rejected: %s\n", m->payload);
        finish_reply(c);
        break;

    case MSG_NODES_RESP:
    case MSG_STATUS_RESP:
    case MSG_CANCEL_RESP:
    case MSG_CRONS_RESP:
    case MSG_CANCEL_CRON_RESP:
    case MSG_MIGRATE_RESP:
        if (c->discard_replies > 0) { c->discard_replies--; break; }
        if (idle(c)) fputs("\r\033[K", stdout);
        printf("%s\n", m->payload);
        finish_reply(c);
        break;

    case MSG_ERROR:
        if (c->discard_replies > 0) { c->discard_replies--; break; }
        if (c->discard_logs > 0)    { c->discard_logs--; break; }
        if (idle(c)) {
            fputs("\r\033[K", stdout);
        } else if ((c->following_job >= 0 || c->waiting_logs) && c->last_log_char != '\n') {
            putchar('\n');
        }
        printf("[Client] Error: %s\n", m->payload);
        c->following_job = -1;
        c->last_log_char = '\n';
        finish_reply(c);
        break;

    case MSG_LOGS_DATA:
        if (c->discard_logs > 0) break;
        if (c->following_job < 0 && !c->waiting_logs) break;   /* late data after Ctrl+C */
        if (m->len) {
            fwrite(m->payload, 1, m->len, stdout);
            c->last_log_char = m->payload[m->len - 1];
        }
        fflush(stdout);
        break;

    case MSG_LOGS_END: {
        if (c->discard_logs > 0) { c->discard_logs--; break; }
        if (c->following_job < 0 && !c->waiting_logs) break;   /* late message after Ctrl+C */
        int id = 0, finished = 0;
        sscanf(m->payload, "%d %d", &id, &finished);
        if (c->following_job >= 0 && id != c->following_job) break;   /* stale end from previous job */
        if (c->last_log_char != '\n') {
            putchar('\n');
            c->last_log_char = '\n';
        }
        if (finished && c->following_job == id) {
            printf("-- Job %d finished --\n", id);
        }
        c->following_job = -1;
        finish_reply(c);
        break;
    }
    default:
        break;   /* worker-only message types are not meant for clients */
    }
    fflush(stdout);
}
