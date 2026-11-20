#ifndef PROTOCOL_H
#define PROTOCOL_H
/*
 * Shared wire protocol. Used by scheduler, worker and client.
 *
 * Every message on a TCP socket is one frame:
 *     [uint32 payload_len][uint16 type][payload bytes]     (network byte order)
 * Payloads are plain text unless noted. Text payloads are NUL-terminated by
 * recv_msg() for convenience (the NUL is not counted in len).
 */
#include <stdint.h>

#define DEFAULT_DISCOVERY_PORT 9999
#define MAX_USERNAME_LEN       31
#define MAX_FRAME_PAYLOAD      (64u * 1024u * 1024u)   /* room for big binaries (Sec 13) */

/* ---- full lifecycle, even for states used only in later milestones ---- */
typedef enum {
    JOB_QUEUED, JOB_RUNNING, JOB_COMPLETED, JOB_FAILED, JOB_CANCELLED,
    JOB_WAITING, JOB_LOST, JOB_FAILED_PERMANENT
} job_state_t;

typedef enum { WORKER_ALIVE, WORKER_SUSPECTED, WORKER_DEAD, WORKER_DRAINING } worker_state_t;

static inline const char *job_state_name(job_state_t s) {
    static const char *n[] = {"QUEUED", "RUNNING", "COMPLETED", "FAILED", "CANCELLED",
                              "WAITING", "LOST", "FAILED_PERMANENT"};
    return (s >= 0 && s <= JOB_FAILED_PERMANENT) ? n[s] : "UNKNOWN";
}
static inline const char *worker_state_name(worker_state_t s) {
    static const char *n[] = {"ALIVE", "SUSPECTED", "DEAD", "DRAINING"};
    return (s >= 0 && s <= WORKER_DRAINING) ? n[s] : "UNKNOWN";
}

typedef enum {
    /* ---------------- client -> scheduler ---------------- */
    MSG_HELLO_CLIENT = 1,  /* "<username>". Always the first message, also after reconnect */
    MSG_NODES_REQ,         /* "" */
    MSG_SUBMIT,            /* "cores=2 ram=1024 time=10 prio=1 gpu=0\n<binary path or command>"
                              later flags are added as extra key=value pairs:
                              depends=1,2,g3 group=3 preemptible=1 every=30 */
    MSG_STATUS_REQ,        /* "<job_id>" */
    MSG_LOGS_REQ,          /* "<job_id> <follow 0|1>" */
    MSG_LOGS_STOP,         /* "<job_id>"  client pressed Ctrl+C while following */
    MSG_CANCEL_REQ,        /* "<job_id>" */

    /* ---------------- scheduler -> client ---------------- */
    MSG_HELLO_OK,          /* "" */
    MSG_ERROR,             /* "<text>"  generic error for the last request */
    MSG_NODES_RESP,        /* ready-to-print multi-line text (scheduler formats the table) */
    MSG_SUBMIT_OK,         /* "<job_id>[ <note>]"  e.g. "2 WAITING on Job 1" */
    MSG_SUBMIT_REJECT,     /* "QUEUE_FULL" or "<reason text>" */
    MSG_STATUS_RESP,       /* ready-to-print multi-line text */
    MSG_CANCEL_RESP,       /* "<text>" */
    MSG_LOGS_DATA,         /* raw bytes of job output */
    MSG_LOGS_END,          /* "<job_id> <job_finished 0|1>"  1 = job is done (print footer) */
    MSG_EVENT,             /* "<text>"  pushed any time; client prefixes "[Event] " */

    /* ---------------- worker <-> scheduler (agree on these with A and B) ---------------- */
    MSG_REGISTER_WORKER,   /* "cores=4 ram=2048 gpu=1" */
    MSG_REGISTER_OK,       /* "<worker_id>" */
    MSG_HEARTBEAT,         /* "cpu=12 jobs=1" (+ per-job telemetry lines later) */
    MSG_ASSIGN_JOB,        /* job description + binary info */
    MSG_JOB_OUTPUT,        /* "<job_id>\n<raw bytes>" */
    MSG_JOB_DONE           /* "<job_id> <exit info>" */
} msg_type_t;

#endif
