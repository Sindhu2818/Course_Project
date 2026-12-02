# Distributed Compute Cluster

A fault-tolerant distributed compute cluster written in C over plain TCP and UDP sockets for Linux and macOS. The system consists of three programs:

- **`scheduler`** — Central server that answers UDP discovery broadcasts, authenticates clients, tracks workers and their resources, maintains a bounded 1024-job queue, schedules jobs under `FIFO` or `PRIORITY` (with aging), buffers output logs, and pushes asynchronous `[Event]` notifications to job owners.
- **`worker`** — Execution daemon that discovers the scheduler via UDP (or falls back to an explicit IP/port), clamps offered capacity to physical host limits, isolates each job in `/tmp/osn_job_<id>`, drops privileges to `nobody` when run under `sudo`, enforces CPU/RAM/process/wall-clock limits, captures output, and reports telemetry and crash diagnosis.
- **`client`** — Interactive shell that discovers the scheduler, logs in a user (allowing multiple concurrent sessions under the same username), multiplexes `stdin` and the scheduler socket with `poll()` so `[Event]` lines appear while idle at the `client>` prompt, and automatically reconnects if the connection drops.

---

## Repository Layout

```text
.
├── Makefile
├── PLAN.md                  # Day-by-day milestone plan and ownership checklist
├── TEAM_TODO.md             # Cross-cutting team notes and integration items
├── common/
│   ├── protocol.h           # Shared wire framing, message types, state enums, username validator
│   ├── net.h / net.c        # TCP helpers, non-blocking socket setup, length-prefixed framing
│   ├── log.h / log.c        # Thread-safe central log_line() with [HH:MM:SS] [<TAG>] timestamps
│   └── discovery.h / .c     # UDP broadcast/loopback discovery probe and background responder
├── src_scheduler/
│   ├── scheduler.h          # Job, worker, and non-blocking connection table definitions
│   ├── main.c               # Argument parsing and startup (§2A)
│   ├── loop.c               # Single-threaded poll() event loop and 1 s scheduling tick (§4A)
│   ├── conn.c               # Incremental non-blocking frame reader and buffered writer (§4A)
│   ├── handlers.c           # Login, worker registration, nodes, status, submit, JOB_DONE, events
│   ├── jobs.c               # Job table, effective priority aging, state/decision logging (§4B, §7)
│   ├── workers.c            # Worker table, resource accounting, worker state logging (§2B, §7)
│   ├── pass.c               # Scheduling pass: order, match, choose, no-match (§4B, §4D, §11)
│   ├── deps.c               # Job dependencies (-depends-on), groups (-group), cascading cancel (§8)
│   ├── cron.c               # Recurring (cron) job templates, 1 s timer injection, crons/cancel-cron (§12)
│   ├── preempt.c            # Priority-1 job preemption and victim resource holds (§10)
│   ├── logbuf.c             # 64 KB per-job output ring buffer and live `logs -f` streaming (§6)
│   └── cache.c              # Binary loader, PATH command resolution, MSG_ASSIGN_JOB packer (§1, §13)
├── src_worker/
│   ├── worker.h             # Worker configuration, stdin admin reader, job staging types
│   ├── main.c               # Argument parsing, capacity clamping, discovery + fallback (§2B, §2C)
│   ├── sysinfo.c            # Host core and physical RAM detection (Linux sysconf / macOS sysctl)
│   ├── telemetry.c          # Live job RSS, CPU time, page faults (Linux /proc, macOS proc_pidinfo) (§5D)
│   ├── admin.c              # Non-blocking stdin reader for local 'drain' command (§9)
│   ├── cache.c              # MSG_ASSIGN_JOB parser, /tmp/osn_job_<id> staging, content-addressed cache/ (§1, §5A, §13)
│   ├── exec.c               # fork + execvp job runner with privilege drop and rlimits (§5A, §5B)
│   └── monitor.c            # SIGCHLD self-pipe, wall-clock deadlines, output tailing, JOB_DONE
├── src_client/
│   ├── client.h             # Client state and incremental frame reader
│   ├── main.c               # poll() loop over stdin + scheduler socket, Ctrl+C handling (§3)
│   ├── conn.c               # Discovery + fallback connect, login prompt, automatic reconnect (§3)
│   ├── commands.c           # Command parser (nodes, submit, status, logs, cancel, help, exit)
│   └── display.c            # Prompt rendering, asynchronous [Event] printing, log streaming
└── tests/
    ├── m1_check.c           # End-to-end Milestone 1 verification program in C
    ├── m2_check.c           # End-to-end Milestone 2 & fault-injection verification program in C
    ├── logs_test.c          # Streaming logs & 64 KB ring buffer test in C (§6)
    ├── cancel_test.c        # Job cancellation & SUSPECTED/DEAD worker warnings test in C (§5C, §4C)
    ├── deps_test.c          # Job dependencies, groups & cascading cancel test in C (§8)
    ├── cron_test.c          # Recurring (cron) templates, timer injection & cancel-cron test in C (§12)
    ├── exec_test.c          # Unit test for worker job isolation, rlimits, and output capture
    ├── sched_day2.py        # Protocol-level test suite for scheduler handlers, events, and queue cap
    ├── sched_day3.py        # Scheduling pass: FIFO/PRIORITY order, aging, choose, full-queue latency
    ├── drive_client.py      # Automated client driver (login validation, same-name sessions, logs)
    ├── fake_scheduler.c     # Standalone mock scheduler for isolated client unit testing
    └── progs/               # Test job programs (hello, infinite_loop, sleeper, mem_leak, segfault,
                             # fpe, writes_home, checkpoint_counter)
```

---

## Building

Requires `gcc` (or `clang` on macOS) with POSIX threads and standard sockets.

```bash
# Build scheduler, worker, client, and all test job programs in tests/progs/
make

# Build only the test job binaries
make progs

# Remove all compiled binaries and object files
make clean
```

The build produces three top-level executables named `scheduler`, `worker`, and `client`, plus the test programs under `tests/progs/`.

---

## Running the System

> **Team Discovery Port:** By default, `-discovery-port` is `9999` as required by §2A. On a shared network or hotspot, pass `-discovery-port 6890` to `scheduler`, `worker`, and `client`.

### 1. Start the Scheduler (§2A)

```bash
./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
```

Example:

```bash
./scheduler 8080 PRIORITY -discovery-port 6890
```

### 2. Start One or More Workers (§2B, §5A)

```bash
sudo ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]
```

- The worker first broadcasts a UDP discovery request on `-discovery-port` (3 attempts, 2 s timeout each). If no reply arrives, it falls back to `<scheduler_ip> <scheduler_port>`.
- `-cores` and `-ram` are clamped to the machine's actual online CPU cores and physical RAM with a warning; `-gpu` is a logical counter and is never clamped.
- Run under `sudo` so the worker can `chown` `/tmp/osn_job_<id>` and drop privileges (`setgid` + `setuid`) to `nobody` before `execvp()`. When run without root during local development, the worker prints a warning and skips privilege dropping.

Example:

```bash
sudo ./worker 127.0.0.1 8080 -cores 4 -ram 2048 -gpu 1 -discovery-port 6890
```

### 3. Start the Client (§3)

```bash
./client [<scheduler_ip> <scheduler_port>] [-user <username>] [-discovery-port <port>]
```

Example:

```bash
./client 127.0.0.1 8080 -user lordz -discovery-port 6890
```

#### Client Commands

| Command | Description |
|---|---|
| `nodes` | List registered workers, their state (`ALIVE`, `SUSPECTED`, `DEAD`, `DRAINING`), free/total cores, RAM, GPUs, and active job count. |
| `submit <binary> -cores <n> -ram <MB> -time <sec> -prio <1-3> [-gpu <n>] [-depends-on <ids>] [-group <id>] [-every <sec>] [-preemptible]` | Submit a job executable path (transferred to the worker) or a bare `PATH` command (such as `ls`), with optional dependencies (`1,2,g3`), group membership, recurring cron interval, or preemption flag. |
| `status <job_id>` | Show job state, owner, assigned worker, binary, resource request (and effective aged priority), exit code / signal, and failure reason. |
| `logs <job_id> [-f]` | Print captured stdout/stderr so far, or stream live output with `-f` until the job finishes or `Ctrl+C` is pressed. |
| `cancel <job_id>` | Cancel a `QUEUED`, `WAITING`, or `RUNNING` job. |
| `crons` | List registered recurring cron templates (ID, status, interval, runs, user, command). |
| `cancel-cron <template_id>` | Stop future runs of a recurring cron template without affecting running or queued copies. |
| `help` / `exit` | Display command usage or close the client session. |

---

## Protocol Overview

### 1. UDP Discovery (`common/discovery.c`)

- **Probe (`Worker` / `Client` → `Scheduler`):** Broadcasts `"OSN_DISCOVER"` to `255.255.255.255:<discovery_port>` (and `127.0.0.1:<discovery_port>` for single-host testing). Waits up to 2000 ms per attempt, retrying up to 3 times.
- **Reply (`Scheduler` → `Worker` / `Client`):** Responds with `"OSN_SCHEDULER <tcp_port>"`. The requester extracts the sender's IP address from `recvfrom()` and connects over TCP to `<sender_ip>:<tcp_port>`.
- The responder socket binds with `SO_REUSEADDR` and `SO_REUSEPORT` so rapid scheduler restarts never fail with `EADDRINUSE`.

### 2. TCP Framing (`common/protocol.h`, `common/net.c`, `src_scheduler/conn.c`)

Every message on a TCP connection is a single length-prefixed frame in network byte order (big-endian):

```text
+--------------------+------------------+-------------------------+
| uint32 payload_len | uint16 msg_type  | payload (payload_len B) |
+--------------------+------------------+-------------------------+
|<---- 4 bytes ----->|<--- 2 bytes ---->|<-- 0 .. 64 MB bytes --->|
```

- Text payloads are NUL-terminated on receipt for convenience (the trailing NUL is not included in `payload_len`).
- Binary payloads (`MSG_ASSIGN_JOB`, `MSG_JOB_OUTPUT`, `MSG_CHECKPOINT`) carry a single-line ASCII metadata header terminated by `\n`, immediately followed by raw binary bytes.

### 3. Message Types (`msg_type_t`)

#### Client → Scheduler
| Message | Payload Format | Purpose |
|---|---|---|
| `MSG_HELLO_CLIENT` | `<username>` | First message on connect and reconnect (`1..31` chars: `[A-Za-z0-9_.-]`). |
| `MSG_NODES_REQ` | *(empty)* | Request formatted cluster worker table. |
| `MSG_STATUS_REQ` | `<job_id>` | Request formatted status for a job. |
| `MSG_SUBMIT` | `cores=<c> ram=<MB> time=<s> prio=<1-3> gpu=<g>\n<binary>` | Submit a job (later milestones append `depends=`, `group=`, `preemptible=`, `every=`). |
| `MSG_LOGS_REQ` | `<job_id> <follow 0\|1>` | Fetch buffered job logs or subscribe to live streaming (`1`). |
| `MSG_LOGS_STOP` | `<job_id>` | Stop following live logs (`Ctrl+C`). |
| `MSG_CANCEL_REQ` | `<job_id>` | Request cancellation of a job. |
| `MSG_CRONS_REQ` / `MSG_CANCEL_CRON_REQ` | *(empty)* / `<template_id>` | List or cancel recurring cron templates (§12). |
| `MSG_MIGRATE_REQ` | `<job_id>` | Trigger live job migration (§14). |

#### Scheduler → Client
| Message | Payload Format | Purpose |
|---|---|---|
| `MSG_HELLO_OK` | *(empty)* | Login accepted. |
| `MSG_ERROR` | `<error text>` | Request error or invalid login. |
| `MSG_NODES_RESP` | `<multi-line table>` | Ready-to-print worker status table. |
| `MSG_SUBMIT_OK` | `<job_id>[ <note>]` | Assigned job ID (with optional dependency/cron note). |
| `MSG_SUBMIT_REJECT` | `QUEUE_FULL` or `<reason>` | Submission rejected (e.g., queue at 1024 cap or missing binary). |
| `MSG_STATUS_RESP` | `<multi-line status>` | Ready-to-print job details. |
| `MSG_CANCEL_RESP` | `<text>` | Cancellation confirmation. |
| `MSG_LOGS_DATA` / `MSG_LOGS_END` | `<raw bytes>` / `<job_id> <finished 0\|1>` | Streamed log chunk and end-of-stream marker. |
| `MSG_EVENT` | `<event text>` | Asynchronous notification pushed to all active sessions of the job's owner; client prefixes `[Event] `. |

#### Worker ↔ Scheduler
| Message | Direction | Payload Format |
|---|---|---|
| `MSG_REGISTER_WORKER` | Worker → Scheduler | `cores=<n> ram=<MB> gpu=<n>` |
| `MSG_REGISTER_OK` | Scheduler → Worker | `<worker_id>` (assigned sequentially from `1001`) |
| `MSG_HEARTBEAT` | Worker → Scheduler | `cpu=<0-100> jobs=<n>\njob=<id> rss_kb=<n> cpu_ms=<n> faults=<n>\n...` |
| `MSG_ASSIGN_JOB` | Scheduler → Worker | `id=<id> cores=<c> ram=<MB> gpu=<g> time=<s> path_cmd=<0\|1> cached=<0\|1> hash=<hex> cmd=<name>\n<raw binary bytes>` |
| `MSG_JOB_OUTPUT` | Worker → Scheduler | `<job_id>\n<raw output bytes>` |
| `MSG_JOB_DONE` | Worker → Scheduler | `id=<id> state=<COMPLETED\|FAILED> exit=<code> sig=<sig> peak_rss_kb=<n> cpu_ms=<n> faults=<n>\n<reason>` |
| `MSG_CANCEL_JOB` | Scheduler → Worker | `<job_id>[ <reason>]` |
| `MSG_DRAIN` | Worker → Scheduler | *(empty)* |
| `MSG_CACHE_HAVE` / `MSG_CACHE_MISS` | Worker → Scheduler | `<hash1> <hash2> ...` / `<job_id> <hash>` |
| `MSG_CHECKPOINT` / `MSG_MIGRATE` | Worker ↔ Scheduler | `<job_id> <seq>\n<raw bytes>` / `<job_id>` |

---

## Running Tests

```text
# Full Milestone 1 & Milestone 2 verification suites in C
make m1_check && ./m1_check
make m2_check && ./m2_check

# Streaming logs & 64 KB ring buffer test in C
make logs_test && ./logs_test

# Job cancellation & worker SUSPECTED/DEAD warning test in C
make cancel_test && ./cancel_test

# Job dependencies, groups & cascading cancellation test in C
make deps_test && ./deps_test

# Recurring (cron) jobs test in C
make cron_test && ./cron_test

# Worker isolation and rlimits unit test in C
make exec_test && ./exec_test

# Protocol-level scheduler test (login, nodes, submit, PATH validation, 1024 queue cap, events)
python3 tests/sched_day2.py
python3 tests/sched_day3.py   # ~30 s (aging waits 20 s)

# Client interactive test against real scheduler or mock scheduler (--unit)
python3 tests/drive_client.py
python3 tests/drive_client.py --unit
```
