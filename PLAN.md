# Distributed Compute Cluster: Project Plan

**Deadline:** Wed 2 Dec 2026 · **Total:** 400 marks · **Team:** Sindhu, Hitesh, Pavan

Shared live checklist: https://claude.ai/artifact/YTUXgqjBWGgbi6ojHjM3e1 (tick boxes there or here).

## Ownership (by feature, end to end)

| Owner | Area | Spec sections | Marks |
|---|---|---|---|
| **Hitesh** | Scheduling engine | 2A scheduler start, 4A concurrency, 4B FIFO/PRIORITY + aging, 4C heartbeats & fault tolerance, 4D load-aware, 10 preemption, 11 fair-share quotas | 145 |
| **Pavan** | Execution & macOS | 2B worker, 5A isolation & rlimits, 5B output capture, 5D telemetry, 5E crash diagnosis, 9 draining, 13 executable caching. Owns all macOS testing. | 115 + macOS QA |
| **Sindhu** | Client, protocol, data paths | 2C discovery, 3 client (built, extend), 7 logging, 5C cancellation, 6 streaming logs, 8 dependencies & groups, 12 cron, 14 checkpoints & migration | 140 |

## Architecture decisions (Day 1)

- **Concurrency:** single-threaded `poll()` event loop in both scheduler and worker. The 1 s scheduling tick and 2 s heartbeat are poll timeouts. `SIGCHLD`/`SIGINT` reach the loop through a self-pipe.
- **Layout:** `src_scheduler/` split into `loop.c jobs.c workers.c pass.c deps.c cron.c logbuf.c ckpt.c cache.c`; `src_worker/` into `conn.c exec.c monitor.c cache.c ckpt.c`. Separate files mean two owners rarely edit the same one.
- **Protocol:** `common/protocol.h` is jointly owned. Any change goes through a PR that someone else reviews.
- **Data first:** the job struct carries every field from day one (deps, group, attempts, preemptible, checkpoint, template id, excluded worker).

## Ground rules from the spec

- Everyone commits their own work. Graders read `git log` to see who did what.
- Imperative commit messages that say what changed, e.g. "Add heartbeat timeout to worker table". Never "fix" or "changes".
- AI agents are allowed on the code (per the updated course spec). Whoever uses one still reviews, understands and commits the work under their own name.
- Test discovery on a personal hotspot only, with our team discovery port: always pass `-discovery-port 6890` to scheduler, worker and client. The built-in default stays 9999, as §2A requires.
- Strict-TA tests with `sudo`, so run every integration test with sudo too.

## Daily routine (everyone, every day)

- 15-min standup: done / doing / blocked
- Pull and rebase on main before starting
- Small commits with descriptive messages
- Run the smoke test before merging
- Push everything before sleeping

---

## Day 1 · Sat 21 Nov · M1: Kickoff, freeze interfaces and skeletons

**Team**
- [ ] Everyone reads the full spec, pages 1–19, especially State Machines and Order of Scheduling Decisions
- [ ] Agree on the `poll()` event-loop model for scheduler and worker
- [ ] Freeze worker↔scheduler payloads in `protocol.h`: REGISTER, HEARTBEAT (+telemetry), ASSIGN_JOB, JOB_OUTPUT, JOB_DONE; reserve CANCEL_JOB, DRAIN, CACHE_HAVE/MISS, CHECKPOINT, MIGRATE
- [ ] Add `scheduler` and `worker` targets to the Makefile
- [x] Pick a team discovery port: **6890**
- [ ] Pick a branch/PR workflow

**Hitesh**
- [x] `src_scheduler/` skeleton: argv parsing (port, FIFO|PRIORITY, `-discovery-port`) (§2A)
- [x] Job struct with every field for later sections, plus a job table
- [x] Worker table struct (state, capacity, free resources, cpu%, missed heartbeats)

**Pavan**
- [x] `src_worker/` skeleton: argv parsing, `-cores`/`-ram` clamping with warnings (sysconf; HW_MEMSIZE on Mac) (§2B)
- [x] Discovery with fallback message, using `common/discovery`
- [x] Non-blocking stdin reader stub for the `drain` command

**Sindhu**
- [x] `log_line()`: `[HH:MM:SS]` timestamps, `[SCHEDULER]` / `[WORKER id]` tags (§7)
- [x] Scheduler-side UDP discovery responder with SO_REUSEADDR/SO_REUSEPORT (§2C)
- [x] `tests/progs/`: hello, infinite_loop, sleeper, mem_leak, segfault, fpe, writes_home, checkpoint_counter

**Done when:** `make` builds scheduler, worker and client. A worker finds the scheduler over UDP on one machine.

## Day 2 · Sun 22 Nov · M1: Core pipeline, a job travels end to end

**Hitesh**
- [x] `poll()` loop: accept, per-connection frame reader, dispatch by msg type (§4A)
- [x] Handlers: HELLO_CLIENT, NODES, STATUS, SUBMIT parsing and validation
- [x] Bounded queue of 1024 that returns QUEUE_FULL without blocking (§4A)
- [x] Worker registration with IDs from 1001, plus the connect log line

**Pavan**
- [x] Job runner: `fork` + `execvp`, never `system()` (§5)
- [x] Per-job dir `/tmp/osn_job_<id>`, binary copy, chown to nobody
- [x] `setgid` then `setuid` to nobody, checking return values; if not root, print a warning and skip (§5A)
- [x] RLIMIT_CPU, RLIMIT_AS, RLIMIT_NPROC (64)
- [x] stdout/stderr → `output.log` before exec (§5B)

**Sindhu**
- [x] Binary transfer: scheduler reads the file, detects bare PATH commands (§1)
- [x] ASSIGN_JOB carries the binary; worker writes it into the job dir
- [x] Point the client at the real scheduler; keep `fake_scheduler` for unit tests only
- [x] Validate the username flow and same-name logins (both kept) (§3)

**Done when:** client → `submit /bin/ls` → runs on a worker on the same machine, and the scheduler logs it.

## Day 3 · Mon 23 Nov · M1: Scheduling pass and job limits

**Hitesh**
- [x] Scheduling pass: order → match → choose → no-match (§4B)
- [x] FIFO blocks at the head; PRIORITY moves on, with aging (+1 per 10 s, floor 1)
- [x] Run the pass on submit, finish, register and heartbeat, plus a 1 s tick
- [x] Free/used accounting for cores, RAM and GPU per worker

**Pavan**
- [x] Wall-clock deadline timer → SIGKILL, reason recorded (§5A)
- [x] SIGCHLD self-pipe + `waitpid`, no zombies
- [x] Tail `output.log` every 500 ms → JOB_OUTPUT; send the remainder, then JOB_DONE (§5B)
- [x] Remove the job dir after the final report

**Sindhu**
- [x] `[Event]` pushes to the owner only: RUNNING, COMPLETED, FAILED + reason (§3)
- [x] Log every job/worker state change and scheduling decision through `log_line` (§7)
- [x] `status` shows state and assigned worker; `nodes` table matches the spec layout

**Done when:** PRIORITY ordering and aging behave as specified. `infinite_loop -time 3` fails with "Wall-clock timeout exceeded (3s limit)".

## Day 4 · Tue 24 Nov · M1: Integration and freeze

**Team**
- [ ] Three-laptop run on a hotspot (Linux + Pavan's Mac), everything under sudo
- [ ] Fix integration bugs; no new features today

**Hitesh**
- [x] Submit 1025 jobs: QUEUE_FULL is reported, nothing vanishes
- [x] Show `status`/`nodes` never wait behind a scheduling pass

**Pavan**
- [x] macOS build fixes; `proc_pidinfo` RSS check stubbed in
- [x] `writes_home` gets "Permission denied" under sudo

**Sindhu**
- [x] `tests/m1_check.c` covering the spec's example sessions
- [x] README: build, run, protocol overview

**Done when:** every M1 section (2, 3, 4A–B, 5A–B, 7) demoed. Tag `m1`.

## Day 5 · Wed 25 Nov · M2: Heartbeats, telemetry, streaming logs

**Hitesh**
- [x] Heartbeat every 2 s; missed-count → SUSPECTED (1) → DEAD (3) (§4C)
- [x] SUSPECTED goes back to ALIVE when a heartbeat arrives; only ALIVE workers qualify
- [x] Treat a dropped TCP connection as DEAD

**Pavan**
- [x] Telemetry on Linux: `/proc/<pid>/stat` + `statm` (RSS, page faults, CPU time) (§5D)
- [x] Telemetry on macOS: `proc_pidinfo` via `libproc.h`
- [x] Peak RAM for finished jobs; cpu% = `getloadavg` / cores × 100, capped

**Sindhu**
- [x] Scheduler keeps a 64 KB ring buffer of output per job (§6)
- [x] `logs <id>` prints the buffer; `logs -f` subscribes and gets LOGS_DATA pushes
- [x] Ctrl+C in follow sends LOGS_STOP; print the `-- Job N finished --` footer

**Done when:** `kill -STOP` a worker → SUSPECTED, then DEAD after about 6 s. A mem_leak job's RAM climbs in `status`.

## Day 6 · Thu 26 Nov · M2: Fault tolerance, diagnosis, cancel, drain

**Hitesh**
- [x] Rescue: RUNNING → LOST → QUEUED; retry limit 3 as a constant (§4C)
- [x] FAILED_PERMANENT plus event; re-queued jobs bypass the queue cap
- [x] Load-aware choose (lower cpu%, then fewer jobs) with the "chosen over" log (§4D)

**Pavan**
- [x] Crash diagnosis: WIFEXITED/WIFSIGNALED, signal names, 127 = command not found (§5E)
- [x] Worker-known reasons (timeout, cancel, preempt, migrate) override signal numbers
- [x] macOS RSS watchdog: SIGKILL when RSS exceeds `-ram`
- [x] Drain via the stdin `drain` command or SIGINT → DRAIN msg, finish jobs, exit (§9)

**Sindhu**
- [x] Cancel: QUEUED removed; RUNNING → worker SIGKILL + `waitpid`; WAITING cancelled (§5C)
- [x] Resources returned; event "RUNNING -> CANCELLED (requested by X)"
- [x] Warn the owner when their job's worker turns SUSPECTED or DEAD (§3)

**Done when:** the §4C example session reproduces line for line on two workers.

## Day 7 · Fri 27 Nov · M2: Fault injection and freeze

**Team**
- [ ] Fault matrix: `kill -9` a worker mid-job, close a laptop lid, drop wifi, restart the scheduler immediately, drain mid-job, cancel during `logs -f`
- [ ] Catch up on any M1/M2 leftovers

**Hitesh**
- [x] DRAINING workers excluded from match; a drained exit is not rescued
- [x] Worker reconnect gets a new ID; its old jobs are handled correctly

**Pavan**
- [x] Zombie check (`ps`) after cancels and timeouts on Linux and macOS
- [x] Telemetry figures sanity-checked against `top` on both OSes

**Sindhu**
- [x] `tests/m2_check.c`
- [x] `status` prints the telemetry block in the spec's layout

**Done when:** every M2 section (4C–D, 5C–E, 6, 9) demoed. Tag `m2`.

## Day 8 · Sat 28 Nov · M3: Dependencies, preemption, caching core

**Hitesh**
- [x] Preemption for priority-1 jobs at step 4: lowest priority first, newest first among equals, kill just enough (§10)
- [x] No attempt cost; hold victims until the priority-1 job starts; release if it is cancelled or fails

**Pavan**
- [x] Hash binaries by content (SHA-256 or SHA-1) (§13)
- [x] Worker `cache/` dir honours `OSN_CACHE_DIR`; scheduler tracks hashes per worker
- [x] "Already have it" message; cache-miss fallback sends the full file without costing an attempt

**Sindhu**
- [x] `-depends-on` and `-group` in client and scheduler; WAITING state (§8)
- [x] Resolve `gN` at submit time; reject unknown job/group IDs
- [x] Promote to QUEUED when all deps are COMPLETED; cascading cancel

**Done when:** the §8 dependency example and a §10 preemption scenario both work.

## Day 9 · Sun 29 Nov · M3: Quotas, cache limits, cron

**Hitesh**
- [x] Fair-share check between steps 1 and 2: more than 50% of non-DEAD cores (§11)
- [x] Log one skip line per pair per pass
- [x] Audit the whole pass against "Order of Scheduling Decisions" (p.18)

**Pavan**
- [x] LRU eviction with `OSN_CACHE_SIZE_MB` (default 512); never evict the newest or in-use binary
- [x] Report remaining hashes after eviction; rescan the cache on restart
- [x] Tiebreak order idle > cached > cpu% > jobs, logging the reason (§13)
- [x] Run the A, B, A, C test with a 2 MB cache: B is evicted

**Sindhu**
- [x] `-every` templates with their own IDs; 1 s timer injects copies (§12)
- [x] Event "Cron 1 injected Job 7 (run #3)"; reject `-every` combined with `-depends-on`
- [x] `crons` and `cancel-cron` commands in the client

**Done when:** every M3 section (8, 10–13) demoed. Tag `m3`.

## Day 10 · Mon 30 Nov · M4: M3 regression, then checkpoints and migration

**Team**
- [ ] Morning: M3 regression on the hotspot with sudo (passed on localhost without sudo, 2 Dec; hotspot + sudo still to do)

**Hitesh**
- [x] `migrate <id>`: validate it exists and is RUNNING; QUEUED with no attempt cost (§14)
- [x] Exclude the source worker when another qualifies
- [x] Resume from checkpoint after preemption or a DEAD worker

**Pavan**
- [x] Create `OSN_CHECKPOINT_DIR` in the job dir; chown it to nobody
- [x] Place the received checkpoint before exec
- [x] Migrate kill: SIGTERM, then SIGKILL 2 s later

**Sindhu**
- [x] Worker checks `stat()` mtime every 500 ms → CHECKPOINT msg
- [x] Scheduler keeps the latest checkpoint per job; sends it after choose, before the binary
- [x] `status` shows checkpoint number, size and age; client `migrate` command with error messages

**Done when:** `checkpoint_counter` migrates partway through and continues from its last checkpoint.

## Day 11 · Tue 1 Dec · Final: Full regression on both OSes

**Team**
- [ ] Walk through all 400 marks section by section on Linux and macOS under sudo
- [x] Run ASan/valgrind on scheduler and worker; check for fd leaks
- [x] Check `git log`: everyone has commits and no message is vague
- [x] Finish the README: design, protocol, how to run each feature

**Sign-offs**
- [x] Hitesh: §2A, 4A–D, 10, 11 (Linux, 3 Dec: full suite in a fresh clone; sudo run still to do)
- [ ] Pavan: §2B, 5A/B/D/E, 9, 13, plus every macOS path
- [x] Sindhu: §2C, 3, 5C, 6, 7, 8, 12, 14

**Done when:** every row of the marks table demonstrated at least once today.

## Day 12 · Wed 2 Dec · Submit: Freeze and submit

**Team**
- [ ] Blocker fixes only; code freeze at least 6 hours before the deadline
- [ ] Fresh-clone build on Linux and macOS (Linux/WSL fresh-clone build + m4_check passed; macOS still to do)
- [ ] Tag `v1.0` and submit
- [ ] Rehearse the demo script once (script: `DEMO.md`)

**Done when:** submitted and confirmation received.
