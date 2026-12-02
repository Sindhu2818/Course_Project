# Team TODO: extra items outside PLAN.md

Things that came up while reviewing Day 1 and building Day 2 that aren't
checkboxes in PLAN.md. Tick them here (or delete the line) when done.

_Last updated: 3 Dec 2026 (Hitesh)_

## Everyone

- [ ] **Discovery port 6890.** Always pass `-discovery-port 6890` to `scheduler`, `worker` and `client`. Don't change `DEFAULT_DISCOVERY_PORT`: §2A says the default must stay 9999.
- [ ] **Agree a branch/PR workflow** at standup (still open from Day 1). PLAN.md says `common/protocol.h` changes go through a PR someone else reviews, but the protocol freeze and later protocol.h edits went straight to `main`.
- [ ] **Commit messages:** imperative and descriptive, e.g. "Add heartbeat timeout to worker table". The spec says badly written commits are penalised. `1c33486 small changes` is already pushed, so don't rewrite history; just avoid it from now on.
- [ ] **Run `python3 tests/sched_day2.py` before pushing** anything that touches the scheduler or `protocol.h`. It starts its own scheduler and checks login, nodes, status, submit and QUEUE_FULL. If you add a message type to `msg_type_t`, update the `NAMES` list at the top of the script to match.
- [ ] **`git pull --rebase` before starting work.** Three of us edited the `SCHED`/`WORKER_OBJS` lines of the Makefile on the same day and it conflicted.

## Day 10/11 hand-off (2 Dec)

- [x] **Sindhu: apply and commit `handoff/sindhu-day10.patch`** (landed as `071ed6e`) (your Day 10 boxes): worker checkpoint watcher (`stat()` every 500 ms → `MSG_CHECKPOINT`, one last look before `JOB_DONE`), `src_scheduler/ckpt.c` (latest checkpoint per job, sent before `ASSIGN_JOB`), the `Checkpoint: #N, size, age` line in `status`, and the client `migrate` command. Read it first, then `git apply handoff/sindhu-day10.patch`, `make && python3 tests/sched_day10.py && python3 tests/worker_day10.py`, and commit under your own name. Until it lands, the checkpoint checks in `sched_day10.py` and `m4_check.py` fail; the migrate-only ones pass.
- [x] **Pavan: apply and commit `handoff/pavan-day10.patch` after Sindhu's.** (committed by Hitesh as `042bdb6`, 3 Dec) It fixes a race when two workers share a machine: the old worker removed `/tmp/osn_job_<id>` *after* `JOB_DONE`, so a job migrated or preempted onto the second worker could lose its directory; it now cleans up before `JOB_DONE`, and staging clears a dir left by a killed worker (which could otherwise give a new job an old `checkpoint/state`).
- [ ] **Everyone: `python3 tests/m4_check.py`** is the Day 10 "done when" (real scheduler, two workers, client: migrate and dead worker). Run it under sudo too.
- [ ] **ASan note:** a sanitizer-built worker can't start jobs, because the child sets `RLIMIT_AS` before `exec` and ASan/LSan then can't map memory. To check the worker, comment out the `RLIMIT_AS` line in a scratch copy only. Scheduler and worker were clean under ASan+UBSan (Day 8/10, worker Day 6/8/10, m4); no fd growth after 27 jobs, 3 sessions and 3 migrations.
- [ ] **Still open for Day 11 sign-off:** nothing has been run on macOS or under sudo since Day 10. (§8 and §12 landed in `cb914bd` and `6e401c4`.)

## Day 12 hand-off (3 Dec)

- [x] **Pavan: apply and commit `handoff/pavan-day10.patch`, then `handoff/pavan-day12.patch`.** (committed by Hitesh as `042bdb6` and `2a53d73`, 3 Dec; `handoff/` removed) Day 12 is a blocker fix: a worker killed with `kill -9` left its jobs running, and on one machine the orphan kept writing `/tmp/osn_job_<id>/checkpoint/state` into the rerun of the same job id, so `m4_check` sometimes resumed from the wrong step (seen after `worker_day10.py`, which now cancels its job 1). On Linux the job child now sets `PR_SET_PDEATHSIG` after `setuid`; `worker_day10.py` checks it. macOS has no equivalent: there an orphan still survives, so kill jobs by hand after killing a worker there.
- [ ] **Pavan: Day 11 sign-off needs the Mac.** Linux side passes (`exec_test`, `worker_day6/7/8/10`, `m4_check`). Still open: `make clean && make all exec_test && sudo ./exec_test` on macOS, and one `DEMO.md` run with your Mac as worker 2.
- [ ] **Everyone: run the suite once under sudo** (`sudo ./m1_check`, `sudo python3 tests/m4_check.py`, ...). Nothing has been run as root since Day 10.
- [ ] **Tag `v1.0`** (both Pavan patches are on `main` and `handoff/` is gone): `git tag -a v1.0 -m "Final submission" && git push origin v1.0`.
- [ ] **Rehearse `DEMO.md` once** on the hotspot with all three laptops.

## Pavan

- [x] **Tick your Day 1 boxes in PLAN.md.** The worker skeleton, clamping, discovery fallback and stdin reader are all done and pushed.
- [ ] **Worker → scheduler registration format** (the scheduler side is live now):
  - send `MSG_REGISTER_WORKER` with payload `cores=<n> ram=<MB> gpu=<n>`
  - you get `MSG_REGISTER_OK` with payload `<worker_id>` (1001, 1002, ...), or `MSG_ERROR` + close if a value is bad
  - then send `MSG_HEARTBEAT` every 2 s: `cpu=<0-100> jobs=<n>` on the first line (per-job telemetry lines later)
- [ ] **Worker sockets:** the scheduler sends frames whenever it likes (ASSIGN_JOB, later CANCEL_JOB/MIGRATE), so read the scheduler socket inside the `poll()` loop, not with a blocking `recv_msg()` somewhere else.
- [ ] **Run `exec_test` on your Mac** (Day 4 portability fixes were checked by reading the code only): `make clean && make all exec_test && ./exec_test && sudo ./exec_test`. The `sudo` run should end with "writes_home gets Permission denied". Also run a worker under sudo and watch for the "RSS ... is over its ...MB limit" warning on `mem_leak`.
- [ ] **Optional:** Ctrl+C during the first ~6 s of discovery kills the worker at once (your `1c33486` change). That's fine for now. Revisit when §9 makes Ctrl+C mean "drain".

## Sindhu

- [x] **`sched_send_assign_job()` must not use `send_msg()` on a raw fd.** Scheduler sockets are non-blocking now (§4A), so a large binary would fail halfway with EAGAIN and corrupt the stream. Use the buffered writer instead:
  ```c
  conn_t *c = conn_find(w->conn);          /* worker_t.conn is a connection ID, not an fd */
  conn_send(c, MSG_ASSIGN_JOB, frame, len); /* queues; the loop flushes on POLLOUT */
  ```
  The `sched_assign_job(int worker_fd, ...)` signatures should take a `conn_t *` (or the worker) instead.
- [x] **Wire PATH detection into submit.** `on_submit()` in `src_scheduler/handlers.c` has `TODO(Sindhu, §1)`: call `sched_find_in_path()` so `submit nosuchcmd` is rejected at submit time instead of failing on the worker.
- [x] **Day 3 events:** use `notify_owner(job, "Job %d RUNNING on Worker %d.", ...)` from `handlers.c`. It sends `MSG_EVENT` to every session logged in under the job owner's name, so a reconnected client still gets its events.
- [x] **Day 3 `status`:** the scheduler already answers with Status, User, Assigned to, Binary and Request (`on_status()` in `handlers.c`). Extend that function rather than writing a second one.
- [x] **Username check is in two places now:** `protocol_valid_username()` in `protocol.h` and `valid_username()` in `handlers.c`. Hitesh will switch the scheduler to the shared one.
- [x] FYI: Hitesh restored your `progs` Makefile target (it was dropped in `73bb78f`) and silenced a warning in `tests/progs/infinite_loop.c`.

## Hitesh

- [x] Switch `handlers.c` to `protocol_valid_username()` and delete the local copy.
- [x] Day 3: the scheduling pass in `schedule_pass()` (now `src_scheduler/pass.c`): order → match → choose → no-match (§4B).
- [x] §4C: when a worker goes DEAD (`handle_close()` in `handlers.c`), move its RUNNING jobs RUNNING → LOST → QUEUED, up to 3 attempts.
- [x] §4C: heartbeat timeouts (ALIVE → SUSPECTED → DEAD) and SUSPECTED → ALIVE on a heartbeat (`on_heartbeat()`).
- [x] Day 8: submit accepts `preemptible=0|1` and the client has a `-preemptible` flag (needed to make a job a preemption victim). Sindhu: keep it when adding `-depends-on` and `-group` to `do_submit()`.
- [x] `python3 tests/sched_day8.py` covers drain, reconnect and preemption.
- [x] **Checkpoint contract (Pavan's worker side, Day 10):** each job has `<job_dir>/checkpoint/`, exported as `$OSN_CHECKPOINT_DIR`; the checkpoint is the single file `state` in it (what `checkpoint_counter` writes). Sindhu's mtime watcher should send that file as `MSG_CHECKPOINT "<job_id> <seq>\n<bytes>"`. To restore, the scheduler sends the same message to the new worker *before* `MSG_ASSIGN_JOB`; the worker writes it to `checkpoint/state` before exec. After a migrate the old job dir keeps its last `state` (the job saves one on SIGTERM).
