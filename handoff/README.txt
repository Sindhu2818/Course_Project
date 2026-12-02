Day 10 hand-off patches (made 2 Dec against Hitesh's commit 2ec4461, on top of Sindhu's 6e401c4).
Apply in this order. Read each patch first, then build, test and commit under
your own name.

1. Sindhu: sindhu-day10.patch
   git pull --rebase && git apply handoff/sindhu-day10.patch
   make && python3 tests/sched_day10.py && python3 tests/worker_day10.py
   Suggested commit message:
     Add checkpoint watcher, scheduler checkpoint store, status checkpoint line and client migrate

     The worker stat()s each job's $OSN_CHECKPOINT_DIR/state every 500 ms and
     sends a changed file as MSG_CHECKPOINT, with one last look before JOB_DONE
     so the checkpoint saved on SIGTERM is never lost. The scheduler keeps the
     latest checkpoint per job (src_scheduler/ckpt.c), numbers it itself and
     sends it to the chosen worker before ASSIGN_JOB. status shows the
     checkpoint number, size and age; the client gains `migrate <job_id>` (§14).

2. Pavan: pavan-day10.patch (after Sindhu's is pushed)
   git pull --rebase && git apply handoff/pavan-day10.patch
   make && python3 tests/worker_day10.py && python3 tests/m4_check.py
   Suggested commit message:
     Remove the job dir before JOB_DONE and clear leftover job dirs before staging

     Two workers on one machine share /tmp/osn_job_<id>. The old worker removed
     it after JOB_DONE, so a job migrated or preempted onto the other worker
     could lose its directory. Clean up before reporting, and remove a dir left
     by a killed worker so a new job never resumes from someone else's
     checkpoint/state.

When both patches are committed, delete this handoff/ folder in a final commit.
