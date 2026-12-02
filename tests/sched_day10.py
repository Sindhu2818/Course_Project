#!/usr/bin/env python3
"""Day 10 scheduler checks: checkpoints and live migration (§14).

Raw-frame fake workers and clients drive a real ./scheduler, so every frame
the scheduler sends can be checked in order. Run from the repo root after `make`:

    python3 tests/sched_day10.py
"""
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sched_day2 as base
from sched_day2 import check
import sched_day3 as d3
from sched_day3 import client, worker, quiet
from sched_day8 import ask, submit, status, event

SPEC = "cores=1 ram=100 time=60 prio=2"

def next_frames(w, n):
    return [w.recv() for _ in range(n)]

def assigned_id(b):
    return int(b.split()[0][3:])

def ckpt(w, jid, seq, data):
    w.send("CHECKPOINT", ("%d %d\n" % (jid, seq)).encode() + data)

def migrate_flow():
    print("Migrate: RUNNING job stops, re-queues with no attempt used and resumes elsewhere")
    s = d3.Sched("FIFO")
    try:
        c = client("legz")
        w1 = worker("cores=1 ram=1000")
        j = submit(c, SPEC)
        t, b = w1.recv()
        check(t == "ASSIGN_JOB" and assigned_id(b) == j, "job %d starts on Worker %d with no checkpoint frame first" % (j, w1.id))
        w2 = worker("cores=1 ram=1000")

        ckpt(w1, j, 1, b"3\n"); ckpt(w1, j, 2, b"5\n"); time.sleep(0.3)
        st = status(c, j)
        check("Checkpoint: #2, 2 bytes," in st, "status shows checkpoint number, size and age -> %r" % st.splitlines()[-1])
        check("checkpoint #2 (2 bytes) from Worker %d" % w1.id in s.text(), "the scheduler logs each checkpoint")

        t, b = ask(c, "MIGRATE_REQ", str(j))
        check(t == "MIGRATE_RESP" and b == "[Client] Migrating Job %d off Worker %d. It will resume from checkpoint #2." % (j, w1.id),
              "client reply -> %r" % b)
        t, b = w1.recv()
        check((t, b) == ("MIGRATE", str(j)), "worker gets MIGRATE %d" % j)
        check("Status: RUNNING" in status(c, j), "job stays RUNNING until the worker reports it gone")
        t, b = ask(c, "MIGRATE_REQ", str(j))
        check(t == "ERROR" and "already being migrated" in b, "a second migrate is refused -> %r" % b)

        ckpt(w1, j, 3, b"6\n")                                  # saved on SIGTERM, sent before JOB_DONE
        w1.send("JOB_DONE", "id=%d state=FAILED exit=0 sig=0\nMigrated to another worker" % j)
        check(event(c, "Job %d stopped on Worker %d and moved back to QUEUED; it resumes from checkpoint #3." % (j, w1.id)),
              "owner event names the checkpoint the job resumes from")
        (t1, b1), (t2, b2) = next_frames(w2, 2)
        check(t1 == "CHECKPOINT" and b1 == "%d 3\n6\n" % j, "Worker %d gets checkpoint #3 first -> %r" % (w2.id, b1))
        check(t2 == "ASSIGN_JOB" and assigned_id(b2) == j, "then the job's ASSIGN_JOB")
        check(quiet(w1, 0.3), "the worker it left gets nothing although it is free too")
        check(event(c, "Job %d RUNNING on Worker %d." % (j, w2.id)), "RUNNING event shows the new worker, no attempt number")
        st = status(c, j)
        check("Attempts" not in st and "Assigned to: Worker %d" % w2.id in st, "no retry attempt was used")
        check("Job %d RUNNING -> QUEUED (migrated off Worker %d, no attempt used" % (j, w1.id) in s.text(),
              "state change logged with the reason")
    finally:
        s.stop()

def migrate_errors():
    print("Migrate: clear errors for unknown, queued and finished jobs")
    s = d3.Sched("FIFO")
    try:
        c = client("legz")
        t, b = ask(c, "MIGRATE_REQ", "42")
        check(t == "ERROR" and b == "Job 42 does not exist", "unknown job -> %r" % b)
        q = submit(c, SPEC)                                     # no workers: stays QUEUED
        t, b = ask(c, "MIGRATE_REQ", str(q))
        check(t == "ERROR" and "is not RUNNING (it is QUEUED)" in b, "queued job -> %r" % b)
        w = worker("cores=1 ram=1000")
        w.recv()
        w.send("JOB_DONE", "id=%d state=COMPLETED exit=0 sig=0\n" % q); time.sleep(0.3)
        t, b = ask(c, "MIGRATE_REQ", str(q))
        check(t == "ERROR" and "is not RUNNING (it is COMPLETED)" in b, "completed job -> %r" % b)
        t, b = ask(c, "MIGRATE_REQ", "abc")
        check(t == "ERROR" and b.startswith("Usage: migrate"), "bad id -> usage")
    finally:
        s.stop()

def migrate_no_checkpoint_same_worker():
    print("Migrate: with no other worker it may come back to the same one; no checkpoint means restart")
    s = d3.Sched("FIFO")
    try:
        c = client("legz")
        w = worker("cores=1 ram=1000")
        j = submit(c, SPEC); w.recv()
        t, b = ask(c, "MIGRATE_REQ", str(j))
        check("restart from the beginning" in b, "reply says it restarts -> %r" % b)
        w.recv()
        w.send("JOB_DONE", "id=%d state=FAILED exit=0 sig=9\nMigrated to another worker" % j)
        check(event(c, "has no checkpoint, so it restarts from the beginning"), "event says it restarts")
        t, b = w.recv()
        check(t == "ASSIGN_JOB" and assigned_id(b) == j, "only worker qualifies, so it runs there again")
    finally:
        s.stop()

def migrate_finished_first():
    print("Migrate: a job that completes before the SIGTERM lands stays COMPLETED")
    s = d3.Sched("FIFO")
    try:
        c = client("legz")
        w = worker("cores=1 ram=1000")
        j = submit(c, SPEC); w.recv()
        ask(c, "MIGRATE_REQ", str(j)); w.recv()
        w.send("JOB_DONE", "id=%d state=COMPLETED exit=0 sig=0\n" % j)
        check(event(c, "Job %d COMPLETED" % j) and "Status: COMPLETED" in status(c, j), "job is COMPLETED, not re-queued")
        check(quiet(w, 1.2), "and is not started again")
    finally:
        s.stop()

def resume_after_dead_worker():
    print("Dead worker: the job resumes from its last checkpoint on the next worker")
    s = d3.Sched("FIFO")
    try:
        c = client("mdot")
        w1 = worker("cores=1 ram=1000")
        j = submit(c, SPEC); w1.recv()
        ckpt(w1, j, 1, b"7\n"); time.sleep(0.2)
        w1.close()
        check(event(c, "resumes from checkpoint #1", base.DEAD_WAIT), "LOST event says it resumes from checkpoint #1")
        w2 = worker("cores=1 ram=1000")
        (t1, b1), (t2, b2) = next_frames(w2, 2)
        check(t1 == "CHECKPOINT" and b1 == "%d 1\n7\n" % j and t2 == "ASSIGN_JOB", "checkpoint, then ASSIGN_JOB")
        ckpt(w2, j, 1, b"8\n"); time.sleep(0.2)
        check("Checkpoint: #2," in status(c, j), "numbering carries on across workers (#2 after #1)")
    finally:
        s.stop()

def resume_after_preemption():
    print("Preemption: the victim resumes from its checkpoint")
    s = d3.Sched("FIFO")
    try:
        c = client("mdot")
        w = worker("cores=1 ram=1000")
        v = submit(c, "cores=1 ram=100 time=60 prio=3 preemptible=1"); w.recv()
        ckpt(w, v, 1, b"4\n"); time.sleep(0.2)
        p = submit(c, "cores=1 ram=100 time=60 prio=1")
        t, b = w.recv()
        check(t == "CANCEL_JOB" and b.startswith(str(v)), "victim %d is killed" % v)
        ckpt(w, v, 2, b"5\n")                                   # last periodic one before the kill
        w.send("JOB_DONE", "id=%d state=FAILED exit=0 sig=9\npreempted" % v)
        check(event(c, "re-queued (no attempt used); it resumes from checkpoint #2"), "victim event names checkpoint #2")
        t, b = w.recv()
        check(t == "ASSIGN_JOB" and assigned_id(b) == p, "priority-1 job %d starts (it has no checkpoint frame)" % p)
        w.send("JOB_DONE", "id=%d state=COMPLETED exit=0 sig=0\n" % p)
        (t1, b1), (t2, b2) = next_frames(w, 2)
        check(t1 == "CHECKPOINT" and b1 == "%d 2\n5\n" % v and t2 == "ASSIGN_JOB" and assigned_id(b2) == v,
              "victim restarts with checkpoint #2 sent first")
    finally:
        s.stop()

def stale_checkpoints():
    print("Checkpoints from a worker the job is not on are ignored")
    s = d3.Sched("FIFO")
    try:
        c = client("kg")
        w1 = worker("cores=1 ram=1000")
        w2 = worker("cores=1 ram=1000")
        j = submit(c, SPEC)
        t, b = w1.recv()
        ckpt(w2, j, 1, b"99\n"); ckpt(w1, 999, 1, b"1\n"); time.sleep(0.2)
        check("Checkpoint" not in status(c, j), "a checkpoint from the wrong worker is not kept")
        check("Ignoring stale CHECKPOINT for Job %d from Worker %d" % (j, w2.id) in s.text(), "and is logged")
    finally:
        s.stop()

def main():
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    for f in (migrate_flow, migrate_errors, migrate_no_checkpoint_same_worker, migrate_finished_first,
              resume_after_dead_worker, resume_after_preemption, stale_checkpoints):
        try:
            f()
        except Exception as ex:
            check(False, "%s crashed: %r" % (f.__name__, ex))
    print("\n%s" % ("ALL PASSED" if base.failures == 0 else "%d FAILED" % base.failures))
    sys.exit(1 if base.failures else 0)

if __name__ == "__main__":
    main()
