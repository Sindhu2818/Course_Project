#!/usr/bin/env python3
"""Rescue of jobs from dead workers (Day 6, §4C). Run from the repo root after `make`:

    python3 tests/sched_day6.py
"""
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sched_day2 as base
from sched_day2 import check
import sched_day3 as d3
from sched_day3 import client, worker, submit, assigned, status

def retry_chain():
    print("Rescue: LOST -> QUEUED twice, then FAILED_PERMANENT on the third loss")
    s = d3.Sched("FIFO")
    try:
        c = client("lordz")
        j = None
        for n in (1, 2, 3):
            w = worker("cores=1 ram=1000")
            if j is None:
                j = submit(c, "cores=1 ram=100 time=60 prio=2")
            check(assigned(w) == j, "attempt %d: job %d assigned to Worker %d" % (n, j, w.id))
            ev = c.recv()[1]
            check("RUNNING on Worker %d" % w.id in ev and (n == 1 or "attempt %d" % n in ev), "event: %s" % ev)
            w.close()
            warn = c.recv()[1]
            check(warn == "WARNING: Worker %d SUSPECTED (connection lost)." % w.id, "event: %s" % warn)
            warn = base.recv_slow(c)[1]
            check(warn == "WARNING: Worker %d DEAD." % w.id, "event: %s" % warn)
            ev = c.recv()[1]
            if n < 3:
                check("LOST" in ev and "re-queued" in ev, "event: %s" % ev)
                check("Status: QUEUED" in status(c, j), "job is QUEUED again")
            else:
                check("FAILED_PERMANENT" in ev, "event: %s" % ev)
                check("Status: FAILED_PERMANENT" in status(c, j), "status shows FAILED_PERMANENT")
        log = s.text()
        check("Job %d RUNNING -> LOST" % j in log and "Job %d LOST -> QUEUED" % j in log
              and "Job %d LOST -> FAILED_PERMANENT" % j in log, "every transition is logged")
    finally:
        s.stop()

def timeout_rescue():
    print("Rescue after a heartbeat timeout, onto a second worker")
    s = d3.Sched("FIFO")
    try:
        c = client("lordz")
        w1 = worker("cores=1 ram=1000")
        j = submit(c, "cores=1 ram=100 time=60 prio=2")
        assigned(w1); c.recv()
        w2 = worker("cores=1 ram=1000")
        end = time.time() + 9
        while time.time() < end:                 # w1 stays silent, w2 keeps beating
            w2.send("HEARTBEAT", "cpu=0 jobs=0"); time.sleep(1)
            if not d3.quiet(w2, 0.01): break
        check(assigned(w2) == j, "job moves to Worker %d after Worker %d is declared DEAD" % (w2.id, w1.id))
        check("Worker %d -> DEAD (3 heartbeats missed)" % w1.id in s.text(), "timeout logged")
    finally:
        s.stop()

def bypass_cap():
    print("Re-queued jobs bypass the 1024-job cap")
    s = d3.Sched("FIFO")
    try:
        c = client("lordz")
        w = worker("cores=1 ram=1000")
        j = submit(c, "cores=1 ram=100 time=60 prio=2"); assigned(w); c.recv()
        for _ in range(1024):
            submit(c, "cores=1 ram=100 time=60 prio=2")
        check(c.ask("SUBMIT", "cores=1 ram=100 time=60 prio=2\nls") == ("SUBMIT_REJECT", "QUEUE_FULL"), "queue is full")
        w.close()
        check(c.recv()[1] == "WARNING: Worker %d SUSPECTED (connection lost)." % w.id, "owner is warned the worker is SUSPECTED")
        check(base.recv_slow(c)[1] == "WARNING: Worker %d DEAD." % w.id, "then that it is DEAD")
        check("re-queued" in c.recv()[1], "owner is told the job was re-queued")
        check("Status: QUEUED" in status(c, j), "the rescued job is QUEUED although the queue was full")
    finally:
        s.stop()

def main():
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    for f in (retry_chain, timeout_rescue, bypass_cap):
        try: f()
        except Exception as ex: base.check(False, "%s crashed: %r" % (f.__name__, ex))
    print("\n%s" % ("ALL PASSED" if base.failures == 0 else "%d FAILED" % base.failures))
    sys.exit(1 if base.failures else 0)

if __name__ == "__main__":
    main()
