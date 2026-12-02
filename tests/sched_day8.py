#!/usr/bin/env python3
"""Day 7 + Day 8 scheduler checks: draining workers, worker reconnect (§4C, §9) and
preemption by priority-1 jobs (§10). Run from the repo root after `make`:

    python3 tests/sched_day8.py
"""
import hashlib, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sched_day2 as base
from sched_day2 import check
import sched_day3 as d3
from sched_day3 import client, worker, assigned, quiet, done

def ask(c, t, p=""):
    """Request/reply that skips pushed EVENT frames (remembered in c.events)."""
    c.events = getattr(c, "events", [])
    c.send(t, p)
    while True:
        r = c.recv()
        if r[0] != "EVENT": return r
        c.events.append(r[1])

def submit(c, spec, cmd="ls"):
    t, b = ask(c, "SUBMIT", spec + "\n" + cmd); assert t == "SUBMIT_OK", (t, b); return int(b)

def status(c, jid): return ask(c, "STATUS_REQ", str(jid))[1]

def nodes_state(c, wid):
    rows = ask(c, "NODES_REQ")[1].splitlines()
    return next(l for l in rows if l.startswith(str(wid))).split()[1]

def event(c, text, limit=3):
    """Wait for an EVENT containing text."""
    c.events = getattr(c, "events", [])
    end = time.time() + limit
    while True:
        for i, e in enumerate(c.events):
            if text in e: del c.events[i]; return True
        if time.time() > end: return False
        if not quiet(c, 0.1):
            t, b = c.recv()
            if t == "EVENT": c.events.append(b)

def drain_excluded():
    print("Drain: DRAINING worker gets no new jobs, a drained exit is not rescued")
    s = d3.Sched("FIFO")
    try:
        c = client("lordz")
        w1 = worker("cores=2 ram=1000")
        j1 = submit(c, "cores=1 ram=100 time=60 prio=2"); assigned(w1)
        w1.send("DRAIN"); time.sleep(0.4)
        check(nodes_state(c, w1.id) == "DRAINING", "nodes shows DRAINING")
        j2 = submit(c, "cores=1 ram=100 time=60 prio=2")
        time.sleep(1.2)
        check(quiet(w1, 0.1) and "Status: QUEUED" in status(c, j2), "job 2 is not sent to the draining worker")
        w2 = worker("cores=1 ram=1000")
        check(assigned(w2) == j2, "job 2 goes to the ALIVE worker instead")
        done(w1, j1)
        check(event(c, "Job %d COMPLETED" % j1), "job 1 still finishes on the draining worker")
        w1.close(); time.sleep(0.5)
        check("Worker %d -> DEAD (drained and exited)" % w1.id in s.text(), "drained exit logged as such")
        check("Job %d RUNNING -> LOST" % j1 not in s.text() and "Status: COMPLETED" in status(c, j1),
              "nothing rescued, job 1 stays COMPLETED")
    finally:
        s.stop()

def drain_then_die():
    print("Drain: a draining worker that dies with a job running is rescued")
    s = d3.Sched("FIFO")
    try:
        c = client("lordz")
        w1 = worker("cores=1 ram=1000")
        j = submit(c, "cores=1 ram=100 time=60 prio=2"); assigned(w1)
        w1.send("DRAIN"); time.sleep(0.3)
        w1.close()
        check(event(c, "re-queued", base.DEAD_WAIT), "job is re-queued after the heartbeat timeout")
        w2 = worker("cores=1 ram=1000")
        check(assigned(w2) == j, "job runs again on Worker %d" % w2.id)
    finally:
        s.stop()

def reconnect():
    print("Reconnect: the worker gets a new ID and its old job is rescued onto it")
    s = d3.Sched("FIFO")
    try:
        c = client("lordz")
        w1 = worker("cores=1 ram=1000")
        j = submit(c, "cores=1 ram=100 time=60 prio=2"); assigned(w1)
        w1.close(); time.sleep(0.4)
        w2 = worker("cores=1 ram=1000")
        check(w2.id == w1.id + 1, "new registration gets ID %d" % w2.id)
        end = time.time() + base.DEAD_WAIT       # old ID SUSPECTED, then DEAD and rescued; w2 keeps beating
        while time.time() < end and quiet(w2, 1.0): w2.send("HEARTBEAT", "cpu=0 jobs=0")
        check(assigned(w2) == j, "old job runs on the new ID once the old one is DEAD")
        check("Assigned to: Worker %d" % w2.id in status(c, j) and "Attempts: 2 / 3" in status(c, j),
              "status shows the new worker and attempt 2")
        check(nodes_state(c, w1.id) == "DEAD", "old ID stays DEAD")
    finally:
        s.stop()

def victims_of(p, w):
    t, b = w.recv(); assert t == "CANCEL_JOB", t
    return int(b.split()[0])

def preempt_order():
    print("Preempt: lowest priority first, newest first, only as many as needed")
    s = d3.Sched("FIFO")
    try:
        c = client("lordz")
        w = worker("cores=4 ram=4000")
        spec = "cores=1 ram=100 time=60 prio=%d preemptible=1"
        a = submit(c, spec % 2); assigned(w)      # old prio 2
        b = submit(c, spec % 3); assigned(w)      # prio 3, older
        d = submit(c, spec % 3); assigned(w)      # prio 3, newest
        e = submit(c, "cores=1 ram=100 time=60 prio=3"); assigned(w)   # not preemptible
        p = submit(c, "cores=2 ram=100 time=60 prio=1")
        check(victims_of(p, w) == d, "newest prio-3 job %d is killed first" % d)
        check(victims_of(p, w) == b, "then the older prio-3 job %d" % b)
        check(quiet(w, 0.5), "prio-2 job %d and the non-preemptible job %d survive" % (a, e))
        w.send("JOB_DONE", "id=%d state=FAILED exit=0 sig=9\npreempted" % d)
        time.sleep(0.4)
        check(quiet(w, 0.2), "priority-1 job waits until every victim is gone")
        w.send("JOB_DONE", "id=%d state=FAILED exit=0 sig=9\npreempted" % b)
        check(assigned(w) == p, "priority-1 job %d starts" % p)
        st = status(c, d)
        check("Status: QUEUED" in st and "Attempts" not in st, "victim is QUEUED with no attempt used")
        time.sleep(1.3)
        check(quiet(w, 0.2) and "Status: QUEUED" in status(c, b), "victims are held while the room is taken")
    finally:
        s.stop()

def preempt_hold():
    print("Preempt: freed room is reserved; victim waits for the priority-1 job")
    s = d3.Sched("PRIORITY")
    try:
        c = client("lordz")
        w = worker("cores=2 ram=1000")
        v = submit(c, "cores=2 ram=100 time=60 prio=3 preemptible=1"); assigned(w)
        p = submit(c, "cores=2 ram=100 time=60 prio=1")
        check(victims_of(p, w) == v, "victim %d is cancelled" % v)
        other = submit(c, "cores=1 ram=100 time=60 prio=2")
        w.send("JOB_DONE", "id=%d state=FAILED exit=0 sig=9\npreempted" % v)
        check(assigned(w) == p, "priority-1 job %d gets the room before job %d" % (p, other))
        check(quiet(w, 1.3), "neither the victim nor job %d starts while the worker is full" % other)
        check("preempts Job %d" % v in s.text(), "decision logged")
    finally:
        s.stop()

def preempt_not_possible():
    print("Preempt: never kills equal-priority or non-preemptible jobs")
    s = d3.Sched("PRIORITY")
    try:
        c = client("lordz")
        w = worker("cores=1 ram=1000")
        submit(c, "cores=1 ram=100 time=60 prio=1 preemptible=1"); assigned(w)
        submit(c, "cores=1 ram=100 time=60 prio=1")
        check(quiet(w, 1.3), "a priority-1 job does not preempt an equal-priority job")
    finally:
        s.stop()
    s = d3.Sched("PRIORITY")
    try:
        c = client("lordz")
        w = worker("cores=1 ram=1000")
        submit(c, "cores=1 ram=100 time=60 prio=3"); assigned(w)
        submit(c, "cores=1 ram=100 time=60 prio=1")
        check(quiet(w, 1.3), "a non-preemptible job is never killed")
        c2 = client("other")
        check(ask(c2, "SUBMIT", "cores=1 ram=100 time=60 prio=2 preemptible=2\nls")[0] == "SUBMIT_REJECT", "preemptible=2 rejected")
    finally:
        s.stop()

def raw_assign(w):
    t, b = w.recv(); assert t == "ASSIGN_JOB", t
    return b.split("\n", 1)[0], len(b.encode("latin-1", "replace"))

def cache_scheduler():
    print("Cache: hash by content, skip the transfer when the worker has it, resend on a miss")
    s = d3.Sched("FIFO")
    try:
        prog = "tests/progs/hello"
        h = hashlib.sha256(open(prog, "rb").read()).hexdigest()
        c = client("lordz")
        w = worker("cores=2 ram=1000")
        j1 = submit(c, "cores=1 ram=100 time=60 prio=2", prog)
        hdr, n1 = raw_assign(w)
        check("cached=0" in hdr and "hash=" + h in hdr and n1 > 1000, "first job: SHA-256 hash, cached=0, file sent")
        w.send("CACHE_HAVE", h); time.sleep(0.3)
        check("Worker %d has 1 cached binary" % w.id in s.text(), "scheduler records the worker's hash")
        j2 = submit(c, "cores=1 ram=100 time=60 prio=2", prog)
        hdr, n2 = raw_assign(w)
        check("cached=1" in hdr and "hash=" + h in hdr and n2 < 400, "second job: cached=1 and no file bytes")
        check("already has" in s.text(), "'already has it' is logged")
        done(w, j1); done(w, j2)
        w.send("CACHE_MISS", "%d %s" % (j2, h))   # job 2 pretends to still be running
        j3 = submit(c, "cores=1 ram=100 time=60 prio=2", prog)
        hdr, n3 = raw_assign(w)
        w.send("CACHE_MISS", "%d %s" % (j3, h))
        hdr, n4 = raw_assign(w)
        check("cached=0" in hdr and n4 > 1000, "after CACHE_MISS the full file is sent again")
        st = status(c, j3)
        check("Status: RUNNING" in st and "Attempts" not in st, "job stays RUNNING, no attempt used")
        check("Worker %d lost cached" % w.id in s.text(), "miss logged")
        w.send("CACHE_HAVE", "")
        j4 = submit(c, "cores=1 ram=100 time=60 prio=2", "ls")
        hdr, _ = raw_assign(w)
        check("path_cmd=1" in hdr and "hash=-" in hdr, "PATH commands carry no hash")
    finally:
        s.stop()

def fair_share():
    print("Fair share: a user over 50% of the cores is skipped while another user waits")
    s = d3.Sched("PRIORITY")
    try:
        a = client("alice"); b = client("bob")
        w = worker("cores=4 ram=4000")
        a1 = submit(a, "cores=3 ram=100 time=60 prio=2"); assigned(w)
        a2 = submit(a, "cores=1 ram=100 time=60 prio=2")
        check(assigned(w) == a2, "alone, alice may exceed 50%% (job %d starts)" % a2)
        done(w, a2)
        b1 = submit(b, "cores=2 ram=100 time=60 prio=2")       # does not fit: 1 core free
        a3 = submit(a, "cores=1 ram=100 time=60 prio=2")
        a4 = submit(a, "cores=1 ram=100 time=60 prio=2")
        time.sleep(1.3)
        check(quiet(w, 0.1), "alice's jobs %d, %d wait although a core is free" % (a3, a4))
        log = s.text()
        check("Job %d skipped: user alice holds 3 of 4 cores (over 50%%) and user bob is waiting" % a3 in log,
              "skip is logged")
        check("Job %d skipped" % a4 not in log, "one line per user pair per pass, not per job")
        done(w, a1)
        check(assigned(w) == b1, "bob's job starts first once alice's big job ends")
        check(assigned(w) == a3, "then alice is under the limit again (job %d)" % a3)
    finally:
        s.stop()

def cache_tiebreak():
    print("Tiebreak: idle > cached > CPU > jobs")
    s = d3.Sched("FIFO")
    try:
        prog = "tests/progs/hello"
        h = hashlib.sha256(open(prog, "rb").read()).hexdigest()
        c = client("lordz")
        w1 = worker("cores=4 ram=1000", cpu=5)
        w2 = worker("cores=4 ram=1000", cpu=60)
        w2.send("CACHE_HAVE", h); time.sleep(0.3)
        j1 = submit(c, "cores=1 ram=100 time=60 prio=2", prog)
        check(assigned(w2) == j1, "both idle: the busier-CPU worker that has the binary wins")
        check("chosen over %d: binary cached vs not cached" % w1.id in s.text(), "reason logged")
        j2 = submit(c, "cores=1 ram=100 time=60 prio=2", prog)
        check(assigned(w1) == j2, "idle beats cached: Worker %d now runs a job, so the idle one gets job 2" % w2.id)
        j3 = submit(c, "cores=1 ram=100 time=60 prio=2", "ls")
        t = assigned(w1) if not quiet(w1, 0.5) else assigned(w2)
        check(t == j3, "no hash (PATH command): falls through to CPU/jobs")
    finally:
        s.stop()

def main():
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    for f in (drain_excluded, drain_then_die, reconnect, preempt_order, preempt_hold, preempt_not_possible, cache_scheduler, fair_share, cache_tiebreak):
        try: f()
        except Exception as ex: base.check(False, "%s crashed: %r" % (f.__name__, ex))
    print("\n%s" % ("ALL PASSED" if base.failures == 0 else "%d FAILED" % base.failures))
    sys.exit(1 if base.failures else 0)

if __name__ == "__main__":
    main()
