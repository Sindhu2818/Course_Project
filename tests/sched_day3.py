#!/usr/bin/env python3
"""Checks for the scheduling pass (Day 3, §4B) and the Day 4 queue/latency checks.

Each scenario starts its own ./scheduler and drives it with raw-frame fake
workers and clients (helpers from sched_day2.py). Run from the repo root
after `make` (takes about 30 s because of the aging scenario):

    python3 tests/sched_day3.py
"""
import os, select, subprocess, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sched_day2 as base
from sched_day2 import Peer, frame, check

PORT, DPORT = 18660, 18661

class Sched:
    def __init__(self, algo):
        self.log = open("/tmp/sched_day3_%d_%s.log" % (os.getpid(), algo), "w+")
        base.PORT = PORT
        self.p = subprocess.Popen(["./scheduler", str(PORT), algo, "-discovery-port", str(DPORT)],
                                  stdout=self.log, stderr=subprocess.STDOUT)
        time.sleep(0.4)
    def text(self):
        self.log.seek(0); return self.log.read()
    def stop(self):
        self.p.terminate(); self.p.wait(3)

def worker(spec, cpu=0):
    w = Peer(); t, wid = w.ask("REGISTER_WORKER", spec); assert t == "REGISTER_OK"
    w.send("HEARTBEAT", "cpu=%d jobs=0" % cpu)
    w.id = int(wid)
    return w

def client(name):
    c = Peer(); assert c.ask("HELLO_CLIENT", name)[0] == "HELLO_OK"; return c

def submit(c, spec, cmd="ls"):
    t, b = c.ask("SUBMIT", spec + "\n" + cmd); assert t == "SUBMIT_OK", (t, b); return int(b)

def quiet(p, secs=0.3):
    return not select.select([p.s], [], [], secs)[0]

def assigned(w):
    t, b = w.recv(); assert t == "ASSIGN_JOB", t
    return int(b.split()[0][3:])

def status(c, jid):
    return c.ask("STATUS_REQ", str(jid))[1]

def nodes_row(c, wid):
    return next(l for l in c.ask("NODES_REQ")[1].splitlines() if l.startswith(str(wid)))

def done(w, jid):
    w.send("JOB_DONE", "id=%d state=COMPLETED exit=0 sig=0\n" % jid)

# ---------------------------------------------------------------- scenarios

def fifo():
    print("FIFO: strict submission order, the head blocks smaller jobs")
    s = Sched("FIFO")
    try:
        c = client("lordz")
        w1 = worker("cores=2 ram=1000")
        j1 = submit(c, "cores=2 ram=500 time=5 prio=3")
        check(c.recv() == ("EVENT", "Job 1 RUNNING on Worker 1001.") and assigned(w1) == j1, "job 1 runs on 1001")
        j2 = submit(c, "cores=2 ram=500 time=5 prio=3")
        w2 = worker("cores=1 ram=1000")          # job 3 fits here, job 2 does not
        j3 = submit(c, "cores=1 ram=100 time=5 prio=1")
        time.sleep(1.3)                          # at least one 1 s tick
        check(quiet(c) and quiet(w2), "no job starts while the 2-core head job has no room")
        check("Status: QUEUED" in status(c, j3), "1-core job 3 waits behind job 2 though worker 1002 is free")
        check("Job 2 waiting: no ALIVE worker with 2 free cores" in s.text(), "the blocked head is logged once")
        done(w1, j1)
        check(c.recv() == ("EVENT", "Job 1 COMPLETED successfully."), "job 1 completes")
        check(c.recv() == ("EVENT", "Job 2 RUNNING on Worker 1001.") and assigned(w1) == j2,
              "job 2 starts on the freed worker")
        check(c.recv() == ("EVENT", "Job 3 RUNNING on Worker 1002.") and assigned(w2) == j3,
              "job 3 starts in the same pass once the head moved")
        check(s.text().count("Job 2 waiting") == 1, "the 1 s tick did not repeat the waiting line")
    finally:
        s.stop()

def priority():
    print("PRIORITY: effective priority, then older; no-match moves on")
    s = Sched("PRIORITY")
    try:
        c = client("lordz")
        w = worker("cores=1 ram=1000 gpu=0")
        blocker = submit(c, "cores=1 ram=100 time=5 prio=3")
        c.recv(); assigned(w)
        a = submit(c, "cores=1 ram=100 time=5 prio=3")
        b = submit(c, "cores=1 ram=100 time=5 prio=2")
        big = submit(c, "cores=1 ram=100 time=5 prio=1 gpu=1")   # no worker has a GPU
        d = submit(c, "cores=1 ram=100 time=5 prio=1")
        e = submit(c, "cores=1 ram=100 time=5 prio=2")
        order = []
        prev = blocker
        for _ in range(4):
            done(w, prev)
            c.recv()                              # COMPLETED
            prev = assigned(w); c.recv()          # RUNNING
            order.append(prev)
        check(order == [d, b, e, a], "start order %s = prio 1, prio 2 (older first), prio 2, prio 3" % order)
        check("Status: QUEUED" in status(c, big), "GPU job that fits nowhere is skipped, not blocking")
        check("Job %d waiting: no ALIVE worker with 1 free cores, 100MB RAM, 1 GPU" % big in s.text(),
              "skipped job is logged")
        r = nodes_row(c, w.id)
        check("0 / 1" in r and "900 / 1000" in r and r.split()[-1] == "1", "accounting: 1 core and 100MB in use")
    finally:
        s.stop()

def nap(w, secs):
    """Sleep while heartbeating, so the fake worker isn't declared DEAD (§4C)."""
    end = time.time() + secs
    while time.time() < end:
        w.send("HEARTBEAT", "cpu=0 jobs=1"); time.sleep(min(1.0, max(0, end - time.time())))

def aging():
    print("PRIORITY aging: +1 per 10 s queued, floor 1 (about 21 s)")
    s = Sched("PRIORITY")
    try:
        c = client("lordz")
        w = worker("cores=1 ram=1000")
        blocker = submit(c, "cores=1 ram=100 time=5 prio=1")
        c.recv(); assigned(w)
        old = submit(c, "cores=1 ram=100 time=5 prio=3")
        t0 = time.time()
        nap(w, 10.3)
        check("priority 3 (effective 2)" in status(c, old), "prio 3 job is effective 2 after 10 s")
        nap(w, max(0, 20.4 - (time.time() - t0)))
        check("priority 3 (effective 1)" in status(c, old), "and effective 1 after 20 s")
        log = s.text()
        check("Job %d aged: priority 3 -> 2" % old in log and "Job %d aged: priority 2 -> 1" % old in log
              and log.count("Job %d aged:" % old) == 2, "scheduler logs each aging step once")
        new = submit(c, "cores=1 ram=100 time=5 prio=1")
        done(w, blocker); c.recv()
        check(assigned(w) == old, "aged prio 3 job beats a newer prio 1 job (tie -> older first)")
        c.recv(); done(w, old); c.recv()
        check(assigned(w) == new, "then the prio 1 job runs")
    finally:
        s.stop()

def choose():
    print("Choose: idle over busy, then lower CPU, then fewer jobs")
    s = Sched("FIFO")
    try:
        c = client("lordz")
        busy = worker("cores=4 ram=4000", cpu=70)
        calm = worker("cores=4 ram=4000", cpu=10)
        time.sleep(0.2)
        j1 = submit(c, "cores=1 ram=100 time=5 prio=1"); c.recv()
        check(assigned(calm) == j1, "both idle: the lower-CPU worker gets the job")
        check("Job %d -> Worker 1002 (chosen over 1001: CPU 10%% vs 70%%)" % j1 in s.text(),
              "decision logged in the §4D format")
        j2 = submit(c, "cores=1 ram=100 time=5 prio=1"); c.recv()
        check(assigned(busy) == j2, "an idle worker beats a busy one even at higher CPU")
        check("Job %d -> Worker 1001 (chosen over 1002: idle vs 1 running job)" % j2 in s.text(),
              "idle rule logged")
        busy.send("HEARTBEAT", "cpu=10 jobs=1"); time.sleep(0.2)
        j3 = submit(c, "cores=1 ram=100 time=5 prio=1"); c.recv()
        check(assigned(busy) == j3, "equal CPU and jobs: lower worker ID wins")
        j4 = submit(c, "cores=1 ram=100 time=5 prio=1"); c.recv()
        check(assigned(calm) == j4, "equal CPU: fewer running jobs wins")
        check("Job %d -> Worker 1002 (chosen over 1001: CPU 10%% vs 10%%, 1 vs 2 running jobs)" % j4 in s.text(),
              "fewer-jobs rule logged")
        r1, r2 = nodes_row(c, 1001), nodes_row(c, 1002)
        check("2 / 4" in r1 and "3800 / 4000" in r1 and "2 / 4" in r2 and "3800 / 4000" in r2, "free cores and RAM tracked per worker")
        done(calm, j1); c.recv(); time.sleep(0.2)
        check("3 / 4" in nodes_row(c, 1002), "finished job returns its core")
    finally:
        s.stop()

def full_queue_latency():
    print("Day 4: 1025 submits, QUEUE_FULL, nothing vanishes, replies never wait on a pass")
    for algo in ("FIFO", "PRIORITY"):
        s = Sched(algo)
        try:
            ws = [worker("cores=1 ram=100") for _ in range(20)]       # nothing fits on them
            q = client("filler")
            q.s.sendall(b"".join(frame("SUBMIT", "cores=8 ram=1 time=1 prio=%d\nls" % (i % 3 + 1))
                                 for i in range(1025)))
            r = [q.recv() for _ in range(1025)]
            check([t for t, _ in r[:1024]] == ["SUBMIT_OK"] * 1024 and r[1024] == ("SUBMIT_REJECT", "QUEUE_FULL"),
                  "%s: 1024 accepted, job 1025 gets QUEUE_FULL" % algo)
            c = client("lordz")
            for w in ws: w.s.sendall(frame("HEARTBEAT", "cpu=5 jobs=0") * 20)   # 400 heartbeats = 400 passes wanted
            worst = 0
            for i in range(100):
                t0 = time.time()
                ok = c.ask("STATUS_REQ", str(1 + i * 10))[0] == "STATUS_RESP" and c.ask("NODES_REQ")[0] == "NODES_RESP"
                worst = max(worst, time.time() - t0)
                if not ok: break
            check(ok and worst < 0.05, "%s: worst status+nodes round trip %.1f ms under a heartbeat flood"
                  % (algo, worst * 1000))
            q.s.sendall(b"".join(frame("STATUS_REQ", str(i)) for i in range(1, 1025)))
            check(all("Status: QUEUED" in q.recv()[1] for _ in range(1024)), "%s: all 1024 jobs still QUEUED" % algo)
            check("QUEUE_FULL" in s.text(), "%s: the rejection is logged" % algo)
        finally:
            s.stop()

def main():
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    only = sys.argv[1:]
    for f in (fifo, priority, choose, full_queue_latency, aging):
        if not only or f.__name__ in only:
            try:
                f()
            except Exception as ex:          # a hung recv etc. counts as a failure, keep going
                check(False, "%s crashed: %r" % (f.__name__, ex))
    print("\n%s" % ("ALL PASSED" if base.failures == 0 else "%d FAILED" % base.failures))
    sys.exit(1 if base.failures else 0)

if __name__ == "__main__":
    main()
