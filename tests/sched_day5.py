#!/usr/bin/env python3
"""Heartbeat liveness checks (Day 5, §4C). Run from the repo root after `make`:

    python3 tests/sched_day5.py        # takes about 20 s
"""
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sched_day2 as base
from sched_day2 import Peer, check
import sched_day3 as d3

def register():
    w = Peer(); t, wid = w.ask("REGISTER_WORKER", "cores=4 ram=4096 gpu=0"); assert t == "REGISTER_OK"
    w.send("HEARTBEAT", "cpu=0 jobs=0"); w.id = int(wid); return w

def nodes(c):
    t, b = c.ask("NODES_REQ"); assert t == "NODES_RESP"; return b

def state_of(c, wid):
    for line in nodes(c).splitlines():
        if str(wid) in line.split():
            for st in ("ALIVE", "SUSPECTED", "DEAD", "DRAINING"):
                if st in line: return st
    return None

def beat_until(w, c, want, limit, every=2.0):
    """Send heartbeats every `every` s (0 = none) until `want` is the state or `limit` s pass."""
    t0 = time.time(); last = 0
    while time.time() - t0 < limit:
        if every and time.time() - last >= every:
            w.send("HEARTBEAT", "cpu=0 jobs=0"); last = time.time()
        if state_of(c, w.id) == want: return time.time() - t0
        time.sleep(0.2)
    return None

def silent_worker():
    s = d3.Sched("PRIORITY")
    try:
        c = d3.client("lordz"); w = register()
        check(state_of(c, w.id) == "ALIVE", "fresh worker is ALIVE")
        t = beat_until(w, c, "SUSPECTED", 5, every=0)
        check(t is not None and 2 < t < 4, "silent worker SUSPECTED after about 2 s (%s)" % t)
        t = beat_until(w, c, "DEAD", 8, every=0)
        check(t is not None and t < 6, "then DEAD about 6 s after its last heartbeat (+%s s)" % t)
        w.send("HEARTBEAT", "cpu=0 jobs=0")
    finally:
        s.stop()

def recovery_and_steady():
    s = d3.Sched("PRIORITY")
    try:
        c = d3.client("lordz"); w = register()
        t = beat_until(w, c, "SUSPECTED", 5, every=0)
        check(t is not None, "worker goes SUSPECTED")
        w.send("HEARTBEAT", "cpu=0 jobs=0"); time.sleep(0.3)
        check(state_of(c, w.id) == "ALIVE", "SUSPECTED -> ALIVE when a heartbeat arrives")
        check(beat_until(w, c, "SUSPECTED", 8, every=2.0) is None, "worker beating every 2 s never leaves ALIVE")
        check("Worker %d SUSPECTED -> ALIVE" % w.id in s.text(), "recovery is logged")
    finally:
        s.stop()

def suspected_not_chosen():
    s = d3.Sched("PRIORITY")
    try:
        c = d3.client("lordz"); w = register()
        beat_until(w, c, "SUSPECTED", 5, every=0)
        d3.submit(c, "cores=1 ram=64 gpu=0 time=5 prio=2")
        time.sleep(1.2)
        check("ASSIGN_JOB" not in s.text() and "Status: QUEUED" in c.ask("STATUS_REQ", "1")[1],
              "a SUSPECTED worker gets no job")
    finally:
        s.stop()

def dropped_connection():
    s = d3.Sched("PRIORITY")
    try:
        c = d3.client("lordz"); w = register()
        t0 = time.time(); w.close(); time.sleep(0.5)
        check(state_of(c, w.id) == "SUSPECTED", "dropped TCP connection -> SUSPECTED at once")
        check("Worker %d -> SUSPECTED (connection lost)" % w.id in s.text(), "reason logged")
        while state_of(c, w.id) != "DEAD" and time.time() - t0 < 9: time.sleep(0.2)
        dt = time.time() - t0
        check(state_of(c, w.id) == "DEAD" and 5 <= dt <= 8, "then DEAD when its heartbeats time out (%.1f s)" % dt)
    finally:
        s.stop()

def main():
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    for f in (silent_worker, recovery_and_steady, suspected_not_chosen, dropped_connection):
        try: f()
        except Exception as ex: check(False, "%s crashed: %r" % (f.__name__, ex))
    print("\n%s" % ("ALL PASSED" if base.failures == 0 else "%d FAILED" % base.failures))
    sys.exit(1 if base.failures else 0)

if __name__ == "__main__":
    main()
