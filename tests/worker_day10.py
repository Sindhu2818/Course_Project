#!/usr/bin/env python3
"""Worker-side Day 10 checks: checkpoint directory, restore before exec, migrate kill (§14).
A Python fake scheduler drives one real ./worker. Run from the repo root after
`make progs worker` (about 25 s, mostly UDP discovery fallback):

    python3 tests/worker_day10.py        # add sudo to also check the chown to nobody
"""
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from sched_day2 import check
import sched_day2 as base
import worker_day6 as w6

CK = "tests/progs/checkpoint_counter"

def assign(c, jid, path, arg="", secs=30):
    data = open(path, "rb").read()
    hdr = "id=%d cores=1 ram=256 gpu=0 time=%d path_cmd=0 cached=0 hash=- cmd=%s\n" % (jid, secs, os.path.basename(path))
    c.send("ASSIGN_JOB", hdr.encode() + data)

def output(c, jid, until_text, limit=8):
    """Collect JOB_OUTPUT text for a job until until_text shows up."""
    buf, end = "", time.time() + limit
    while time.time() < end:
        t, p = c.recv()
        if t == "JOB_OUTPUT" and p.startswith(b"%d\n" % jid): buf += p.split(b"\n", 1)[1].decode(errors="replace")
        if until_text in buf: break
    return buf

def main():
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    w, c = w6.start_worker()
    c.s.settimeout(12)
    try:
        print("checkpoint restore")
        c.send("CHECKPOINT", b"1 3\n5\n")                 # sent before the ASSIGN_JOB, like the scheduler does
        time.sleep(0.3)
        assign(c, 1, CK)
        out = output(c, 1, "step 6/")
        check("resumed from checkpoint at step 5/" in out, "job 1 resumes at step 5 from the received checkpoint")
        d = "/tmp/osn_job_1/checkpoint"
        check(os.path.isdir(d), "job dir has a checkpoint/ directory")
        if os.geteuid() == 0:
            check(os.stat(d).st_uid != 0 and os.stat(d + "/state").st_uid != 0, "owned by nobody, not root")

        print("fresh start and env")
        assign(c, 2, CK)
        check("starting from scratch" in output(c, 2, "scratch"), "job 2 without a checkpoint starts from scratch")
        print("migrate")
        time.sleep(2.3)
        c.send("MIGRATE", "2")
        r, p = w6.job_done(c, 2)
        check("Migrated to another worker" in r and "sig=" in p, "job 2 stops with the migrate reason -> %r" % r)
        st = open("/tmp/osn_job_2/checkpoint/state").read().split()[0] if os.path.exists("/tmp/osn_job_2/checkpoint/state") else None
        check(st is not None and int(st) >= 2, "its last checkpoint (step %s) is on disk for the scheduler to collect" % st)

        print("migrate kill")
        assign(c, 3, "tests/progs/ignore_term"); time.sleep(0.8)
        t0 = time.time(); c.send("MIGRATE", "3")
        r, p = w6.job_done(c, 3)
        dt = time.time() - t0
        check("sig=9" in p and 1.7 <= dt <= 3.2, "SIGTERM is ignored, SIGKILL follows after 2 s (%.1f s, %s)" % (dt, p.split()[3]))
    except Exception as ex:
        check(False, "crashed: %r" % ex)
    finally:
        w.kill(); w.wait()
    print("\n%s" % ("ALL PASSED" if base.failures == 0 else "%d FAILED" % base.failures))
    sys.exit(1 if base.failures else 0)

if __name__ == "__main__":
    main()
