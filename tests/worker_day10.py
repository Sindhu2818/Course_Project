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
        # Stop job 1 now: left running, it outlives the worker we SIGKILL at the end
        # and keeps writing /tmp/osn_job_1/checkpoint/state into the next test's job 1.
        c.send("CANCEL_JOB", "1"); w6.job_done(c, 1)

        print("fresh start and env")
        assign(c, 2, CK)
        check("starting from scratch" in output(c, 2, "scratch"), "job 2 without a checkpoint starts from scratch")
        print("checkpoint watcher")
        ck = []
        def collect(until, limit=8):
            """Read frames until a JOB_DONE for job 2 or until_text; keep job 2's checkpoints."""
            end = time.time() + limit
            while time.time() < end:
                t, p = c.recv()
                if t == "CHECKPOINT" and p.startswith(b"2 "): ck.append(p)
                if t == "JOB_DONE" and p.startswith(b"id=2 "): return p.decode()
                if until and len(ck) >= until: return None
            return None
        collect(2)
        check(len(ck) >= 2, "a running job's checkpoints are sent as they change (%d so far)" % len(ck))
        if ck:
            hdr, body = ck[-1].split(b"\n", 1)
            check(hdr == b"2 %d" % len(ck) and body.strip().isdigit(), "frame is '<job_id> <seq>\\n<state bytes>' -> %r" % ck[-1])
        print("migrate")
        c.send("MIGRATE", "2")
        n_before = len(ck)
        p = collect(0)
        r = p.split("\n", 1)[1] if p and "\n" in p else ""
        check(p is not None and "Migrated to another worker" in r and "sig=" in p, "job 2 stops with the migrate reason -> %r" % r)
        last = ck[-1].split(b"\n", 1)[1].strip() if len(ck) > n_before else b""
        check(len(ck) > n_before and last.isdigit(), "the checkpoint saved on SIGTERM arrives before JOB_DONE (step %s)" % last.decode())
        check(not os.path.exists("/tmp/osn_job_2"), "and the job dir is cleaned up afterwards")

        print("restored checkpoint is not sent back")
        c.send("CHECKPOINT", b"4 1\n9\n"); time.sleep(0.2)
        assign(c, 4, CK, "", 30)
        got, end = [], time.time() + 0.8           # within the first second, before step 10 is saved
        while time.time() < end:
            t, p = c.recv()
            if t == "CHECKPOINT" and p.startswith(b"4 "): got.append(p)
        check(not got, "a job restored from a checkpoint does not echo it to the scheduler")
        c.send("CANCEL_JOB", "4"); w6.job_done(c, 4)

        print("migrate kill")
        assign(c, 3, "tests/progs/ignore_term"); time.sleep(0.8)
        t0 = time.time(); c.send("MIGRATE", "3")
        r, p = w6.job_done(c, 3)
        dt = time.time() - t0
        check("sig=9" in p and 1.7 <= dt <= 3.2, "SIGTERM is ignored, SIGKILL follows after 2 s (%.1f s, %s)" % (dt, p.split()[3]))

        if sys.platform.startswith("linux"):
            print("job dies with the worker")
            assign(c, 5, CK); output(c, 5, "scratch")
            def job5_pid():
                for pid in filter(str.isdigit, os.listdir("/proc")):
                    try:
                        if os.readlink("/proc/%s/cwd" % pid).startswith("/tmp/osn_job_5"): return int(pid)
                    except OSError: pass
            check(job5_pid() is not None, "job 5 is running")
            w.kill(); w.wait(); time.sleep(0.3)
            check(job5_pid() is None, "kill -9 of the worker takes its running job with it, no orphan")
    except Exception as ex:
        check(False, "crashed: %r" % ex)
    finally:
        w.kill(); w.wait()
    print("\n%s" % ("ALL PASSED" if base.failures == 0 else "%d FAILED" % base.failures))
    sys.exit(1 if base.failures else 0)

if __name__ == "__main__":
    main()
