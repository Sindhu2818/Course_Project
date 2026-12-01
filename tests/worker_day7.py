#!/usr/bin/env python3
"""Worker-side Day 7 checks (Linux): no zombies after cancels/timeouts/crashes, and
heartbeat telemetry agrees with what `ps`/`top` read from /proc (§5D).

    python3 tests/worker_day7.py        # after `make progs worker`, about 20 s

macOS half of the plan item: run `ps -ax -o pid,ppid,stat,comm | grep ' Z'` and
compare against `top -pid <job pid>` by hand; this script is Linux-only.
"""
import os, subprocess, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sched_day2 as base
from sched_day2 import check
import worker_day6 as w6

def children(pid):
    out = subprocess.run(["ps", "--ppid", str(pid), "-o", "pid=,stat=,comm="],
                         capture_output=True, text=True).stdout
    return [l.split(None, 2) for l in out.splitlines() if l.strip()]

def ps_val(pid, col):
    r = subprocess.run(["ps", "-p", str(pid), "-o", col + "="], capture_output=True, text=True).stdout.strip()
    return int(r) if r else None

def hb_job(c, jid, limit=6):
    """Next heartbeat line for this job: dict(rss_kb, cpu_ms, faults)."""
    end = time.time() + limit
    while time.time() < end:
        t, p = c.recv()
        if t != "HEARTBEAT": continue
        for line in p.decode().splitlines():
            if line.startswith("job=%d " % jid):
                return {k: int(v) for k, v in (kv.split("=") for kv in line.split()[1:])}
    return None

def main():
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    w, c = w6.start_worker()
    try:
        print("zombies")
        w6.assign(c, 1, "tests/progs/segfault"); w6.job_done(c, 1)
        for jid in (2, 3):
            w6.assign(c, jid, "tests/progs/sleeper"); time.sleep(0.7)
            c.send("CANCEL_JOB", "%d Cancelled" % jid); w6.job_done(c, jid)
        w6.assign(c, 4, "tests/progs/sleeper", secs=1); w6.job_done(c, 4)
        w6.assign(c, 5, "tests/progs/infinite_loop", secs=1); w6.job_done(c, 5)
        time.sleep(1.0)
        kids = children(w.pid)
        check(not any("Z" in k[1] for k in kids), "no defunct children of the worker after crash, 2 cancels, 2 timeouts")
        check(kids == [], "worker has no leftover children at all: %r" % kids)
        check(not any(n.startswith("osn_job_") for n in os.listdir("/tmp")), "job directories removed")

        print("telemetry vs ps")
        w6.assign(c, 6, "tests/progs/mem_leak", secs=30, ram=512)
        time.sleep(3)
        pids = [int(k[0]) for k in children(w.pid)]
        check(len(pids) == 1, "one job process running")
        pid = pids[0]
        hb_job(c, 6)                                    # discard a stale sample
        hb = hb_job(c, 6)
        ps_rss, ps_cpu_s = ps_val(pid, "rss"), ps_val(pid, "cputimes")
        check(hb and ps_rss and abs(hb["rss_kb"] - ps_rss) <= max(0.15 * ps_rss, 20480),
              "RSS in heartbeat %s KB vs ps %s KB (within 15%%, mem_leak grows)" % (hb and hb["rss_kb"], ps_rss))
        check(hb and hb["rss_kb"] > 20000, "mem_leak RSS is climbing (> 20 MB)")
        hb2 = None
        time.sleep(2); hb2 = hb_job(c, 6)
        check(hb and hb2 and hb2["rss_kb"] > hb["rss_kb"], "RSS rises between heartbeats: %s -> %s" % (hb and hb["rss_kb"], hb2 and hb2["rss_kb"]))
        check(hb2 and hb2["faults"] > hb["faults"], "page faults rise with it: %s -> %s" % (hb["faults"], hb2["faults"]))
        ps_cpu = ps_val(pid, "cputimes")
        check(hb2 and abs(hb2["cpu_ms"] / 1000 - ps_cpu) <= 1.5, "CPU time %.1f s vs ps %s s" % (hb2["cpu_ms"] / 1000, ps_cpu))
        c.send("CANCEL_JOB", "6 Cancelled"); w6.job_done(c, 6)

        w6.assign(c, 7, "tests/progs/sleeper", secs=20); time.sleep(1.5)
        pid = int(children(w.pid)[0][0])
        hb_job(c, 7); hb = hb_job(c, 7); ps_rss = ps_val(pid, "rss")
        check(hb and abs(hb["rss_kb"] - ps_rss) <= 0.02 * ps_rss + 64,
              "steady job: RSS %s KB vs ps %s KB (within 2%%)" % (hb and hb["rss_kb"], ps_rss))
        c.send("CANCEL_JOB", "7 Cancelled"); w6.job_done(c, 7)
    except Exception as ex:
        check(False, "crashed: %r" % (ex,))
    finally:
        w.kill()
    print("\n%s" % ("ALL PASSED" if base.failures == 0 else "%d FAILED" % base.failures))
    sys.exit(1 if base.failures else 0)

if __name__ == "__main__":
    main()
