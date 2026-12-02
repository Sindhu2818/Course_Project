#!/usr/bin/env python3
"""Milestone 4 end-to-end check (§14) with the real binaries: ./scheduler, two
./worker processes and ./client. Run from the repo root after `make`, ideally
also under sudo (the spec's strict-TA run):

    python3 tests/m4_check.py

Covers the Day 10 "done when": checkpoint_counter is migrated partway through
and continues from its last checkpoint on the other worker, and killing the
worker that runs it gives the same result after the dead-worker timeout (§4C).
Takes about 60 s.
"""
import os, re, select, signal, subprocess, sys, tempfile, time

PORT, DPORT = 18710, 18711
failures = 0

def check(cond, what):
    global failures
    print(("  ok    " if cond else "  FAIL  ") + what)
    if not cond: failures += 1

class Proc:
    """A child process whose combined output is collected without blocking."""
    def __init__(self, args, env=None, stdin=False):
        self.p = subprocess.Popen(args, stdin=subprocess.PIPE if stdin else subprocess.DEVNULL,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env, bufsize=0)
        self.buf = ""
    def pump(self, secs=0.0):
        end = time.time() + secs
        while True:
            r, _, _ = select.select([self.p.stdout], [], [], max(0.0, end - time.time()))
            if r:
                d = os.read(self.p.stdout.fileno(), 65536)
                if not d: break
                self.buf += d.decode(errors="replace")
            elif time.time() >= end:
                break
        return self.buf
    def wait_for(self, pattern, limit):
        end = time.time() + limit
        while time.time() < end:
            m = re.search(pattern, self.pump(0.1))
            if m: return m
        return None
    def type(self, line):
        self.p.stdin.write((line + "\n").encode())
    def stop(self, sig=signal.SIGTERM):
        if self.p.poll() is None:
            self.p.send_signal(sig)
            try: self.p.wait(3)
            except subprocess.TimeoutExpired: self.p.kill(); self.p.wait()
        self.pump(0.1)

def start_worker(tmp, name):
    env = dict(os.environ, OSN_CACHE_DIR=os.path.join(tmp, "cache_" + name))
    w = Proc(["./worker", "127.0.0.1", str(PORT), "-cores", "1", "-ram", "512",
              "-discovery-port", str(DPORT)], env=env, stdin=True)
    m = w.wait_for(r"Registered as Worker (\d+)|Worker (\d+)\b.*Heartbeat active|\[WORKER (\d+)\]", 25)
    assert m, "worker did not register:\n" + w.buf
    return w, int(next(g for g in m.groups() if g))

def last_step(text):
    steps = re.findall(r"step (\d+)/", text)
    return int(steps[-1]) if steps else -1

def scenario(kind, tmp):
    print("%s: checkpoint_counter continues from its checkpoint on the other worker" % kind)
    sched = Proc(["./scheduler", str(PORT), "FIFO", "-discovery-port", str(DPORT)])
    workers = []
    try:
        time.sleep(0.5)
        w1, id1 = start_worker(tmp, "a"); workers.append(w1)
        cl = Proc(["./client", "127.0.0.1", str(PORT), "-user", "legz", "-discovery-port", str(DPORT)], stdin=True)
        cl.pump(0.8)
        cl.type("submit ./tests/progs/checkpoint_counter -cores 1 -ram 256 -time 120 -prio 2")
        check(cl.wait_for(r"Job 1 RUNNING on Worker %d" % id1, 5) is not None, "job 1 RUNNING on Worker %d" % id1)
        w2, id2 = start_worker(tmp, "b"); workers.append(w2)
        check(sched.wait_for(r"Job 1: checkpoint #4 ", 12) is not None, "scheduler collects checkpoints as the job saves them")
        cl.type("status 1")
        check(cl.wait_for(r"\[Job 1\] Checkpoint: #\d+, \d+ bytes, \d+s ago", 3) is not None, "status shows the checkpoint")

        if kind == "Migrate":
            cl.type("migrate 1")
            m = cl.wait_for(r"Migrating Job 1 off Worker %d\. It will resume from checkpoint #(\d+)\." % id1, 3)
            check(m is not None, "client: Migrating Job 1 off Worker %d. It will resume from checkpoint #N." % id1)
            m = cl.wait_for(r"Job 1 stopped on Worker %d and moved back to QUEUED; it resumes from checkpoint #(\d+)\." % id1, 6)
            check(m is not None, "event: stopped on Worker %d, moved back to QUEUED" % id1)
        else:
            # The laptop lid closes: the worker and its job vanish together, no SIGTERM, no goodbye.
            m = re.search(r"Job 1 RUNNING \(pid (\d+)", w1.pump(0.1))
            w1.stop(signal.SIGKILL)
            if m:
                try: os.killpg(int(m.group(1)), signal.SIGKILL)
                except ProcessLookupError: pass
            check(cl.wait_for(r"Job 1 LOST \(Worker %d is DEAD\), re-queued .*resumes from checkpoint #\d+" % id1, 12) is not None,
                  "event: LOST after the dead-worker timeout, resumes from a checkpoint")
        check(cl.wait_for(r"Job 1 (\(attempt \d\) )?RUNNING on Worker %d" % id2, 6) is not None, "job 1 RUNNING on Worker %d" % id2)

        cl.type("logs 1 -f")
        m = cl.wait_for(r"resumed from checkpoint at step (\d+)/", 8)
        check(m is not None and int(m.group(1)) >= 4, "the job resumed at step %s, not from scratch" % (m.group(1) if m else "?"))
        check(cl.wait_for(r"checkpoint_counter: completed \(20/20\)", 30) is not None, "and runs to completion")
        check(cl.wait_for(r"Job 1 COMPLETED successfully", 5) is not None, "Job 1 COMPLETED")
        text = cl.buf
        started = text.count("starting from scratch")
        check(started == 1, "it started from scratch only once (%d)" % started)
        if kind == "Migrate":
            check("Attempts" not in text, "the migrate used no retry attempt")
        cl.type("exit"); cl.pump(0.3)
        cl.stop()
    except AssertionError as ex:
        check(False, str(ex).splitlines()[0])
    finally:
        for w in workers: w.stop(signal.SIGKILL)
        sched.stop()

def main():
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    with tempfile.TemporaryDirectory() as tmp:
        if os.geteuid() == 0: os.chmod(tmp, 0o755)
        for kind in ("Migrate", "Dead worker"):
            scenario(kind, tmp)
    print("\n%s" % ("ALL PASSED" if failures == 0 else "%d FAILED" % failures))
    sys.exit(1 if failures else 0)

if __name__ == "__main__":
    main()
