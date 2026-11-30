#!/usr/bin/env python3
"""Worker-side Day 6 checks: crash diagnosis (§5E), worker-known reasons, drain (§9).

A Python fake scheduler accepts one real ./worker, hands it jobs and reads the
JOB_DONE reasons. Run from the repo root after `make progs worker`
(about 20 s: the worker waits out UDP discovery before using the fallback):

    python3 tests/worker_day6.py
"""
import os, re, socket, subprocess, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sched_day2 as base
from sched_day2 import frame, check, NAMES

PORT, DPORT = 18680, 18681

class Conn:
    def __init__(self, s): self.s = s; s.settimeout(8)
    def send(self, t, p=b""): self.s.sendall(frame(t, p))
    def recv(self):
        import struct
        def exact(n):
            b = b""
            while len(b) < n:
                d = self.s.recv(n - len(b))
                if not d: raise ConnectionError("closed")
                b += d
            return b
        n, t = struct.unpack("!IH", exact(6))
        return NAMES[t - 1], exact(n)
    def until(self, want, limit=10):
        end = time.time() + limit
        while time.time() < end:
            t, p = self.recv()
            if t == want: return p
        raise TimeoutError(want)

def start_worker():
    srv = socket.socket(); srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", PORT)); srv.listen(1)
    w = subprocess.Popen(["./worker", "127.0.0.1", str(PORT), "-cores", "2", "-ram", "1024",
                          "-discovery-port", str(DPORT)], stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    srv.settimeout(20)
    c = Conn(srv.accept()[0]); srv.close()
    t, _ = c.recv(); assert t == "REGISTER_WORKER", t
    c.send("REGISTER_OK", "1001")
    return w, c

def assign(c, jid, path, secs=10, ram=256):
    data = open(path, "rb").read()
    hdr = "id=%d cores=1 ram=%d gpu=0 time=%d path_cmd=0 cached=0 hash=- cmd=%s\n" % (
        jid, ram, secs, os.path.basename(path))
    c.send("ASSIGN_JOB", hdr.encode() + data)

def job_done(c, jid):
    while True:
        p = c.until("JOB_DONE").decode()
        if p.startswith("id=%d " % jid): return p.split("\n", 1)[1] if "\n" in p else "", p

def scenarios(c):
    assign(c, 1, "tests/progs/segfault")
    r, _ = job_done(c, 1)
    check("signal 11" in r and "SIGSEGV" in r, "segfault -> %r" % r)
    assign(c, 2, "tests/progs/fpe")
    r, _ = job_done(c, 2)
    check("SIGFPE" in r, "fpe -> %r" % r)

    open("/tmp/osn_nocmd.sh", "w").write("#!/nonexistent/interp\n"); os.chmod("/tmp/osn_nocmd.sh", 0o755)
    assign(c, 3, "/tmp/osn_nocmd.sh")
    r, p = job_done(c, 3)
    check("exit=127" in p and "Command not found" in r, "exit 127 -> %r" % r)

    assign(c, 4, "tests/progs/sleeper"); time.sleep(1)
    c.send("CANCEL_JOB", "4 Cancelled by lordz")
    r, p = job_done(c, 4)
    check(r == "Cancelled by lordz" and "sig=9" in p, "cancel reason beats SIGKILL -> %r" % r)

    assign(c, 5, "tests/progs/sleeper"); time.sleep(1)
    c.send("CANCEL_JOB", "5")
    r, _ = job_done(c, 5)
    check(r == "Cancelled", "cancel without a reason -> %r" % r)

    assign(c, 6, "tests/progs/sleeper", secs=1)
    r, _ = job_done(c, 6)
    check(r.startswith("Wall-clock timeout exceeded (1s limit)"), "timeout reason kept -> %r" % r)

    assign(c, 7, "tests/progs/sleeper"); time.sleep(1)
    c.send("MIGRATE", "7")
    r, p = job_done(c, 7)
    check(r == "Migrated to another worker" and "sig=15" in p, "migrate: SIGTERM, reason kept -> %r" % r)

    assign(c, 8, "tests/progs/hello")
    r, p = job_done(c, 8)
    check(r == "" and "state=COMPLETED" in p, "a normal job still completes")

def drain_stdin():
    print("drain via stdin, with a job still running")
    w, c = start_worker()
    try:
        assign(c, 20, "tests/progs/sleeper", secs=10); time.sleep(0.5)
        w.stdin.write(b"drain\n"); w.stdin.flush()
        c.until("DRAIN")
        check(True, "DRAIN message sent")
        time.sleep(0.5)
        check(w.poll() is None, "worker keeps running while the job finishes")
        assign(c, 21, "tests/progs/hello")
        r, _ = job_done(c, 21)
        check(r == "Worker is draining", "a job assigned after DRAIN is refused -> %r" % r)
        r, p = job_done(c, 20)
        check("state=COMPLETED" in p, "the running job finished (took the full 5 s)")
        w.wait(5)
        check(w.returncode == 0, "worker exits 0 once idle")
    finally:
        if w.poll() is None: w.kill()

def drain_sigint():
    print("drain via Ctrl+C")
    w, c = start_worker()
    try:
        assign(c, 30, "tests/progs/sleeper"); time.sleep(0.5)
        w.send_signal(2)
        c.until("DRAIN"); check(True, "SIGINT sends DRAIN")
        time.sleep(0.5)
        check(w.poll() is None, "worker waits for its job")
        job_done(c, 30); w.wait(5)
        check(w.returncode == 0, "exits 0 after the job")
        w2, c2 = start_worker()
        assign(c2, 31, "tests/progs/sleeper"); time.sleep(0.5)
        w2.send_signal(2); c2.until("DRAIN"); time.sleep(0.3)
        w2.send_signal(2)
        r, _ = job_done(c2, 31)
        w2.wait(5)
        check(w2.poll() is not None, "a second Ctrl+C stops the worker at once and kills the job (%r)" % r)
    finally:
        for p in (w, locals().get("w2")):
            if p and p.poll() is None: p.kill()

def main():
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    w, c = start_worker()
    try:
        scenarios(c)
    except Exception as ex:
        check(False, "scenarios crashed: %r" % (ex,))
    finally:
        w.kill()
    for f in (drain_stdin, drain_sigint):
        try: f()
        except Exception as ex: check(False, "%s crashed: %r" % (f.__name__, ex))
    print("\n%s" % ("ALL PASSED" if base.failures == 0 else "%d FAILED" % base.failures))
    sys.exit(1 if base.failures else 0)

if __name__ == "__main__":
    main()
