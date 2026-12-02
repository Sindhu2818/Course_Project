#!/usr/bin/env python3
"""Protocol-level checks for the scheduler's event loop and handlers (Day 2).

Jobs that fit a worker start right away (the Day 3 scheduling pass), so the
fake worker here receives ASSIGN_JOB and owners get RUNNING events.

Starts ./scheduler on a spare port, talks raw frames to it as clients and
workers, and checks every reply. Run from the repo root after `make`:

    python3 tests/sched_day2.py
"""
import os, socket, struct, subprocess, sys, time

PORT, DPORT = 18640, 18641

# Must match the order of msg_type_t in common/protocol.h.
NAMES = """HELLO_CLIENT NODES_REQ SUBMIT STATUS_REQ LOGS_REQ LOGS_STOP CANCEL_REQ
CRONS_REQ CANCEL_CRON_REQ MIGRATE_REQ HELLO_OK ERROR NODES_RESP SUBMIT_OK
SUBMIT_REJECT STATUS_RESP CANCEL_RESP CRONS_RESP CANCEL_CRON_RESP MIGRATE_RESP
LOGS_DATA LOGS_END EVENT REGISTER_WORKER REGISTER_OK HEARTBEAT ASSIGN_JOB
JOB_OUTPUT JOB_DONE CANCEL_JOB DRAIN CACHE_HAVE CACHE_MISS CHECKPOINT MIGRATE""".split()
T = {n: i + 1 for i, n in enumerate(NAMES)}

failures = 0
def check(cond, what):
    global failures
    print(("  ok    " if cond else "  FAIL  ") + what)
    if not cond: failures += 1

def frame(t, payload=b""):
    if isinstance(payload, str): payload = payload.encode()
    return struct.pack("!IH", len(payload), T[t]) + payload

class Peer:
    def __init__(self):
        self.s = socket.create_connection(("127.0.0.1", PORT), timeout=3)
    def send(self, t, p=b""): self.s.sendall(frame(t, p))
    def recv(self):
        hdr = self._exact(6)
        n, t = struct.unpack("!IH", hdr)
        return NAMES[t - 1], self._exact(n).decode(errors="replace")
    def ask(self, t, p=b""): self.send(t, p); return self.recv()
    def _exact(self, n):
        b = b""
        while len(b) < n:
            d = self.s.recv(n - len(b))
            if not d: raise ConnectionError("closed")
            b += d
        return b
    def close(self): self.s.close()

# §4C: a dropped worker is SUSPECTED at once and DEAD ~6 s after its last heartbeat.
DEAD_WAIT = 9

def recv_slow(peer, secs=DEAD_WAIT):
    """recv() that waits long enough for a heartbeat timeout."""
    old = peer.s.gettimeout(); peer.s.settimeout(secs)
    try: return peer.recv()
    finally: peer.s.settimeout(old)

def client(name="lordz"):
    c = Peer(); r = c.ask("HELLO_CLIENT", name); assert r[0] == "HELLO_OK", r; return c

def main():
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    log = open("/tmp/sched_day2_%d.log" % os.getpid(), "w+")
    sp = subprocess.Popen(["./scheduler", str(PORT), "PRIORITY", "-discovery-port", str(DPORT)],
                          stdout=log, stderr=subprocess.STDOUT)
    time.sleep(0.4)
    try:
        run()
    finally:
        sp.terminate(); sp.wait(3)
        log.seek(0); out = log.read()
        check("Shutting down." in out, "scheduler exits cleanly on SIGTERM")
        print("\n--- scheduler log ---\n" + out)
    print("\n%s" % ("ALL PASSED" if failures == 0 else "%d FAILED" % failures))
    sys.exit(1 if failures else 0)

def run():
    print("login")
    c = Peer()
    check(c.ask("HELLO_CLIENT", "bad name!")[0] == "ERROR", "invalid username rejected")
    check(c.ask("HELLO_CLIENT", "x" * 32)[0] == "ERROR", "32-char username rejected")
    check(c.ask("HELLO_CLIENT", "lordz")[0] == "HELLO_OK", "valid username accepted after a bad one")
    kg1, kg2 = client("kg"), client("kg")
    check(kg1.ask("NODES_REQ")[0] == "NODES_RESP" and kg2.ask("NODES_REQ")[0] == "NODES_RESP",
          "two clients with the same name both work")
    x = Peer()
    check(x.ask("NODES_REQ")[0] == "ERROR", "request before login is refused")
    try:
        x.recv(); closed = False
    except (ConnectionError, socket.timeout):
        closed = True
    check(closed, "...and that connection is closed")

    print("nodes / workers")
    r = c.ask("NODES_REQ")
    check("no workers" in r[1], "nodes with no workers")
    w = Peer()
    r = w.ask("REGISTER_WORKER", "cores=4 ram=2048 gpu=1")
    check(r == ("REGISTER_OK", "1001"), "first worker gets ID 1001")
    w2 = Peer()
    check(w2.ask("REGISTER_WORKER", "cores=8 ram=8192 gpu=0") == ("REGISTER_OK", "1002"), "second worker gets 1002")
    bad = Peer()
    check(bad.ask("REGISTER_WORKER", "cores=0 ram=10")[0] == "ERROR", "worker with 0 cores rejected")
    w.send("HEARTBEAT", "cpu=12 jobs=0")
    r = c.ask("NODES_REQ")
    check("1001" in r[1] and "4 / 4" in r[1] and "2048 / 2048" in r[1] and "1 / 1" in r[1], "nodes shows worker 1001")
    check("1002" in r[1] and "8192 / 8192" in r[1], "nodes shows worker 1002")
    w2.close(); time.sleep(0.2)
    r = c.ask("NODES_REQ")
    check(any(l.startswith("1002") and "SUSPECTED" in l for l in r[1].splitlines()),
          "disconnected worker shows SUSPECTED (DEAD after the heartbeat timeout, see sched_day5)")

    print("submit / status")
    hello = os.path.abspath("tests/progs/hello")
    r = c.ask("SUBMIT", "cores=2 ram=1024 time=10 prio=1 gpu=0\n" + hello)
    check(r == ("SUBMIT_OK", "1"), "submit returns job id 1")
    check(c.recv() == ("EVENT", "Job 1 RUNNING on Worker 1001."), "job 1 starts on the only ALIVE worker")
    t, body = w.recv()
    check(t == "ASSIGN_JOB" and body.startswith("id=1 cores=2 ram=1024 gpu=0 time=10 path_cmd=0"),
          "worker 1001 receives ASSIGN_JOB for job 1 with the binary")
    check(c.ask("SUBMIT", "cores=1 ram=100 time=5 prio=2\nls") == ("SUBMIT_OK", "2"), "bare PATH command accepted, gpu optional")
    check(c.recv() == ("EVENT", "Job 2 RUNNING on Worker 1001."), "job 2 starts on worker 1001 too")
    t, body = w.recv()
    check(t == "ASSIGN_JOB" and "path_cmd=1" in body and body.rstrip().endswith("cmd=ls"),
          "worker 1001 receives ASSIGN_JOB for job 2 by name")
    r = c.ask("STATUS_REQ", "1")
    check(r[0] == "STATUS_RESP" and "Status: RUNNING" in r[1] and "User: lordz" in r[1]
          and "Assigned to: Worker 1001" in r[1], "status shows RUNNING, user, assigned worker")
    r = c.ask("NODES_REQ")
    row = [l for l in r[1].splitlines() if l.startswith("1001")]
    check(row and "1 / 4" in row[0] and "924 / 2048" in row[0] and row[0].split()[-1] == "2",
          "nodes shows 1001 with 3 cores and 1124MB in use by 2 jobs")
    check(c.ask("STATUS_REQ", "99")[0] == "ERROR", "status of unknown job is an error")
    for payload, what in [("cores=1 ram=1 time=1 prio=4\nls", "prio 4"),
                          ("cores=0 ram=1 time=1 prio=1\nls", "0 cores"),
                          ("cores=1 ram=1 time=1\nls", "missing prio"),
                          ("cores=1 ram=1 time=1 prio=1 prio=2\nls", "duplicate option"),
                          ("cores=1 ram=1 time=1 prio=1 unknownopt=1\nls", "unknown option"),
                          ("cores=1 ram=1 time=1 prio=1\n/no/such/file", "unreadable path"),
                          ("cores=1 ram=1 time=1 prio=1\nnosuchcmd_in_path_xyz", "unknown PATH command"),
                          ("cores=1 ram=1 time=1 prio=1\n", "empty binary"),
                          ("cores=1 ram=1 time=1 prio=1", "no newline")]:
        r = c.ask("SUBMIT", payload)
        check(r[0] == "SUBMIT_REJECT", "rejects %s (%s)" % (what, r[1]))
    check(c.ask("LOGS_REQ", "99 0")[0] == "ERROR", "logs of unknown job is an error")
    r = c.ask("MIGRATE_REQ", "99")
    check(r == ("ERROR", "Job 99 does not exist"), "migrate of an unknown job is an error (%s)" % r[1])

    print("non-blocking")
    stall = Peer(); stall.s.sendall(b"\x00\x00")            # half a header, then silence
    big = Peer(); big.s.sendall(struct.pack("!IH", 1 << 20, T["HELLO_CLIENT"]) + b"a" * 100)
    t0 = time.time(); r = c.ask("NODES_REQ"); dt = time.time() - t0
    check(r[0] == "NODES_RESP" and dt < 0.5, "nodes answered in %.0f ms while two peers stall mid-frame" % (dt * 1000))
    burst = client("burst")
    burst.s.sendall(frame("NODES_REQ") * 50 + frame("STATUS_REQ", "1") * 50)
    got = [burst.recv()[0] for _ in range(100)]
    check(got.count("NODES_RESP") == 50 and got.count("STATUS_RESP") == 50, "100 pipelined requests, 100 replies in order")

    print("events / job done / status")
    w.send("JOB_DONE", "id=1 state=COMPLETED exit=0 sig=0 peak_rss_kb=400 cpu_ms=10 faults=3\n")
    ev = c.recv()
    check(ev == ("EVENT", "Job 1 COMPLETED successfully."), "owner receives COMPLETED event")
    r = c.ask("STATUS_REQ", "1")
    check(r[0] == "STATUS_RESP" and "Status: COMPLETED" in r[1]
          and "Assigned to: Worker 1001" in r[1] and "Exit Code: 0" in r[1],
          "status shows COMPLETED, assigned worker 1001, exit code 0")

    w.send("JOB_DONE", "id=2 state=FAILED exit=-1 sig=9 peak_rss_kb=512 cpu_ms=3000 faults=12\nWall-clock timeout exceeded (3s limit)")
    ev = c.recv()
    check(ev == ("EVENT", "Job 2 FAILED. Reason: Wall-clock timeout exceeded (3s limit)."),
          "owner receives FAILED + reason event")
    r = c.ask("STATUS_REQ", "2")
    check(r[0] == "STATUS_RESP" and "Status: FAILED" in r[1]
          and "Assigned to: Worker 1001" in r[1] and "Signal: 9" in r[1]
          and "Reason: Wall-clock timeout exceeded (3s limit)" in r[1],
          "status shows FAILED, worker 1001, signal and reason")

    # Non-owner (kg1) must not have received lordz's events; a NODES_REQ gets NODES_RESP right back
    check(kg1.ask("NODES_REQ")[0] == "NODES_RESP", "non-owner did not receive another user's events")
    # Submit a job as kg and verify both kg sessions get the event while lordz does not
    check(kg1.ask("SUBMIT", "cores=1 ram=100 time=5 prio=1\nls") == ("SUBMIT_OK", "3"), "kg submits job 3")
    check(kg1.recv() == ("EVENT", "Job 3 RUNNING on Worker 1001.")
          and kg2.recv() == ("EVENT", "Job 3 RUNNING on Worker 1001."),
          "both kg sessions get the RUNNING event")
    check(w.recv()[0] == "ASSIGN_JOB", "worker 1001 receives job 3")
    w.send("JOB_DONE", "id=3 state=COMPLETED exit=0 sig=0\n")
    check(kg1.recv() == ("EVENT", "Job 3 COMPLETED successfully.")
          and kg2.recv() == ("EVENT", "Job 3 COMPLETED successfully."),
          "every session logged in as owner receives the event")
    check(c.ask("NODES_REQ")[0] == "NODES_RESP", "other user (lordz) did not receive kg's event")
    r = c.ask("NODES_REQ")
    row = [l for l in r[1].splitlines() if l.startswith("1001")]
    check(row and "4 / 4" in row[0] and "2048 / 2048" in row[0] and row[0].split()[-1] == "0",
          "finished jobs hand their cores and RAM back to worker 1001")

    print("bounded queue")
    # 64-core jobs fit no worker, so they all stay QUEUED and fill the queue.
    q = client("filler")
    first = 4
    batch = frame("SUBMIT", "cores=64 ram=1 time=1 prio=3\nls")
    q.s.sendall(batch * 1024)
    ids = [q.recv() for _ in range(1024)]
    check(all(t == "SUBMIT_OK" for t, _ in ids) and [int(b) for _, b in ids] == list(range(first, first + 1024)),
          "accepted 1024 queued jobs (ids %d..%d)" % (first, first + 1023))
    r = q.ask("SUBMIT", "cores=1 ram=1 time=1 prio=3\nls")
    check(r == ("SUBMIT_REJECT", "QUEUE_FULL"), "job 1025 gets QUEUE_FULL")
    t0 = time.time(); r = c.ask("STATUS_REQ", str(first + 1023)); dt = time.time() - t0
    check(r[0] == "STATUS_RESP" and dt < 0.5, "status still instant with a full queue")
    check(c.ask("STATUS_REQ", str(first + 1024))[0] == "ERROR", "rejected job was not created")
    q.s.sendall(b"".join(frame("STATUS_REQ", str(i)) for i in range(first, first + 1024)))
    st = [q.recv() for _ in range(1024)]
    check(all(t == "STATUS_RESP" and "Status: QUEUED" in b for t, b in st),
          "nothing vanished: all 1024 accepted jobs are still QUEUED")
    w.send("JOB_DONE", "id=%d state=COMPLETED exit=0 sig=0\n" % first)
    time.sleep(0.2)
    check("Status: QUEUED" in c.ask("STATUS_REQ", str(first))[1],
          "JOB_DONE for a job never assigned to that worker is ignored")

if __name__ == "__main__":
    main()
