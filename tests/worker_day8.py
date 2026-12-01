#!/usr/bin/env python3
"""Worker-side Day 8 checks: executable cache (§13). A Python fake scheduler drives one
real ./worker. Run from the repo root after `make progs worker` (about 15 s, UDP
discovery fallback):

    python3 tests/worker_day8.py
"""
import hashlib, os, shutil, socket, subprocess, sys, tempfile, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from sched_day2 import check
import sched_day2 as base
import worker_day6 as w6

PROG = "tests/progs/hello"

def header(jid, h, cached):
    return "id=%d cores=1 ram=256 gpu=0 time=10 path_cmd=0 cached=%d hash=%s cmd=hello\n" % (jid, cached, h)

def until(c, kind, limit=10):
    end = time.time() + limit
    while time.time() < end:
        t, p = c.recv()
        if t == kind: return p.decode(errors="replace")
    raise TimeoutError(kind)

def lru():
    """A, B, A, C against a 2 MB cache: B is the least recently used, so B goes."""
    print("lru")
    data = open(PROG, "rb").read()
    bins = {n: data + bytes([ord(n)]) * (1_000_000 - len(data)) for n in "ABC"}
    hs = {n: hashlib.sha256(b).hexdigest() for n, b in bins.items()}
    cache = tempfile.mkdtemp(prefix="osn_cache_test_")
    os.environ["OSN_CACHE_DIR"] = cache
    os.environ["OSN_CACHE_SIZE_MB"] = "2"
    w, c = w6.start_worker()
    try:
        c.s.settimeout(10)
        until(c, "CACHE_HAVE")
        def run(jid, n, cached=0):
            c.send("ASSIGN_JOB", header(jid, hs[n], cached).encode() + (b"" if cached else bins[n]))
            if not cached: have = until(c, "CACHE_HAVE").split()
            else: have = None
            check("state=COMPLETED" in until(c, "JOB_DONE"), "job %d (%s) ran" % (jid, n))
            return have
        have = run(1, "A"); have = run(2, "B")
        check(sorted(have) == sorted([hs["A"], hs["B"]]), "A and B fit in 2 MB")
        run(3, "A", cached=1)
        have = run(4, "C")
        check(sorted(have) == sorted([hs["A"], hs["C"]]), "C evicts B, the least recently used; remaining hashes reported")
        check(os.path.exists(os.path.join(cache, hs["A"])) and os.path.exists(os.path.join(cache, hs["C"]))
              and not os.path.exists(os.path.join(cache, hs["B"])), "B is gone from disk, A and C stay")
    except Exception as ex:
        check(False, "lru crashed: %r" % ex)
    finally:
        w.kill(); w.wait()
    # restart: rescan finds what is left and reports it
    w, c = w6.start_worker()
    try:
        c.s.settimeout(10)
        check(sorted(until(c, "CACHE_HAVE").split()) == sorted([hs["A"], hs["C"]]), "restart rescans the cache and reports A and C")
    except Exception as ex:
        check(False, "rescan crashed: %r" % ex)
    finally:
        w.kill(); w.wait()
        shutil.rmtree(cache, ignore_errors=True)
        os.environ.pop("OSN_CACHE_SIZE_MB", None)

def main():
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    data = open(PROG, "rb").read()
    h = hashlib.sha256(data).hexdigest()
    cache = tempfile.mkdtemp(prefix="osn_cache_test_")
    os.environ["OSN_CACHE_DIR"] = cache
    w, c = w6.start_worker()
    try:
        c.s.settimeout(10)
        print("cache")
        check(until(c, "CACHE_HAVE") == "", "empty cache reported at start")
        c.send("ASSIGN_JOB", header(1, h, 0).encode() + data)
        check(until(c, "CACHE_HAVE") == h, "new binary is cached and reported by its SHA-256")
        check(os.path.exists(os.path.join(cache, h)) and open(os.path.join(cache, h), "rb").read() == data,
              "OSN_CACHE_DIR holds <hash> with the exact bytes")
        check("state=COMPLETED" in until(c, "JOB_DONE"), "job 1 ran")
        c.send("ASSIGN_JOB", header(2, h, 1).encode())
        check("state=COMPLETED" in until(c, "JOB_DONE"), "cached=1 job runs without any bytes")
        os.unlink(os.path.join(cache, h))
        c.send("ASSIGN_JOB", header(3, h, 1).encode())
        check(until(c, "CACHE_MISS") == "3 " + h, "evicted file gives CACHE_MISS <job> <hash>")
        c.send("ASSIGN_JOB", header(3, h, 0).encode() + data)
        check("state=COMPLETED" in until(c, "JOB_DONE"), "full resend runs the job")
        check(os.path.exists(os.path.join(cache, h)), "and the binary is cached again")
        bad = "0" * 64
        c.send("ASSIGN_JOB", header(4, bad, 0).encode() + data)
        check("state=COMPLETED" in until(c, "JOB_DONE"), "a wrong hash still runs the job")
        check(not os.path.exists(os.path.join(cache, bad)), "but is not cached under the wrong name")
    except Exception as ex:
        check(False, "crashed: %r" % ex)
    finally:
        w.kill(); w.wait()
        shutil.rmtree(cache, ignore_errors=True)
    lru()
    print("\n%s" % ("ALL PASSED" if base.failures == 0 else "%d FAILED" % base.failures))
    sys.exit(1 if base.failures else 0)

if __name__ == "__main__":
    main()
