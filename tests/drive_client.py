#!/usr/bin/env python3
"""Drives ./client like a user: types commands, presses Ctrl+C, prints what came back."""
import os, signal, subprocess, sys, time, select

def run(steps, args=("-user", "kaush")):
    p = subprocess.Popen(["./client", *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, bufsize=0)
    out = b""
    def drain(t):
        nonlocal out
        end = time.time() + t
        while time.time() < end:
            r, _, _ = select.select([p.stdout], [], [], 0.1)
            if r:
                d = os.read(p.stdout.fileno(), 65536)
                if not d: return
                out += d
    drain(1)
    for kind, val, wait in steps:
        if kind == "type": p.stdin.write(val.encode() + b"\n")
        elif kind == "sigint": p.send_signal(signal.SIGINT)
        drain(wait)
    alive = p.poll() is None
    p.stdin.close(); drain(1)
    p.kill()
    return out.decode(errors="replace"), alive

if __name__ == "__main__":
    out, alive = run([("type", "logs 1 -f", 7),          # follow to the end -> footer
                      ("type", "logs 2 -f", 2.5),        # follow again...
                      ("sigint", None, 1),               # ...Ctrl+C: back to prompt, client lives
                      ("type", "status 1", 1)])
    print(out.replace("\x1b[K", "<CLR>").replace("\r", "<CR>"))
    print("client still alive after Ctrl+C:", alive)
