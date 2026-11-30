#!/usr/bin/env python3
"""Drives ./client against the real ./scheduler by default (or ./fake_scheduler
with --unit) and validates the §3 login flow, same-name logins, and commands."""
import argparse
import os
import select
import signal
import subprocess
import sys
import time


def drain_proc(p, duration):
    out = b""
    end = time.time() + duration
    while time.time() < end:
        r, _, _ = select.select([p.stdout], [], [], 0.05)
        if r:
            d = os.read(p.stdout.fileno(), 65536)
            if not d:
                break
            out += d
    return out


def run(steps, args=("-user", "kaush")):
    p = subprocess.Popen(
        ["./client", *args],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        bufsize=0,
    )
    out = drain_proc(p, 0.8)
    for kind, val, wait in steps:
        if kind == "type":
            p.stdin.write(val.encode() + b"\n")
        elif kind == "sigint":
            p.send_signal(signal.SIGINT)
        out += drain_proc(p, wait)
    alive = p.poll() is None
    p.stdin.close()
    out += drain_proc(p, 0.5)
    if p.poll() is None:
        p.kill()
    return out.decode(errors="replace"), alive


def validate_username_and_same_name_logins(host, tcp_port, disc_port):
    """Spec §3: validate interactive username rules and two clients with the same username ('kg')."""
    base_args = (host, str(tcp_port), "-discovery-port", str(disc_port))

    # 1. Interactive login prompt: reject invalid names, then accept valid username 'lordz'
    out, _ = run(
        [
            ("type", "bad name!", 0.3),
            ("type", "also$bad", 0.3),
            ("type", "a" * 32, 0.3),
            ("type", "lordz", 0.5),
            ("type", "exit", 0.3),
        ],
        args=base_args,
    )
    assert "Invalid username" in out, f"Expected invalid username prompt retry, got:\n{out}"
    assert "Logged in as lordz." in out, f"Expected 'Logged in as lordz.', got:\n{out}"

    # 2. Two concurrent clients both logging in with the same name ('kg') — neither is rejected
    c1 = subprocess.Popen(
        ["./client", *base_args, "-user", "kg"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        bufsize=0,
    )
    c2 = subprocess.Popen(
        ["./client", *base_args, "-user", "kg"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        bufsize=0,
    )
    try:
        out1 = drain_proc(c1, 0.8).decode(errors="replace")
        out2 = drain_proc(c2, 0.8).decode(errors="replace")
        assert "Logged in as kg." in out1, f"Client 1 failed login as kg:\n{out1}"
        assert "Logged in as kg." in out2, f"Client 2 failed login as kg:\n{out2}"
        assert c1.poll() is None and c2.poll() is None, "Both same-name 'kg' clients must stay active"

        c1.stdin.write(b"nodes\n")
        c2.stdin.write(b"nodes\n")
        out1 += drain_proc(c1, 0.5).decode(errors="replace")
        out2 += drain_proc(c2, 0.5).decode(errors="replace")
        assert "Cluster Status" in out1 and "Cluster Status" in out2
    finally:
        for c in (c1, c2):
            if c.poll() is None:
                c.stdin.write(b"exit\n")
                drain_proc(c, 0.2)
                if c.poll() is None:
                    c.kill()
    print("[PASS] Username validation and concurrent same-name ('kg') logins verified.")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--unit", action="store_true", help="Run unit tests with ./fake_scheduler")
    ap.add_argument("--port", type=int, default=18080)
    ap.add_argument("--discovery-port", type=int, default=19999)
    ns = ap.parse_args()

    srv = None
    wproc = None
    if ns.unit:
        srv = subprocess.Popen(
            ["./fake_scheduler", str(ns.port), str(ns.discovery_port)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(0.4)
    else:
        import socket
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        need_srv = probe.connect_ex(("127.0.0.1", ns.port)) != 0
        probe.close()
        if need_srv:
            srv = subprocess.Popen(
                ["./scheduler", str(ns.port), "PRIORITY", "-discovery-port", str(ns.discovery_port)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            time.sleep(0.4)
            wproc = subprocess.Popen(
                ["./worker", "127.0.0.1", str(ns.port), "-cores", "2", "-ram", "512",
                 "-discovery-port", str(ns.discovery_port)],
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            time.sleep(0.6)

    try:
        validate_username_and_same_name_logins("127.0.0.1", ns.port, ns.discovery_port)
        c_args = ("127.0.0.1", str(ns.port), "-user", "kaush", "-discovery-port", str(ns.discovery_port))
        if ns.unit:
            steps = [
                ("type", "submit /bin/ls -cores 1 -ram 128 -time 5 -prio 1", 0.6),
                ("type", "logs 1 -f", 7.0),
                ("type", "logs 2 -f", 2.5),
                ("sigint", None, 1.0),
                ("type", "status 1", 1.0),
            ]
        else:
            steps = [
                ("type", "nodes", 0.5),
                ("type", "submit /bin/ls -cores 1 -ram 128 -time 5 -prio 1", 1.2),
                ("type", "status 1", 0.6),
                ("sigint", None, 0.5),
                ("type", "status 1", 0.5),
            ]
        out, alive = run(steps, args=c_args)
        print(out.replace("\x1b[K", "<CLR>").replace("\r", "<CR>"))
        print("client still alive after Ctrl+C:", alive)
    finally:
        if wproc and wproc.poll() is None:
            wproc.terminate()
            wproc.wait()
        if srv and srv.poll() is None:
            srv.terminate()
            srv.wait()
