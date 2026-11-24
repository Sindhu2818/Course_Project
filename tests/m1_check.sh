#!/usr/bin/env bash
# Milestone 1 integration check (Sections 2, 3, 4A-B, 5A-B, 7).
# Covers the spec's example sessions end-to-end across scheduler, worker,
# client, and tests/progs/* binaries.
#
# Usage:
#   bash tests/m1_check.sh

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PORT="${M1_PORT:-18740}"
DPORT="${M1_DPORT:-6890}"
DEAD_DPORT="${M1_DEAD_DPORT:-18749}"

PASS_COUNT=0
FAIL_COUNT=0
TMP_DIR="$(mktemp -d /tmp/osn_m1_check.XXXXXX)"
SCHED_PID=""

cleanup() {
    if [[ -n "$SCHED_PID" ]] && kill -0 "$SCHED_PID" 2>/dev/null; then
        kill "$SCHED_PID" 2>/dev/null || true
        wait "$SCHED_PID" 2>/dev/null || true
    fi
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT

ok() {
    echo "  ok    $1"
    PASS_COUNT=$((PASS_COUNT + 1))
}

fail() {
    echo "  FAIL  $1"
    if [[ $# -gt 1 ]]; then
        echo "        $2"
    fi
    FAIL_COUNT=$((FAIL_COUNT + 1))
}

check_contains() {
    local haystack="$1"
    local needle="$2"
    local label="$3"
    if grep -Fq -- "$needle" <<<"$haystack"; then
        ok "$label"
    else
        fail "$label" "expected to find: $needle"
    fi
}

check_regex() {
    local haystack="$1"
    local pattern="$2"
    local label="$3"
    if grep -Eq -- "$pattern" <<<"$haystack"; then
        ok "$label"
    else
        fail "$label" "expected regex: $pattern"
    fi
}

echo "=== 1. Build verification (make all) ==="
make all fake_scheduler >/dev/null
for bin in scheduler worker client fake_scheduler \
           tests/progs/hello tests/progs/infinite_loop tests/progs/sleeper \
           tests/progs/mem_leak tests/progs/segfault tests/progs/fpe \
           tests/progs/writes_home tests/progs/checkpoint_counter; do
    if [[ -x "$bin" ]]; then
        ok "built executable $bin"
    else
        fail "missing executable $bin"
    fi
done

echo ""
echo "=== 2. Section 2A & 7: Scheduler startup and timestamped logging ==="
if ./scheduler 0 FIFO >/dev/null 2>&1; then
    fail "scheduler rejects invalid port 0"
else
    ok "scheduler rejects invalid port 0"
fi
if ./scheduler "$PORT" ROUNDROBIN >/dev/null 2>&1; then
    fail "scheduler rejects unknown algorithm"
else
    ok "scheduler rejects unknown algorithm"
fi

SCHED_LOG="$TMP_DIR/scheduler.log"
./scheduler "$PORT" PRIORITY -discovery-port "$DPORT" >"$SCHED_LOG" 2>&1 &
SCHED_PID=$!
sleep 0.5

if kill -0 "$SCHED_PID" 2>/dev/null; then
    ok "scheduler process started (PID $SCHED_PID)"
else
    fail "scheduler process failed to start"
    cat "$SCHED_LOG"
    exit 1
fi

SCHED_INIT="$(cat "$SCHED_LOG")"
check_regex "$SCHED_INIT" '^\[[0-2][0-9]:[0-5][0-9]:[0-5][0-9]\] \[SCHEDULER\] Started on port '"$PORT"'\. Algorithm: PRIORITY$' \
    "scheduler logs startup port and PRIORITY algorithm with [HH:MM:SS] [SCHEDULER] tag"
check_contains "$SCHED_INIT" "[SCHEDULER] Discovery responder listening on UDP port $DPORT." \
    "scheduler logs UDP discovery responder port ($DPORT)"
check_contains "$SCHED_INIT" "[SCHEDULER] Listening for incoming connections..." \
    "scheduler logs listening for incoming connections"

echo ""
echo "=== 3. Section 2B, 2C & 7: Worker clamping, UDP discovery, and fallback ==="
WORKER_DISC_OUT="$( (sleep 0.4; echo "drain") | ./worker -cores 9999 -ram 999999999 -gpu 1 -discovery-port "$DPORT" 2>&1 || true )"
check_contains "$WORKER_DISC_OUT" "WARNING: -cores 9999 exceeds" \
    "worker clamps -cores above host core count with warning"
check_contains "$WORKER_DISC_OUT" "WARNING: -ram 999999999 MB exceeds" \
    "worker clamps -ram above host physical RAM with warning"
check_contains "$WORKER_DISC_OUT" "[WORKER] Looking for scheduler via UDP discovery (port $DPORT)..." \
    "worker broadcasts UDP discovery request on port $DPORT"
check_regex "$WORKER_DISC_OUT" '\[WORKER\] Scheduler found at [0-9.]+:'"$PORT"'\.' \
    "worker discovers scheduler TCP address via UDP"
check_contains "$(cat "$SCHED_LOG")" "answered (TCP port $PORT)" \
    "scheduler logs answering UDP discovery request"

WORKER_FB_OUT="$( (sleep 6.5; echo "drain") | ./worker 127.0.0.1 "$PORT" -cores 1 -ram 128 -discovery-port "$DEAD_DPORT" 2>&1 || true )"
check_contains "$WORKER_FB_OUT" "[WORKER] No discovery reply, using fallback 127.0.0.1:$PORT." \
    "worker logs fallback address after 3 unanswered UDP discovery attempts"

echo ""
echo "=== 4. Section 3, 5A & 7: Spec example sessions (login, nodes, submit, status, events) ==="
python3 - "$PORT" "$DPORT" "$TMP_DIR" <<'PYEOF'
import os
import select
import socket
import struct
import subprocess
import sys
import time

port = int(sys.argv[1])
dport = int(sys.argv[2])
tmp_dir = sys.argv[3]

NAMES = """HELLO_CLIENT NODES_REQ SUBMIT STATUS_REQ LOGS_REQ LOGS_STOP CANCEL_REQ
CRONS_REQ CANCEL_CRON_REQ MIGRATE_REQ HELLO_OK ERROR NODES_RESP SUBMIT_OK
SUBMIT_REJECT STATUS_RESP CANCEL_RESP CRONS_RESP CANCEL_CRON_RESP MIGRATE_RESP
LOGS_DATA LOGS_END EVENT REGISTER_WORKER REGISTER_OK HEARTBEAT ASSIGN_JOB
JOB_OUTPUT JOB_DONE CANCEL_JOB DRAIN CACHE_HAVE CACHE_MISS CHECKPOINT MIGRATE""".split()
T = {n: i + 1 for i, n in enumerate(NAMES)}

failures = 0
def check(cond, label, detail=""):
    global failures
    if cond:
        print(f"  ok    {label}")
    else:
        print(f"  FAIL  {label}" + (f" ({detail})" if detail else ""))
        failures += 1

def frame(t, payload=b""):
    if isinstance(payload, str):
        payload = payload.encode()
    return struct.pack("!IH", len(payload), T[t]) + payload

def recv_frame(sock):
    hdr = b""
    while len(hdr) < 6:
        d = sock.recv(6 - len(hdr))
        if not d:
            raise ConnectionError("closed")
        hdr += d
    n, t = struct.unpack("!IH", hdr)
    body = b""
    while len(body) < n:
        d = sock.recv(n - len(body))
        if not d:
            raise ConnectionError("closed")
        body += d
    return NAMES[t - 1], body.decode(errors="replace")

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
    return out.decode(errors="replace")

# Register Worker 1001 (4 cores, 2048 MB, 1 GPU) and Worker 1002 (8 cores, 8192 MB, 0 GPU)
# matching the spec Section 3 example session (page 7).
w1 = socket.create_connection(("127.0.0.1", port), timeout=3)
w1.sendall(frame("REGISTER_WORKER", "cores=4 ram=2048 gpu=1"))
check(recv_frame(w1) == ("REGISTER_OK", "1001"), "Worker 1001 registered (4 cores, 2048MB RAM, 1 GPU)")

w2 = socket.create_connection(("127.0.0.1", port), timeout=3)
w2.sendall(frame("REGISTER_WORKER", "cores=8 ram=8192 gpu=0"))
check(recv_frame(w2) == ("REGISTER_OK", "1002"), "Worker 1002 registered (8 cores, 8192MB RAM, 0 GPU)")

# Drive ./client using UDP discovery only (no fallback IP/port) and interactive login as 'lordz'
c = subprocess.Popen(
    ["./client", "-discovery-port", str(dport)],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    bufsize=0,
)
out = drain_proc(c, 0.7)
check("[Client] Connected to Scheduler." in out and "Username:" in out,
      "client discovers scheduler via UDP and prompts for username")

c.stdin.write(b"bad user!\n")
out_bad = drain_proc(c, 0.3)
check("Invalid username" in out_bad, "client rejects invalid username and re-prompts")

c.stdin.write(b"lordz\n")
out_login = drain_proc(c, 0.5)
check("Logged in as lordz." in out_login and "client>" in out_login,
      "client logs in as lordz and shows client> prompt")

# Section 3 example session: nodes
c.stdin.write(b"nodes\n")
out_nodes = drain_proc(c, 0.5)
check("--- Cluster Status ---" in out_nodes
      and "1001" in out_nodes and "4 / 4" in out_nodes and "2048 / 2048" in out_nodes and "1 / 1" in out_nodes
      and "1002" in out_nodes and "8 / 8" in out_nodes and "8192 / 8192" in out_nodes and "0 / 0" in out_nodes,
      "client 'nodes' output matches spec Section 3 table layout")

# Section 3 example session: submit & status
c.stdin.write(b"submit ./tests/progs/hello -cores 2 -ram 1024 -time 10 -prio 1\n")
out_sub1 = drain_proc(c, 0.5)
check("[Client] Job submitted." in out_sub1 and "[Client] Job ID assigned: 1" in out_sub1,
      "client submits Job 1 and displays assigned ID 1")

c.stdin.write(b"status 1\n")
out_st1 = drain_proc(c, 0.5)
check("[Job 1] Status:" in out_st1 and "[Job 1] User: lordz" in out_st1 and "[Job 1] Assigned to:" in out_st1,
      "client 'status 1' shows state, owner lordz, and assigned worker")

# Bare PATH command submit (Job 2) and invalid PATH command rejection
c.stdin.write(b"submit ls -cores 1 -ram 100 -time 5 -prio 2\n")
out_sub2 = drain_proc(c, 0.5)
check("[Client] Job ID assigned: 2" in out_sub2, "client submits bare PATH command 'ls' as Job 2")

c.stdin.write(b"submit nosuchcmd_m1_xyz -cores 1 -ram 100 -time 5 -prio 2\n")
out_sub_bad = drain_proc(c, 0.5)
check("Submit rejected" in out_sub_bad and "not found in PATH" in out_sub_bad,
      "scheduler rejects nonexistent bare PATH command at submit time")

# Section 5A example session (page 11): infinite_loop -cores 1 -ram 100 -time 3 -prio 2
c.stdin.write(b"submit ./tests/progs/infinite_loop -cores 1 -ram 100 -time 3 -prio 2\n")
out_sub3 = drain_proc(c, 0.5)
check("[Client] Job ID assigned: 3" in out_sub3,
      "client submits './tests/progs/infinite_loop -cores 1 -ram 100 -time 3 -prio 2' as Job 3")

# Report Job 1 COMPLETED and Job 3 FAILED with wall-clock timeout while client sits idle at prompt
w1.sendall(frame("JOB_DONE", "id=1 state=COMPLETED exit=0 sig=0 peak_rss_kb=420 cpu_ms=5 faults=2\n"))
out_ev1 = drain_proc(c, 0.5)
check("[Event] Job 1 COMPLETED successfully." in out_ev1,
      "idle client receives '[Event] Job 1 COMPLETED successfully.'")

w1.sendall(frame("JOB_DONE", "id=3 state=FAILED exit=-1 sig=9 peak_rss_kb=512 cpu_ms=3000 faults=10\nWall-clock timeout exceeded (3s limit)"))
out_ev3 = drain_proc(c, 0.5)
check("[Event] Job 3 FAILED. Reason: Wall-clock timeout exceeded (3s limit)." in out_ev3,
      "idle client receives '[Event] Job 3 FAILED. Reason: Wall-clock timeout exceeded (3s limit).'")

c.stdin.write(b"status 3\n")
out_st3 = drain_proc(c, 0.5)
check("[Job 3] Status: FAILED" in out_st3
      and "[Job 3] Assigned to: Worker 1001" in out_st3
      and "[Job 3] Reason: Wall-clock timeout exceeded (3s limit)" in out_st3,
      "client 'status 3' shows FAILED state, Worker 1001, and timeout reason")

c.stdin.write(b"exit\n")
drain_proc(c, 0.3)
if c.poll() is None:
    c.kill()
w1.close()
w2.close()
sys.exit(1 if failures else 0)
PYEOF

kill "$SCHED_PID" 2>/dev/null || true
wait "$SCHED_PID" 2>/dev/null || true
SCHED_PID=""

SCHED_FINAL="$(cat "$SCHED_LOG")"
check_contains "$SCHED_FINAL" "[SCHEDULER] Worker 1001 connected. Cores: 4, RAM: 2048MB, GPU: 1" \
    "scheduler logs Worker 1001 connection capacity"
check_contains "$SCHED_FINAL" "[SCHEDULER] Job 1 SUBMITTED by lordz" \
    "scheduler logs Job 1 submission naming user lordz"
check_contains "$SCHED_FINAL" "COMPLETED (Worker 1001, exit 0)" \
    "scheduler logs Job 1 transition to COMPLETED"
check_contains "$SCHED_FINAL" "FAILED (Worker 1001, Reason: Wall-clock timeout exceeded (3s limit))" \
    "scheduler logs Job 3 transition to FAILED with timeout reason"
check_contains "$SCHED_FINAL" "[SCHEDULER] Shutting down." \
    "scheduler shuts down cleanly on SIGTERM"

echo ""
echo "=== 5. Protocol, bounded queue (1024 / QUEUE_FULL), and client unit suites ==="
python3 tests/sched_day2.py >/dev/null
ok "tests/sched_day2.py (1024 bounded queue, QUEUE_FULL, non-blocking status/nodes, events)"
python3 tests/drive_client.py --unit >/dev/null
ok "tests/drive_client.py --unit (same-name 'kg' logins, logs -f, Ctrl+C handling)"

echo ""
if [[ "$FAIL_COUNT" -eq 0 ]]; then
    echo "M1 CHECK PASSED ($PASS_COUNT checks succeeded)"
    exit 0
else
    echo "M1 CHECK FAILED ($FAIL_COUNT failed, $PASS_COUNT passed)"
    exit 1
fi
