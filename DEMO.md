# Demo script

About 20 minutes. Run it once as a team before the evaluation (PLAN.md, Day 12).
Two Linux laptops and Pavan's Mac on the hotspot. Everything runs under `sudo`,
and every program gets `-discovery-port 6890`.

| Who drives | Laptop | Runs |
|---|---|---|
| Hitesh | A (Linux) | `scheduler`, client `alice` |
| Sindhu | B (Linux) | worker 1, client `bob` |
| Pavan | C (macOS) | worker 2 |

Before starting: `git pull && make clean && make` on every laptop, `sudo rm -rf /tmp/osn_job_*`,
and on each worker laptop `export OSN_CACHE_DIR=$PWD/cache`.

## 1. Start-up and discovery (§2A, §2B, §2C, §7) · Hitesh, Pavan

```bash
A$ sudo ./scheduler 8080 PRIORITY -discovery-port 6890
B$ sudo ./worker -cores 2 -ram 2048 -discovery-port 6890      # found over UDP, no IP given
C$ sudo ./worker -cores 2 -ram 2048 -discovery-port 6890
A$ ./client -user alice -discovery-port 6890
alice> nodes
```

Point out: workers get IDs from 1001, `-cores`/`-ram` clamped with a warning if too large,
`[HH:MM:SS] [SCHEDULER]` log lines.

## 2. Running jobs, isolation, limits, diagnosis (§3, §5A, §5B, §5E) · Pavan

```text
alice> submit ./tests/progs/hello -cores 1 -ram 128 -time 10 -prio 2
alice> submit ls -cores 1 -ram 128 -time 10 -prio 2          # bare PATH command
alice> submit nosuchcmd -cores 1 -ram 128 -time 10 -prio 2   # rejected at submit
alice> submit ./tests/progs/writes_home -cores 1 -ram 128 -time 10 -prio 2
alice> logs <id>                                             # "Permission denied": runs as nobody
alice> submit ./tests/progs/infinite_loop -cores 1 -ram 128 -time 3 -prio 2
alice> submit ./tests/progs/mem_leak -cores 1 -ram 64 -time 20 -prio 2
alice> submit ./tests/progs/segfault -cores 1 -ram 128 -time 10 -prio 2
alice> submit ./tests/progs/fpe -cores 1 -ram 128 -time 10 -prio 2
alice> status <id>                                           # for each: reason, exit code / signal
```

Expected: "Wall-clock timeout exceeded (3s limit)", a memory-limit kill, SIGSEGV, SIGFPE.

## 3. Scheduling order and aging (§4A, §4B, §4D) · Hitesh

```text
alice> submit ./tests/progs/sleeper -cores 2 -ram 256 -time 60 -prio 3    # fill worker 1
alice> submit ./tests/progs/sleeper -cores 2 -ram 256 -time 60 -prio 3    # fill worker 2
alice> submit ./tests/progs/hello -cores 1 -ram 128 -time 10 -prio 3
alice> submit ./tests/progs/hello -cores 1 -ram 128 -time 10 -prio 2
alice> status <prio-3 id>                                    # wait 10 s: "(effective 2)"
```

Point out on the scheduler: the priority-2 job is ordered first, aging raises the waiting
job once every 10 s, and the "chosen over" line shows the load-aware choice. `status` and `nodes`
answer at once while the pass runs. QUEUE_FULL at 1024 is covered by `tests/sched_day2.py`.

## 4. Streaming logs and cancel (§6, §5C) · Sindhu

```text
alice> submit ./tests/progs/sleeper -cores 1 -ram 128 -time 60 -prio 2
alice> logs <id> -f              # live output; Ctrl+C sends LOGS_STOP
alice> cancel <id>               # event: RUNNING -> CANCELLED (requested by alice)
```

## 5. Heartbeats and fault tolerance (§4C, §3 warnings) · Hitesh, Pavan

```text
alice> submit ./tests/progs/checkpoint_counter -cores 1 -ram 256 -time 120 -prio 2
C$ kill -STOP <worker pid>       # SUSPECTED after 2 s, alice gets a warning
C$ kill -CONT <worker pid>       # back to ALIVE
C$ kill -9 <worker pid>          # DEAD after about 6 s: RUNNING -> LOST -> QUEUED, attempt 2 / 3
alice> status <id>               # runs on worker 1, resumed from its checkpoint (§14)
```

Restart Pavan's worker: it registers with a new ID.

## 6. Dependencies and groups (§8) · Sindhu

```text
alice> submit ./tests/progs/sleeper -cores 1 -ram 128 -time 30 -prio 2 -group 1
alice> submit ./tests/progs/sleeper -cores 1 -ram 128 -time 30 -prio 2 -group 1
alice> submit ./tests/progs/hello -cores 1 -ram 128 -time 10 -prio 2 -depends-on g1   # WAITING
alice> submit ./tests/progs/hello -cores 1 -ram 128 -time 10 -prio 2 -depends-on 99   # rejected
```

Then cancel one group member and show the dependent cancelled in cascade.

## 7. Preemption (§10) · Hitesh

```text
alice> submit ./tests/progs/sleeper -cores 2 -ram 256 -time 60 -prio 3 -preemptible
alice> submit ./tests/progs/sleeper -cores 2 -ram 256 -time 60 -prio 3 -preemptible
alice> submit ./tests/progs/hello -cores 2 -ram 128 -time 10 -prio 1
```

Expected: only the newest lowest-priority victim is killed, it goes back to QUEUED with no attempt
used, and its room is held until the priority-1 job starts.

## 8. Fair share (§11) · Hitesh

```text
A$ ./client -user alice ...   alice> three `-cores 1 -prio 2` sleepers (3 of 4 cores)
alice> one more sleeper          # stays QUEUED although a core is free
B$ ./client -user bob ...     bob>   submit ./tests/progs/hello -cores 1 -ram 128 -time 10 -prio 2
```

Expected: alice holds more than 50% of the non-DEAD cores, so the scheduler logs one skip line for
her fourth job each pass, and bob's job takes the free core.

## 9. Draining (§9) · Pavan

Type `drain` in a worker terminal (or press Ctrl+C): `nodes` shows DRAINING, it takes no new jobs,
finishes the ones it has and exits. Its jobs are not rescued.

## 10. Executable caching (§13) · Pavan

Submit the same binary twice: the second ASSIGN says "already has". Restart a worker with
`OSN_CACHE_SIZE_MB=2` and submit A, B, A, C: B is evicted, the scheduler logs the tiebreak reason.

## 11. Cron (§12) · Sindhu

```text
alice> submit ./tests/progs/hello -cores 1 -ram 128 -time 10 -prio 2 -every 10
alice> crons                     # "Cron 1 injected Job N (run #k)" events every 10 s
alice> cancel-cron 1
```

## 12. Checkpoints and migration (§14) · Sindhu

```text
alice> submit ./tests/progs/checkpoint_counter -cores 1 -ram 256 -time 120 -prio 2
alice> status <id>               # Checkpoint: #N, size, age
alice> migrate <id>              # SIGTERM, last checkpoint saved, QUEUED with no attempt used
alice> logs <id>                 # "resumed from checkpoint at step N/20" on the other worker
```

## If something goes wrong

The same scenarios run unattended: `make all m1_check m2_check && ./m1_check && ./m2_check`,
`python3 tests/sched_day8.py` (drain, reconnect, preemption) and `python3 tests/m4_check.py`
(migrate and dead worker). README "Running Tests" lists them all.
