CC      = gcc
# Sanitizer build (Day 11): make clean && make SAN="-fsanitize=address,undefined -fno-omit-frame-pointer"
SAN     =
CFLAGS  = -Wall -Wextra -g -pthread -Icommon -Isrc_client $(SAN)
HDRS    = $(wildcard common/*.h src_client/*.h src_scheduler/*.h src_worker/*.h)
COMMON  = common/net.o common/log.o common/discovery.o common/sha256.o
CLIENT  = src_client/main.o src_client/conn.o src_client/commands.o src_client/display.o
SCHED   = src_scheduler/main.o src_scheduler/loop.o src_scheduler/jobs.o src_scheduler/workers.o \
          src_scheduler/cache.o src_scheduler/conn.o src_scheduler/handlers.o src_scheduler/pass.o \
          src_scheduler/logbuf.o src_scheduler/preempt.o src_scheduler/deps.o src_scheduler/cron.o src_scheduler/ckpt.o
WORKER_OBJS = src_worker/main.o src_worker/sysinfo.o src_worker/admin.o src_worker/cache.o \
              src_worker/exec.o src_worker/monitor.o src_worker/telemetry.o src_worker/ckpt.o
PROGS   = tests/progs/hello tests/progs/infinite_loop tests/progs/sleeper tests/progs/mem_leak \
          tests/progs/segfault tests/progs/fpe tests/progs/writes_home tests/progs/checkpoint_counter \
          tests/progs/ignore_term

# Executables must be named exactly: scheduler, worker, client (spec Sec 2/3).
all: scheduler client worker progs

progs: $(PROGS)

tests/progs/%: tests/progs/%.c
	$(CC) -Wall -Wextra -g -o $@ $<

scheduler: $(SCHED) $(COMMON)
	$(CC) $(CFLAGS) -o $@ $^

client: $(CLIENT) $(COMMON)
	$(CC) $(CFLAGS) -o $@ $^

fake_scheduler: tests/fake_scheduler.o $(COMMON)
	$(CC) $(CFLAGS) -o $@ $^

worker: $(WORKER_OBJS) $(COMMON)
	$(CC) $(CFLAGS) -o $@ $^

# Job runner unit test (§5A/§5B): ./exec_test, or sudo ./exec_test for the privilege drop.
exec_test: tests/exec_test.o src_worker/cache.o src_worker/ckpt.o src_worker/exec.o src_worker/telemetry.o $(COMMON)
	$(CC) $(CFLAGS) -o $@ $^

tests/exec_test.o: tests/exec_test.c $(HDRS)
	$(CC) $(CFLAGS) -Isrc_worker -c -o $@ $<

# Milestone 1 end-to-end integration check in C: make m1_check && ./m1_check
m1_check: tests/m1_check.o $(COMMON) | all
	$(CC) $(CFLAGS) -o $@ tests/m1_check.o $(COMMON)

# Streaming logs (§6) test in C: make logs_test && ./logs_test
logs_test: tests/logs_test.o $(COMMON) | all
	$(CC) $(CFLAGS) -o $@ tests/logs_test.o $(COMMON)

# Cancellation (§5C) & worker warnings (§3, §4C) test in C: make cancel_test && ./cancel_test
cancel_test: tests/cancel_test.o $(COMMON) | all
	$(CC) $(CFLAGS) -o $@ tests/cancel_test.o $(COMMON)

# Milestone 2 end-to-end integration & fault-injection check in C: make m2_check && ./m2_check
m2_check: tests/m2_check.o $(COMMON) | all
	$(CC) $(CFLAGS) -o $@ tests/m2_check.o $(COMMON)

# Job dependencies & groups (§8) test in C: make deps_test && ./deps_test
deps_test: tests/deps_test.o $(COMMON) | all
	$(CC) $(CFLAGS) -o $@ tests/deps_test.o $(COMMON)

# Recurring (cron) jobs (§12) test in C: make cron_test && ./cron_test
cron_test: tests/cron_test.o $(COMMON) | all
	$(CC) $(CFLAGS) -o $@ tests/cron_test.o $(COMMON)

%.o: %.c $(HDRS)
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f */*.o scheduler client fake_scheduler worker exec_test m1_check logs_test cancel_test m2_check deps_test cron_test $(PROGS)
	rm -rf tests/progs/*.dSYM *.dSYM   # macOS: -g on a one-step compile+link

.PHONY: all progs clean
