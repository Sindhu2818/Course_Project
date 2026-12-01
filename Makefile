CC      = gcc
CFLAGS  = -Wall -Wextra -g -pthread -Icommon -Isrc_client
HDRS    = $(wildcard common/*.h src_client/*.h src_scheduler/*.h src_worker/*.h)
COMMON  = common/net.o common/log.o common/discovery.o
CLIENT  = src_client/main.o src_client/conn.o src_client/commands.o src_client/display.o
SCHED   = src_scheduler/main.o src_scheduler/loop.o src_scheduler/jobs.o src_scheduler/workers.o \
          src_scheduler/cache.o src_scheduler/conn.o src_scheduler/handlers.o src_scheduler/pass.o \
          src_scheduler/logbuf.o
WORKER_OBJS = src_worker/main.o src_worker/sysinfo.o src_worker/admin.o src_worker/cache.o \
              src_worker/exec.o src_worker/monitor.o src_worker/telemetry.o
PROGS   = tests/progs/hello tests/progs/infinite_loop tests/progs/sleeper tests/progs/mem_leak \
          tests/progs/segfault tests/progs/fpe tests/progs/writes_home tests/progs/checkpoint_counter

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
exec_test: tests/exec_test.o src_worker/cache.o src_worker/exec.o src_worker/telemetry.o $(COMMON)
	$(CC) $(CFLAGS) -o $@ $^

tests/exec_test.o: tests/exec_test.c $(HDRS)
	$(CC) $(CFLAGS) -Isrc_worker -c -o $@ $<

# Milestone 1 end-to-end integration check in C: make m1_check && ./m1_check
m1_check: tests/m1_check.o $(COMMON) | all
	$(CC) $(CFLAGS) -o $@ tests/m1_check.o $(COMMON)

# Day 5 streaming logs (§6) test in C: make logs_day5_test && ./logs_day5_test
logs_day5_test: tests/logs_day5_test.o $(COMMON) | all
	$(CC) $(CFLAGS) -o $@ tests/logs_day5_test.o $(COMMON)

%.o: %.c $(HDRS)
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f */*.o scheduler client fake_scheduler worker exec_test m1_check logs_day5_test $(PROGS)
	rm -rf tests/progs/*.dSYM *.dSYM   # macOS: -g on a one-step compile+link

.PHONY: all progs clean
