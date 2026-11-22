CC      = gcc
CFLAGS  = -Wall -Wextra -g -pthread -Icommon -Isrc_client
HDRS    = $(wildcard common/*.h src_client/*.h src_scheduler/*.h src_worker/*.h)
COMMON  = common/net.o common/log.o common/discovery.o
CLIENT  = src_client/main.o src_client/conn.o src_client/commands.o src_client/display.o
SCHED   = src_scheduler/main.o src_scheduler/loop.o src_scheduler/jobs.o src_scheduler/workers.o \
          src_scheduler/cache.o src_scheduler/conn.o src_scheduler/handlers.o
WORKER_OBJS = src_worker/main.o src_worker/sysinfo.o src_worker/admin.o src_worker/cache.o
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

%.o: %.c $(HDRS)
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f */*.o scheduler client fake_scheduler worker $(PROGS)

.PHONY: all progs clean
