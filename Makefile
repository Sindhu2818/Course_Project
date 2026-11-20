CC      = gcc
CFLAGS  = -Wall -Wextra -g -pthread -Icommon -Isrc_client
HDRS    = $(wildcard common/*.h src_client/*.h)
COMMON  = common/net.o common/log.o common/discovery.o
CLIENT  = src_client/main.o src_client/conn.o src_client/commands.o src_client/display.o

# Executables must be named exactly: scheduler, worker, client (spec Sec 2/3).
# A and B: add your own targets below, reusing $(COMMON).
all: client fake_scheduler

client: $(CLIENT) $(COMMON)
	$(CC) $(CFLAGS) -o $@ $^

fake_scheduler: tests/fake_scheduler.o $(COMMON)
	$(CC) $(CFLAGS) -o $@ $^

%.o: %.c $(HDRS)
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f */*.o client fake_scheduler
