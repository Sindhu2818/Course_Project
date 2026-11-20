#ifndef DISCOVERY_H
#define DISCOVERY_H
#include <signal.h>
#include <stddef.h>

/* Client / worker side: broadcast a UDP request, wait up to 2 s, retry 3 times.
 * Returns 0 and fills ip_out + *tcp_port_out on success, -1 if nobody answered
 * (caller then uses its command-line fallback address). */
int discover_scheduler(int discovery_port, char *ip_out, size_t ip_len, int *tcp_port_out);
int discover_scheduler_ex(int discovery_port, char *ip_out, size_t ip_len, int *tcp_port_out,
                          const volatile sig_atomic_t *stop);

/* Scheduler side: bind the UDP port (SO_REUSEADDR + SO_REUSEPORT) and answer
 * requests from a background thread. Returns 0 ok, -1 if the bind failed. */
int discovery_start_responder(int discovery_port, int tcp_port);

#endif
