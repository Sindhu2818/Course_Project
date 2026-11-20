#ifndef LOG_H
#define LOG_H
/* The ONE logging function for all three programs (Sec 7).
 * Output: [HH:MM:SS] [<tag>] <message>
 * tag examples: "SCHEDULER", "WORKER 1001" (build it with snprintf). Thread-safe. */
void log_line(const char *tag, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
#endif
