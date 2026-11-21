/* Cooperative checkpointing job for testing live migration and fault recovery (§14).
 *
 * Reads and writes $OSN_CHECKPOINT_DIR/state atomically via a temporary file
 * and rename(). Handles SIGTERM during migration by saving one final checkpoint
 * before exiting. */
#include <errno.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static volatile sig_atomic_t g_sigterm = 0;

static void on_sigterm(int sig) {
    (void)sig;
    g_sigterm = 1;
}

static int load_checkpoint(const char *dir, int *step_out) {
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/state", dir);
    FILE *fp = fopen(path, "r");
    if (!fp) return -1;
    int val = 0;
    if (fscanf(fp, "%d", &val) != 1) {
        fclose(fp);
        return -1;
    }
    fclose(fp);
    *step_out = val;
    return 0;
}

static int save_checkpoint(const char *dir, int step) {
    char tmp[PATH_MAX], dst[PATH_MAX];
    snprintf(tmp, sizeof tmp, "%s/state.tmp", dir);
    snprintf(dst, sizeof dst, "%s/state", dir);

    FILE *fp = fopen(tmp, "w");
    if (!fp) return -1;
    fprintf(fp, "%d\n", step);
    fflush(fp);
    fsync(fileno(fp));
    fclose(fp);

    return rename(tmp, dst);
}

static void sleep_interruptible_1s(void) {
    struct timespec ts = { 0, 100 * 1000 * 1000L }; /* 100 ms */
    for (int i = 0; i < 10 && !g_sigterm; i++) {
        nanosleep(&ts, NULL);
    }
}

int main(int argc, char **argv) {
    int target = (argc > 1 && atoi(argv[1]) > 0) ? atoi(argv[1]) : 20;
    const char *dir = getenv("OSN_CHECKPOINT_DIR");
    if (!dir || !dir[0]) {
        dir = "./checkpoint";
        (void)mkdir(dir, 0755);
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigterm;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);

    int step = 0;
    if (load_checkpoint(dir, &step) == 0) {
        printf("checkpoint_counter: resumed from checkpoint at step %d/%d\n", step, target);
    } else {
        printf("checkpoint_counter: starting from scratch (0/%d)\n", target);
    }
    fflush(stdout);

    while (step < target) {
        sleep_interruptible_1s();
        if (g_sigterm) {
            if (save_checkpoint(dir, step) == 0) {
                printf("checkpoint_counter: caught SIGTERM, saved final checkpoint at step %d/%d\n",
                       step, target);
            }
            fflush(stdout);
            return 0;
        }
        step++;
        if (save_checkpoint(dir, step) < 0) {
            fprintf(stderr, "checkpoint_counter: failed to save checkpoint in %s: %s\n",
                    dir, strerror(errno));
            fflush(stderr);
        } else {
            printf("checkpoint_counter: step %d/%d (checkpoint saved)\n", step, target);
            fflush(stdout);
        }
    }

    printf("checkpoint_counter: completed (%d/%d)\n", step, target);
    fflush(stdout);
    return 0;
}
