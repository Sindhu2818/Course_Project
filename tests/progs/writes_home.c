/* Tests privilege dropping to `nobody` and working-directory isolation (§5A).
 * Under sudo, writing inside the job's working directory (/tmp/osn_job_<id>)
 * succeeds, while writing to the user's home directory fails with
 * "Permission denied". */
#include <errno.h>
#include <limits.h>
#include <pwd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static void resolve_target(int argc, char **argv, char *out, size_t cap) {
    if (argc > 1 && argv[1][0]) {
        snprintf(out, cap, "%s", argv[1]);
        return;
    }
    const char *sudo_user = getenv("SUDO_USER");
    if (sudo_user && sudo_user[0]) {
        struct passwd *pw = getpwnam(sudo_user);
        if (pw && pw->pw_dir && pw->pw_dir[0]) {
            snprintf(out, cap, "%s/osn_forbidden_write.txt", pw->pw_dir);
            return;
        }
    }
    const char *home = getenv("HOME");
    if (home && home[0] && strcmp(home, "/") != 0) {
        snprintf(out, cap, "%s/osn_forbidden_write.txt", home);
        return;
    }
    snprintf(out, cap, "/etc/osn_forbidden_write.txt");
}

int main(int argc, char **argv) {
    /* 1. Verify the job's own working directory is writable. */
    FILE *local = fopen("local_scratch.txt", "w");
    if (!local) {
        fprintf(stderr, "writes_home: cannot write to working directory: %s\n", strerror(errno));
        return 2;
    }
    fputs("ok\n", local);
    fclose(local);
    unlink("local_scratch.txt");

    /* 2. Attempt an unauthorized write outside the job directory. */
    char target[PATH_MAX];
    resolve_target(argc, argv, target, sizeof target);

    FILE *fp = fopen(target, "w");
    if (!fp) {
        fprintf(stderr, "writes_home: %s: %s\n", target, strerror(errno));
        fflush(stderr);
        return 1;
    }

    /* Clean up if the worker was run without sudo (no privilege drop). */
    fclose(fp);
    unlink(target);
    printf("writes_home: WARNING: write to %s succeeded (not running under sudo/nobody)\n", target);
    fflush(stdout);
    return 0;
}
