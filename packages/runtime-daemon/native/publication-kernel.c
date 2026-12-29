#define _POSIX_C_SOURCE 200809L
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/prctl.h>
#include <unistd.h>

int main(int argc, char **argv) {
    const char *path = getenv("SM_PUBLICATION_KERNEL");
    const char *owner = getenv("SM_PUBLICATION_OWNER");
    char *end;
    if (argc < 1 || !path || path[0] != '/' || !owner) return 2;
    long expected = strtol(owner, &end, 10);
    if (*end || expected <= 1 || getppid() != expected ||
        prctl(PR_SET_PDEATHSIG, (unsigned long)SIGKILL, 0UL, 0UL, 0UL) < 0 ||
        getppid() != expected) return 2;
    argv[0] = (char *)path;
    execv(path, argv);
    perror("publication kernel");
    return 2;
}
