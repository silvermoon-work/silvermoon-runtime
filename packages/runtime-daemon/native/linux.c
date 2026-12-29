#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <linux/audit.h>
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <poll.h>
#include <signal.h>
#include <stddef.h>
#include <stdio.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static long long millis(void) {
    struct timespec time;
    if (clock_gettime(CLOCK_MONOTONIC, &time) != 0) _exit(2);
    return (long long)time.tv_sec * 1000 + time.tv_nsec / 1000000;
}

static int contain_group(void) {
#if defined(__x86_64__)
    const unsigned arch = AUDIT_ARCH_X86_64;
#elif defined(__aarch64__)
    const unsigned arch = AUDIT_ARCH_AARCH64;
#else
    return -1;
#endif
    struct sock_filter filter[] = {
        BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, arch)),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, arch, 1, 0),
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_KILL_PROCESS),
        BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, nr)),
        BPF_JUMP(BPF_JMP | BPF_JSET | BPF_K, 0x40000000, 2, 0),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, SYS_setsid, 1, 0),
        BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, SYS_setpgid, 0, 1),
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | EPERM),
        BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),
    };
    struct sock_fprog program = { sizeof(filter) / sizeof(filter[0]), filter };
    return prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 ||
        prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &program) != 0 ? -1 : 0;
}

int main(int argc, char **argv) {
    if (argc < 2 || prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0)
        return 2;
    int setup[2];
    if (pipe2(setup, O_CLOEXEC) != 0) return 2;
    pid_t leader = fork();
    if (leader < 0) return 2;
    if (leader == 0) {
        int nil = open("/dev/null", O_RDWR);
        close(setup[0]);
        if (nil >= 0 && setpgid(0, 0) == 0 && contain_group() == 0 &&
            dup2(nil, 0) >= 0 && dup2(nil, 1) >= 0 && dup2(nil, 2) >= 0) {
            close(nil);
            execv(argv[1], argv + 1);
        }
        ssize_t written;
        do {
            written = write(setup[1], "!", 1);
        } while (written < 0 && errno == EINTR);
        if (written != 1) _exit(1);
        _exit(2);
    }
    close(setup[1]);
    char ch;
    ssize_t status;
    do { status = read(setup[0], &ch, 1); } while (status < 0 && errno == EINTR);
    close(setup[0]);
    if (status != 0) {
        (void)kill(leader, SIGKILL);
        (void)waitpid(leader, NULL, 0);
        return 2;
    }
    signal(SIGPIPE, SIG_IGN);
    if (puts("ready") == EOF || fflush(stdout) == EOF) {
        (void)kill(-leader, SIGKILL);
    }
    long long terminate = 0;
    long long deadline = 0;
    int fd = STDIN_FILENO;
    int leader_done = 0;
    for (;;) {
        pid_t finished;
        do {
            finished = waitpid(-1, NULL, WNOHANG);
            if (finished == leader) leader_done = 1;
        } while (finished > 0);
        if (finished < 0 && errno == ECHILD) {
            if (puts("empty") == EOF || fflush(stdout) == EOF) return 2;
            return 0;
        }
        long long now = millis();
        if (!deadline && (leader_done || (terminate && now >= terminate))) {
            if (kill(-leader, SIGKILL) < 0 && errno != ESRCH) return 2;
            deadline = now + 5000;
        }
        if (deadline && now >= deadline) return 2;
        struct pollfd control = { fd, POLLIN | POLLHUP, 0 };
        int pending = poll(&control, 1, 25);
        if (pending < 0 && errno != EINTR) return 2;
        if (pending > 0) {
            ssize_t n = read(fd, &ch, 1);
            if (n == 0 || (control.revents & POLLHUP)) {
                fd = -1;
                terminate = millis();
            } else if (n == 1 && ch == 'C' && !terminate) {
                (void)kill(-leader, SIGTERM);
                terminate = millis() + 3000;
            } else if (n < 0 && errno != EINTR) {
                fd = -1;
                terminate = millis();
            }
        }
    }
}
