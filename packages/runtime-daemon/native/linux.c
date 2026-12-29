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
#include <stdlib.h>
#include <string.h>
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

static ssize_t read_byte(int fd, char *byte) {
    ssize_t n;
    do { n = read(fd, byte, 1); } while (n < 0 && errno == EINTR);
    return n;
}

static ssize_t write_byte(int fd, char byte) {
    ssize_t n;
    do { n = write(fd, &byte, 1); } while (n < 0 && errno == EINTR);
    return n;
}

static unsigned long long process_creation(pid_t pid) {
    char path[64], line[4096];
    snprintf(path, sizeof(path), "/proc/%d/stat", pid);
    FILE *stat = fopen(path, "r");
    if (!stat) return 0;
    char *result = fgets(line, sizeof(line), stat);
    fclose(stat);
    if (!result) return 0;
    char *name_end = strrchr(line, ')');
    if (!name_end) return 0;
    char *state = NULL;
    char *field = strtok_r(name_end + 1, " ", &state);
    for (int position = 3; field && position < 22; position++)
        field = strtok_r(NULL, " ", &state);
    return field ? strtoull(field, NULL, 10) : 0;
}

static int save_evidence(int dir, int proof, const char *id,
    const char *pending, const char *empty, pid_t pid, unsigned long long created) {
    if (proof < 0) return 0;
    if (created == 0 || dprintf(proof, "v1 %s %d %llu\n", id, pid, created) < 0 ||
        fsync(proof) != 0 || renameat2(dir, pending, dir, empty, RENAME_NOREPLACE) != 0 ||
        fsync(dir) != 0) return -1;
    return 0;
}

int main(int argc, char **argv) {
    if (argc < 2 || prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0)
        return 2;
    int business = strcmp(argv[1], "--business") == 0;
    int mode = 1 + business;
    if (argc <= mode) return 2;
    int proved = strcmp(argv[mode], "--proved") == 0;
    int held = proved || strcmp(argv[mode], "--held") == 0;
    int command = mode + (proved ? 3 : held ? 1 : 0);
    if (business && (!held || fcntl(3, F_GETFD) < 0 ||
        fcntl(4, F_GETFD) < 0 || fcntl(5, F_GETFD) < 0)) return 2;
    int dir = -1, proof = -1;
    char pending[48], empty[48];
    int setup[2], gate[2];
    if (argc <= command || pipe2(setup, O_CLOEXEC) != 0 ||
        (held && pipe2(gate, O_CLOEXEC) != 0)) return 2;
    if (proved) {
        const char *id = argv[mode + 2];
        if (strlen(id) != 36 || strspn(id, "0123456789abcdef-") != 36) return 2;
        snprintf(pending, sizeof(pending), "%s.pending", id);
        snprintf(empty, sizeof(empty), "%s.empty", id);
        dir = open(argv[mode + 1], O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        if (dir < 0) return 2;
        proof = openat(dir, pending, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
        if (proof < 0) return 2;
    }
    pid_t leader = fork();
    if (leader < 0) return 2;
    if (leader == 0) {
        int nil = business ? -1 : open("/dev/null", O_RDWR);
        close(setup[0]);
        if (proved) {
            close(proof);
            close(dir);
        }
        if (held) close(gate[1]);
        if ((business || nil >= 0) && setpgid(0, 0) == 0 && contain_group() == 0 &&
            dup2(business ? 3 : nil, 0) >= 0 && dup2(business ? 4 : nil, 1) >= 0 &&
            dup2(business ? 5 : nil, 2) >= 0) {
            if (business) {
                close(3);
                close(4);
                close(5);
            } else close(nil);
            if (held) {
                char release;
                if (write_byte(setup[1], 'H') != 1) _exit(2);
                if (read_byte(gate[0], &release) != 1 || release != 'G') _exit(0);
                close(gate[0]);
            }
            if (business) {
                close(3);
                close(4);
                close(5);
            }
            execv(argv[command], argv + command);
        }
        if (write_byte(setup[1], '!') != 1) _exit(1);
        _exit(2);
    }
    close(setup[1]);
    signal(SIGPIPE, SIG_IGN);
    char ch;
    ssize_t status = read_byte(setup[0], &ch);
    unsigned long long created = 0;
    if (held) {
        close(gate[0]);
        if (status == 1 && ch == 'H') {
            created = process_creation(leader);
            if (created == 0 || printf("held %d %llu\n", leader, created) < 0 ||
                fflush(stdout) == EOF || read_byte(STDIN_FILENO, &ch) != 1 || ch != 'G') {
                close(gate[1]);
                int exit_status;
                pid_t waited;
                do { waited = waitpid(leader, &exit_status, 0); } while (waited < 0 && errno == EINTR);
                if (waited != leader || !WIFEXITED(exit_status) || WEXITSTATUS(exit_status) != 0 ||
                    save_evidence(dir, proof, proved ? argv[mode + 2] : NULL,
                        pending, empty, leader, created) != 0) return 2;
                return puts("empty") == EOF || fflush(stdout) == EOF ? 2 : 0;
            }
            status = write_byte(gate[1], 'G') == 1 ? read_byte(setup[0], &ch) : -1;
        } else {
            status = -1;
        }
        close(gate[1]);
    }
    close(setup[0]);
    if (status != 0) {
        (void)kill(leader, SIGKILL);
        (void)waitpid(leader, NULL, 0);
        return 2;
    }
    if (puts("ready") == EOF || fflush(stdout) == EOF) {
        (void)kill(-leader, SIGKILL);
    }
    long long terminate = 0;
    long long deadline = 0;
    int fd = STDIN_FILENO;
    int leader_done = 0;
    int leader_status = 0;
    int sent_term = 0;
    int sent_kill = 0;
    for (;;) {
        pid_t finished;
        do {
            int child_status;
            finished = waitpid(-1, &child_status, WNOHANG);
            if (finished == leader) {
                leader_done = 1;
                leader_status = child_status;
            }
        } while (finished > 0);
        if (finished < 0 && errno == ECHILD) {
            if (save_evidence(dir, proof, proved ? argv[mode + 2] : NULL,
                pending, empty, leader, created) != 0) return 2;
            if (business) {
                if (!leader_done) return 2;
                int exit_code = WIFEXITED(leader_status)
                    ? WEXITSTATUS(leader_status) : -WTERMSIG(leader_status);
                int stopped = (sent_term && exit_code == -SIGTERM) ||
                    (sent_kill && exit_code == -SIGKILL);
                if (printf("%s %d\n", stopped ? "stopped" : "exit", exit_code) < 0) return 2;
            }
            if (puts("empty") == EOF || fflush(stdout) == EOF) return 2;
            return 0;
        }
        long long now = millis();
        if (!deadline && (leader_done || (terminate && now >= terminate))) {
            if (kill(-leader, SIGKILL) == 0) sent_kill = !leader_done;
            else if (errno != ESRCH) return 2;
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
                if (kill(-leader, SIGTERM) == 0) sent_term = !leader_done;
                terminate = millis() + 3000;
            } else if (n < 0 && errno != EINTR) {
                fd = -1;
                terminate = millis();
            }
        }
    }
}
