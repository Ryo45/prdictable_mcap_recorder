#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <linux/aio_abi.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

enum { MIB = 1 << 20, WRITE_BYTES = MIB, TOTAL = 256, MAX_DEPTH = 32 };
static uint64_t now_ns(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) {
        perror("clock_gettime");
        exit(1);
    }
    return (uint64_t)t.tv_sec * UINT64_C(1000000000) + t.tv_nsec;
}
static void check(int valid, const char *what) {
    if (!valid) {
        fprintf(stderr, "%s: %s\n", what, strerror(errno));
        exit(1);
    }
}
static uint64_t random_word(uint64_t *s) {
    uint64_t v = (*s += UINT64_C(0x9e3779b97f4a7c15));
    v = (v ^ (v >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
    v = (v ^ (v >> 27)) * UINT64_C(0x94d049bb133111eb);
    return v ^ (v >> 31);
}
static long reap(aio_context_t ctx, unsigned pending, struct io_event *events) {
    long nr;
    do {
        nr = syscall(SYS_io_getevents, ctx, 1, pending, events, NULL);
    } while (nr < 0 && errno == EINTR);
    check(nr > 0, "io_getevents");
    return nr;
}
static void run_io(int fd, unsigned depth, unsigned chunks_per_sync, unsigned char *payload) {
    aio_context_t ctx = 0;
    check(syscall(SYS_io_setup, depth, &ctx) == 0, "io_setup");
    uint64_t start = now_ns(), io_ns = 0, sync_ns = 0;
    unsigned peak_submitted = 0;
    for (unsigned begin = 0; begin < TOTAL; begin += chunks_per_sync) {
        unsigned end = begin + chunks_per_sync;
        unsigned submitted = begin, completed = begin;
        uint64_t io_start = now_ns();
        while (completed < end) {
            unsigned pending = submitted - completed;
            unsigned room = depth - pending;
            unsigned batch = end - submitted < room ? end - submitted : room;
            if (batch != 0) {
                struct iocb jobs[MAX_DEPTH];
                struct iocb *pointers[MAX_DEPTH];
                for (unsigned i = 0; i < batch; i++) {
                    unsigned index = submitted + i;
                    jobs[i] = (struct iocb) {
                        .aio_data = index,
                        .aio_lio_opcode = IOCB_CMD_PWRITE,
                        .aio_fildes = fd,
                        .aio_buf = (uintptr_t)(payload + (index % MAX_DEPTH) * WRITE_BYTES),
                        .aio_nbytes = WRITE_BYTES,
                        .aio_offset = (uint64_t)index * WRITE_BYTES,
                    };
                    pointers[i] = &jobs[i];
                }
                long n;
                do {
                    n = syscall(SYS_io_submit, ctx, batch, pointers);
                } while (n < 0 && errno == EINTR);
                if (n < 0 && errno == EAGAIN && pending != 0) n = 0;
                check(n >= 0, "io_submit");
                submitted += n;
                pending += n;
                check(pending > 0, "io_submit made no progress");
                if (pending > peak_submitted) peak_submitted = pending;
            }
            struct io_event events[MAX_DEPTH];
            long got = reap(ctx, pending, events);
            for (long i = 0; i < got; i++) {
                if (events[i].res != WRITE_BYTES || events[i].res2 != 0) {
                    errno = events[i].res < 0 ? -events[i].res : EIO;
                    check(0, "short/failed completion");
                }
            }
            completed += got;
        }
        uint64_t sync_start = now_ns();
        io_ns += sync_start - io_start;
        check(fdatasync(fd) == 0, "fdatasync");
        sync_ns += now_ns() - sync_start;
    }
    uint64_t elapsed = now_ns() - start;
    check(syscall(SYS_io_destroy, ctx) == 0, "io_destroy");
    printf("{\"bytes\":%d,\"io_ns\":%" PRIu64 ",\"sync_ns\":%" PRIu64
           ",\"elapsed_ns\":%" PRIu64 ",\"peak_submitted\":%u}\n",
           TOTAL * WRITE_BYTES, io_ns, sync_ns, elapsed, peak_submitted);
}
int main(int argc, char **argv) {
    check(argc == 6, "usage: PATH DEPTH SYNC_MIB SEED new|overwrite");
    unsigned depth = atoi(argv[2]), sync = atoi(argv[3]);
    uint64_t seed = strtoull(argv[4], NULL, 10);
    int create = strcmp(argv[5], "new") == 0;
    check(depth > 0 && depth <= MAX_DEPTH && sync > 0 && TOTAL % sync == 0 &&
          (create || strcmp(argv[5], "overwrite") == 0), "invalid settings");
    uint64_t *words = aligned_alloc(4096, MAX_DEPTH * WRITE_BYTES);
    unsigned char *verify = aligned_alloc(4096, WRITE_BYTES);
    check(words && verify, "aligned_alloc");
    for (size_t i = 0; i < MAX_DEPTH * WRITE_BYTES / sizeof(*words); i++)
        words[i] = random_word(&seed);
    unsigned char *payload = (unsigned char *)words;
    int fd = open(argv[1], O_NOFOLLOW | O_DIRECT | O_RDWR | (create ? O_CREAT | O_EXCL : 0), 0600);
    check(fd >= 0, "open");
    struct stat st;
    check(fstat(fd, &st) == 0 && S_ISREG(st.st_mode), "fstat");
    if (create) {
        errno = posix_fallocate(fd, 0, TOTAL * WRITE_BYTES);
        check(errno == 0, "posix_fallocate");
    } else {
        check(st.st_size == TOTAL * WRITE_BYTES, "expected prewritten calibration file");
    }
    run_io(fd, depth, sync, payload);
    for (unsigned i = 0; i < TOTAL; i++) {
        check(pread(fd, verify, WRITE_BYTES, (uint64_t)i * WRITE_BYTES) == WRITE_BYTES,
              "verification read");
        check(memcmp(verify, payload + (i % MAX_DEPTH) * WRITE_BYTES, WRITE_BYTES) == 0,
              "verification data differs");
    }
    check(close(fd) == 0, "close");
    free(verify);
    free(words);
    return 0;
}
