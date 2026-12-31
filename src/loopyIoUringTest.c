/* loopyIoUringTest.c - every operation of loopyIoUring.h, by what it does
 *
 * A callback that came proves nothing: each test looks at the file, the socket
 * or the process afterwards, with ordinary system calls.  No loop here has a
 * timer or a descriptor of its own unless the test is about that, so that the
 * ring alone must keep it going and wake it.
 *
 * An operation this kernel does not have is told and passed over; with
 * LOOPY_IOURING_REQUIRE_ALL in the environment that is a failure.
 */

#include "loopyIoUring.h"
#include "loopyFS.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/xattr.h>
#include <time.h>
#include <unistd.h>

/* ==================================================================== */

typedef struct testCase {
    const char *name;
    void (*run)(loopyLoop *l);
    struct testCase *next;
} testCase;
static testCase *tests;
static testCase **testsEnd = &tests;
static const char *running = "";
static char directory[64];

#define TEST(name_)                                                            \
    static void test_##name_(loopyLoop *l);                                    \
    __attribute__((constructor)) static void add_##name_(void) {               \
        static testCase t = {#name_, test_##name_, NULL};                      \
        *testsEnd = &t;                                                        \
        testsEnd = &t.next;                                                    \
    }                                                                          \
    static void test_##name_(loopyLoop *l)

#define REQUIRE(ok)                                                            \
    do {                                                                       \
        if (!(ok)) {                                                           \
            fprintf(stderr, "%s: line %d: not so: %s (errno %d: %s)\n",        \
                    running, __LINE__, #ok, errno, strerror(errno));           \
            abort();                                                           \
        }                                                                      \
    } while (0)

#define REQUIRE_IS(got_, want_)                                                \
    do {                                                                       \
        const long long requireGot_ = (long long)(got_);                       \
        const long long requireWant_ = (long long)(want_);                     \
        if (requireGot_ != requireWant_) {                                     \
            fprintf(stderr, "%s: line %d: %s is %lld, not %lld\n", running,    \
                    __LINE__, #got_, requireGot_, requireWant_);               \
            abort();                                                           \
        }                                                                      \
    } while (0)

/* Pass the rest of a test over if the kernel lacks an operation. */
#define NEEDS(op_)                                                             \
    do {                                                                       \
        if (!loopyIoUringSupports(l, LOOPY_IOURING_##op_)) {                   \
            printf("%s: this kernel has no %s\n", running, #op_);              \
            REQUIRE(!getenv("LOOPY_IOURING_REQUIRE_ALL"));                     \
            return;                                                            \
        }                                                                      \
    } while (0)

/* Forms that came later than their operation: it is passed over where an
 * operation of the same Linux is missing. */
#define NEEDS_LINUX_5_15 NEEDS(MKDIRAT)
#define NEEDS_LINUX_5_19 NEEDS(SOCKET)
#define NEEDS_LINUX_6_0 NEEDS(SEND_ZC)

/* What an operation told */
typedef struct told {
    loopyLoop *l;
    int calls;
    int stopAt; /* stop the loop with this call: 0 is the first */
    int32_t result;
    int32_t results[64];
} told;

static void tell(void *userData, int32_t result) {
    told *t = userData;
    t->result = result;
    if (t->calls < 64) {
        t->results[t->calls] = result;
    }
    if (++t->calls >= t->stopAt) {
        loopyStop(t->l);
    }
}

/* Run the loop until the operation has told, once. */
static int32_t outcome(told *t, uint64_t id) {
    REQUIRE(id != 0);
    const int before = t->calls;
    loopyMain(t->l);
    REQUIRE_IS(t->calls, before + 1);
    REQUIRE(!loopyIoUringActive(t->l, id));
    return t->result;
}

/* DO and DO_ON declare a `told t` of their own on purpose: HOW names `t`, so an
 * operation written inside them reports to their record, also in a test that
 * has a `t` of its own.  That shadow is the design, so it alone is not warned
 * of. */
#define TOLD_OWN_BEGIN                                                         \
    _Pragma("GCC diagnostic push")                                             \
        _Pragma("GCC diagnostic ignored \"-Wshadow\"")
#define TOLD_OWN_END _Pragma("GCC diagnostic pop")

/* An operation done and over: its result */
#define DO(call_)                                                              \
    ({                                                                         \
        TOLD_OWN_BEGIN told t = {.l = l};                                      \
        TOLD_OWN_END outcome(&t, call_);                                       \
    })
#define DO_ON(loop_, call_)                                                    \
    ({                                                                         \
        TOLD_OWN_BEGIN told t = {.l = loop_};                                  \
        TOLD_OWN_END                                                           \
        const uint64_t id_ = call_;                                            \
        while (!t.calls) {                                                     \
            loopyMain(t.l);                                                    \
        }                                                                      \
        REQUIRE(t.calls == 1 && !loopyIoUringActive(t.l, id_));                \
        t.result;                                                              \
    })
#define HOW tell, &t

static const char *in(const char *name) {
    static char paths[8][128];
    static int next;
    char *path = paths[next++ % 8];
    snprintf(path, sizeof(paths[0]), "%s/%s", directory, name);
    return path;
}

static int fileWith(const char *name, const char *text) {
    const int fd = open(in(name), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    REQUIRE(fd >= 0);
    REQUIRE_IS(write(fd, text, strlen(text)), strlen(text));
    return fd;
}

static void requireHolds(int fd, const char *text) {
    char got[256] = {0};
    REQUIRE_IS(pread(fd, got, sizeof(got) - 1, 0), strlen(text));
    REQUIRE(strcmp(got, text) == 0);
}

static void pairOf(int type, int pair[2]) {
    REQUIRE(socketpair(AF_UNIX, type | SOCK_CLOEXEC, 0, pair) == 0);
}

/* A listening socket on a port of the kernel's choice */
static int listener(struct sockaddr_in *addr) {
    const int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    socklen_t len = sizeof(*addr);
    *addr = (struct sockaddr_in){.sin_family = AF_INET,
                                 .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    REQUIRE(fd >= 0 && bind(fd, (struct sockaddr *)addr, len) == 0);
    REQUIRE(listen(fd, 64) == 0);
    REQUIRE(getsockname(fd, (struct sockaddr *)addr, &len) == 0);
    return fd;
}

static int connectedTo(const struct sockaddr_in *addr) {
    const int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    REQUIRE(fd >= 0 &&
            connect(fd, (const struct sockaddr *)addr, sizeof(*addr)) == 0);
    return fd;
}

static double seconds(clockid_t clock) {
    struct timespec ts;
    clock_gettime(clock, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

/* ====================================================================
 * The core
 * ==================================================================== */

TEST(refusals) {
    told t = {.l = l};
    int fd = fileWith("refusals", "x");
    errno = 0;
    REQUIRE(loopyIoUringFsync(NULL, fd, false, HOW) == 0 && errno == ENOSYS);
    REQUIRE(!loopyIoUringSupports(NULL, LOOPY_IOURING_READ));
    REQUIRE(!loopyIoUringSupports(l, LOOPY_IOURING_OPERATIONS));
    REQUIRE(!loopyIoUringActive(l, 0) && !loopyIoUringActive(l, 1));
    REQUIRE(!loopyIoUringActive(l, UINT64_MAX));
    REQUIRE(!loopyIoUringCancel(l, 12345));
    REQUIRE(!loopyIoUringTimeoutUpdate(l, 12345, 1, false));
    REQUIRE(!loopyIoUringPollUpdate(l, 12345, POLLIN));
    REQUIRE(loopyIoUringBind(l, fd, NULL, 0, HOW) == 0 && errno == EINVAL);
    REQUIRE(loopyIoUringReadPooled(l, fd, NULL, 0, NULL, NULL) == 0);
    REQUIRE(loopyIoUringReadFixed(l, fd, 0, 1, 0, HOW) == 0);
    REQUIRE(!loopyIoUringLinkChainSubmit(NULL));
    REQUIRE_IS(t.calls, 0);
    /* What the kernel refuses is told, once. */
    REQUIRE_IS(DO(loopyIoUringFsync(l, -1, false, HOW)), -EBADF);
    REQUIRE_IS(DO(loopyIoUringRead(l, 9999, &t, 1, 0, HOW)), -EBADF);
    close(fd);
}

/* A loop with nothing but an operation sleeps until it is done. */
TEST(sleeps_while_waiting) {
    const double began = seconds(CLOCK_MONOTONIC);
    const double cpu = seconds(CLOCK_PROCESS_CPUTIME_ID);
    REQUIRE_IS(DO(loopyIoUringTimeout(l, 300000000, false, HOW)), -ETIME);
    const double waited = seconds(CLOCK_MONOTONIC) - began;
    const double used = seconds(CLOCK_PROCESS_CPUTIME_ID) - cpu;
    REQUIRE(waited >= 0.3);
    /* A loop that spins uses about all the time it waits; one that sleeps
     * uses next to none, but a sanitized build costs up to ~0.1 s here.  Half
     * the wait tells the two apart with room to spare. */
    if (used >= waited / 2) {
        fprintf(stderr, "%s: %.3f s of processor in %.3f s waited\n", running,
                used, waited);
    }
    REQUIRE(used < waited / 2);
}

/* Many more than the queue, the completion queue and one block of records hold,
 * without one turn of the loop between them: each tells once. */
enum { MANY = 6000 };
static uint8_t callsOf[MANY];
static loopyLoop *manyLoop;
static int manyLeft;
static void once(void *userData, int32_t result) {
    REQUIRE_IS(result, -ETIME);
    ++*(uint8_t *)userData;
    if (--manyLeft == 0) {
        loopyStop(manyLoop);
    }
}
TEST(more_than_fits) {
    manyLoop = l;
    manyLeft = MANY;
    static uint64_t ids[MANY];
    for (int i = 0; i < MANY; i++) {
        ids[i] = loopyIoUringTimeout(l, 1, false, once, &callsOf[i]);
        REQUIRE(ids[i] != 0);
    }
    loopyMain(l);
    for (int i = 0; i < MANY; i++) {
        REQUIRE_IS(callsOf[i], 1);
        REQUIRE(!loopyIoUringActive(l, ids[i]));
    }
}

/* An operation that submits the next one from its callback does not keep the
 * loop from anything else. */
static int writeAt100;
static void again(void *userData, int32_t result) {
    told *t = userData;
    if (result == -ECANCELED) {
        return; /* the loop is going */
    }

    REQUIRE_IS(result, -ETIME);
    if (++t->calls == 100) {
        REQUIRE_IS(write(writeAt100, "x", 1), 1);
    }
    loopyIoUringTimeout(t->l, 1, false, again, t);
}
static void stopOnRead(loopyLoop *l, int fd, void *clientData,
                       loopyAction mask) {
    (void)mask;
    char c;
    REQUIRE_IS(read(fd, &c, 1), 1);
    ++*(int *)clientData;
    loopyStop(l);
}
TEST(resubmitting_starves_nobody) {
    static told t; /* the loop is deleted with one under way */
    t = (told){.l = l};
    int pair[2];
    int reads = 0;
    pairOf(SOCK_STREAM, pair);
    REQUIRE(loopyRegisterRead(l, pair[0], stopOnRead, &reads));
    writeAt100 = pair[1];
    REQUIRE(loopyIoUringTimeout(l, 1, false, again, &t) != 0);
    loopyMain(l);
    REQUIRE_IS(reads, 1);
    REQUIRE(t.calls >= 100 && t.calls < 10000);
    close(pair[1]);
}

/* Changing and ending operations from a callback: once, not again and again. */
typedef struct inside {
    told self;
    uint64_t other;
    loopyIoUringBufferPool *pool;
} inside;
static void changeOthers(void *userData, int32_t result) {
    inside *in = userData;
    REQUIRE_IS(result, -ETIME);
    REQUIRE_IS(in->self.calls++, 0);
    REQUIRE(loopyIoUringTimeoutUpdate(in->self.l, in->other, 1000000, false));
    loopyIoUringBufferPoolFree(in->pool);
    in->pool = loopyIoUringBufferPoolNew(in->self.l, 64, 3);
    REQUIRE(in->pool);
    loopyIoUringBufferPoolFree(in->pool);
}
TEST(changing_from_a_callback) {
    NEEDS_LINUX_5_19;
    told t = {.l = l};
    inside in = {.self.l = l, .pool = loopyIoUringBufferPoolNew(l, 64, 4)};
    REQUIRE(in.pool);
    in.other = loopyIoUringTimeout(l, 3600000000000, false, HOW);
    REQUIRE(loopyIoUringTimeout(l, 1, false, changeOthers, &in) != 0);
    REQUIRE_IS(outcome(&t, in.other), -ETIME); /* now, not in an hour */
    REQUIRE_IS(in.self.calls, 1);
}

/* A callback that runs the loop: what is done is told once, inside or out. */
typedef struct nested {
    told self;
    int depth;
    uint8_t calls[40];
} nested;
static nested nest;
static void runInside(void *userData, int32_t result) {
    REQUIRE_IS(result, -ETIME);
    ++*(uint8_t *)userData;
    nest.self.calls++;
    if (nest.depth < 5 && nest.self.calls < 30) {
        nest.depth++;
        REQUIRE_IS(DO_ON(nest.self.l,
                         loopyIoUringTimeout(nest.self.l, 1000, false, HOW)),
                   -ETIME);
        nest.depth--;
    }
    loopyStop(nest.self.l);
}
TEST(running_the_loop_inside) {
    nest = (nested){.self.l = l};
    for (int i = 0; i < 40; i++) {
        REQUIRE(loopyIoUringTimeout(l, 1, false, runInside, &nest.calls[i]));
    }
    while (nest.self.calls < 40) {
        loopyMain(l);
    }
    for (int i = 0; i < 40; i++) {
        REQUIRE_IS(nest.calls[i], 1);
    }
}

/* The same of an operation that goes on: its completion is off the queue before
 * its callback runs, or the loop inside would tell it again. */
static void runInsideOnce(void *userData, int32_t result) {
    told *often = userData;
    if (often->calls++ == 0) {
        loopyLoop *l = often->l;
        REQUIRE(result > 0 && result & POLLIN);
        REQUIRE_IS(DO_ON(l, loopyIoUringTimeout(l, 1000000, false, HOW)),
                   -ETIME);
    }
}
TEST(running_the_loop_inside_one_that_goes_on) {
    told often = {.l = l};
    int pair[2];
    pairOf(SOCK_STREAM, pair);
    const uint64_t id =
        loopyIoUringPollMultishot(l, pair[0], POLLIN, runInsideOnce, &often);
    REQUIRE(id);
    REQUIRE_IS(write(pair[1], "x", 1), 1);
    REQUIRE_IS(DO_ON(l, loopyIoUringTimeout(l, 20000000, false, HOW)), -ETIME);
    REQUIRE_IS(often.calls, 1);
    REQUIRE(loopyIoUringCancel(l, id));
    REQUIRE_IS(DO_ON(l, loopyIoUringTimeout(l, 1000000, false, HOW)), -ETIME);
    REQUIRE_IS(often.calls, 2); /* told that it is over */
    close(pair[0]);
    close(pair[1]);
}

TEST(cancel) {
    told t = {.l = l};
    int pair[2];
    char byte;
    pairOf(SOCK_STREAM, pair);
    const uint64_t id = loopyIoUringRecv(l, pair[0], &byte, 1, 0, HOW);
    REQUIRE(loopyIoUringActive(l, id) && loopyIoUringCancel(l, id));
    REQUIRE_IS(outcome(&t, id), -ECANCELED);
    REQUIRE(!loopyIoUringCancel(l, id));

    /* The place is used again, and the old id is not the new operation's. */
    const uint64_t next = loopyIoUringRecv(l, pair[0], &byte, 1, 0, HOW);
    REQUIRE(next != id && !loopyIoUringActive(l, id));
    REQUIRE(!loopyIoUringCancel(l, id));
    REQUIRE_IS(write(pair[1], "y", 1), 1);
    REQUIRE_IS(outcome(&t, next), 1);
    REQUIRE_IS(byte, 'y');
    close(pair[0]);
    close(pair[1]);
}

/* The operations on a descriptor hold its file: ended, a close is seen by the
 * other side. */
TEST(cancel_a_descriptor) {
    NEEDS_LINUX_5_19;
    struct sockaddr_in addr;
    const int listening = listener(&addr);
    const int near = connectedTo(&addr);
    const int far = accept(listening, NULL, NULL);
    told t = {.l = l, .stopAt = 3};
    char bytes[2];
    REQUIRE(loopyIoUringRecv(l, near, &bytes[0], 1, 0, HOW));
    REQUIRE(loopyIoUringPollMultishot(l, near, POLLIN, HOW));
    REQUIRE(loopyIoUringPollMultishot(l, near, POLLPRI, HOW));
    REQUIRE(loopyIoUringCancelFd(l, near));
    loopyMain(l);
    REQUIRE_IS(t.calls, 3);
    for (int i = 0; i < 3; i++) {
        REQUIRE_IS(t.results[i], -ECANCELED);
    }
    close(near);
    struct pollfd p = {.fd = far, .events = POLLIN};
    REQUIRE_IS(poll(&p, 1, 5000), 1);
    REQUIRE_IS(read(far, bytes, 1), 0);
    close(far);
    close(listening);
}

/* Deleting a loop: each operation tells, and then the memory is the caller's.
 */
static int32_t lastOf[8];
static void noteLast(void *userData, int32_t result) {
    *(int32_t *)userData = result;
}
static void noteBuffer(void *userData, int32_t result, const void *data) {
    (void)data;
    *(int32_t *)userData = result;
}
TEST(deleting_a_loop) {
    NEEDS_LINUX_6_0;
    int pair[2];
    pairOf(SOCK_STREAM, pair);
    for (int round = 0; round < 50; round++) {
        loopyLoop *other = loopyNew(64);
        REQUIRE(loopyUsingIoUring(other));
        for (int i = 0; i < 8; i++) {
            lastOf[i] = 1;
        }
        char *memory = zmalloc(4096);
        const int fd = open("/dev/zero", O_RDONLY | O_CLOEXEC);
        loopyIoUringBufferPool *pool = loopyIoUringBufferPoolNew(other, 64, 4);
        REQUIRE(loopyIoUringTimeout(other, 3600000000000, false, noteLast,
                                    &lastOf[0]));
        REQUIRE(loopyIoUringRecv(other, pair[0], memory, 4096, 0, noteLast,
                                 &lastOf[1]));
        REQUIRE(loopyIoUringPollMultishot(other, pair[0], POLLPRI, noteLast,
                                          &lastOf[2]));
        REQUIRE(loopyIoUringRecvMultishot(other, pair[0], pool, 0, noteBuffer,
                                          &lastOf[3]));
        loopyIoUringLinkChain *chain =
            loopyIoUringLinkChainNew(other, LOOPY_IOURING_LINK_HARD);
        REQUIRE(loopyIoUringLinkChainRecv(chain, pair[0], memory, 1, 0,
                                          noteLast, &lastOf[4]));
        REQUIRE(loopyIoUringLinkChainRecv(chain, pair[0], memory, 1, 0,
                                          noteLast, &lastOf[5]));
        REQUIRE(loopyIoUringLinkChainSubmit(chain));
        REQUIRE(
            loopyIoUringRead(other, fd, memory, 4096, 0, noteLast, &lastOf[6]));
        if (round % 2) { /* with the kernel already at work, or not */
            told t = {.l = other};
            outcome(&t, loopyIoUringTimeout(other, 1, false, HOW));
        }
        loopyDelete(other);
        for (int i = 0; i < 6; i++) {
            REQUIRE_IS(lastOf[i], -ECANCELED);
        }
        REQUIRE(lastOf[6] == 4096 || lastOf[6] == -ECANCELED);
        zfree(memory); /* a later write is seen by a checked build */
        close(fd);
        REQUIRE_IS(write(pair[1], "z", 1), 1); /* nobody takes it */
        char byte = 0;
        REQUIRE_IS(recv(pair[0], &byte, 1, MSG_DONTWAIT), 1);
        REQUIRE_IS(byte, 'z');
    }
    close(pair[0]);
    close(pair[1]);
}

/* The callback of an operation deletes the loop, while others are under way;
 * and a last callback that submits is refused. */
static int refusedAtEnd;
static void submitAtEnd(void *userData, int32_t result) {
    REQUIRE_IS(result, -ECANCELED);
    REQUIRE(loopyIoUringTimeout(userData, 1, false, noteLast, &lastOf[0]) == 0);
    REQUIRE_IS(errno, ECANCELED);
    loopyDelete(userData); /* it is being done */
    refusedAtEnd++;
}
static void deleteLoop(void *userData, int32_t result) {
    REQUIRE_IS(result, -ETIME);
    loopyDelete(userData);
}
TEST(deleting_from_a_callback) {
    (void)l;
    loopyLoop *other = loopyNew(64);
    refusedAtEnd = 0;
    REQUIRE(
        loopyIoUringTimeout(other, 3600000000000, false, submitAtEnd, other));
    REQUIRE(loopyIoUringTimeout(other, 1000, false, deleteLoop, other));
    loopyMain(other);
    REQUIRE_IS(refusedAtEnd, 1);
}

/* The same of a loop that is not allocated: until its run is over it is whole.
 */
static void deinitLoop(void *userData, int32_t result) {
    REQUIRE_IS(result, -ETIME);
    loopyDeinit(userData);
    REQUIRE(loopyInited(userData));
}
TEST(taking_a_loop_down_from_a_callback) {
    (void)l;
    loopyLoop *own = zcalloc(1, loopySize());
    REQUIRE(own && loopyInit(own, 64) && loopyUsingIoUring(own));
    refusedAtEnd = 0;
    REQUIRE(loopyIoUringTimeout(own, 3600000000000, false, submitAtEnd, own));
    for (int i = 0; i < 3; i++) { /* more completions behind this one */
        REQUIRE(loopyIoUringTimeout(own, 1, false, noteLast, &lastOf[i]));
    }
    REQUIRE(loopyIoUringTimeout(own, 1, false, deinitLoop, own));
    loopyMain(own);
    REQUIRE_IS(refusedAtEnd, 1);
    REQUIRE(!loopyInited(own));
    zfree(own);
}

/* A child has the loop's memory and not its operations. */
static void childStops(loopyLoop *l, int fd, void *clientData,
                       loopyAction mask) {
    (void)fd;
    (void)mask;
    ++*(int *)clientData;
    loopyStop(l);
}
TEST(a_forked_child) {
    NEEDS_LINUX_5_19;
    told t = {.l = l};
    int pair[2];
    char byte = 0;
    pairOf(SOCK_STREAM, pair);
    REQUIRE(loopyIoUringBufferPoolNew(l, 64, 4));
    const uint64_t id = loopyIoUringRecv(l, pair[0], &byte, 1, 0, HOW);
    REQUIRE_IS(DO(loopyIoUringTimeout(l, 1000, false, HOW)), -ETIME);
    const pid_t child = fork();
    if (child == 0) {
        REQUIRE(!loopyUsingIoUring(l) && !loopyIoUringActive(l, id));
        REQUIRE(!loopyIoUringSupports(l, LOOPY_IOURING_READ));
        errno = 0;
        REQUIRE(loopyIoUringTimeout(l, 1, false, HOW) == 0 && errno == ENOSYS);
        REQUIRE(!loopyIoUringCancel(l, id) &&
                !loopyIoUringCancelFd(l, pair[0]));
        loopyDelete(l);
        _exit(t.calls);
    }
    int status;
    REQUIRE_IS(waitpid(child, &status, 0), child);
    REQUIRE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    REQUIRE(loopyIoUringActive(l, id));
    REQUIRE_IS(write(pair[1], "p", 1), 1);
    REQUIRE_IS(outcome(&t, id), 1);
    REQUIRE_IS(byte, 'p');
    close(pair[0]);
    close(pair[1]);
}

/* A process that goes on as its child: the loop serves descriptors, sleeps in
 * between although its parent left completions, and has files by threads. */
static void filesInChild(loopyLoop *l, loopyFSRequest *req, ssize_t result,
                         void *userData) {
    (void)req;
    *(ssize_t *)userData = result;
    loopyStop(l);
}
static void goOnAsChild(loopyLoop *l, int from, int tellParent) {
    char byte;
    REQUIRE_IS(read(from, &byte, 1), 0); /* the parent is gone */
    int served = 0;
    int pair[2];
    pairOf(SOCK_STREAM, pair);
    REQUIRE(loopyRegisterRead(l, pair[0], childStops, &served));
    const pid_t later = fork();
    if (later == 0) {
        usleep(300000);
        _exit(write(pair[1], "x", 1) == 1 ? 0 : 1);
    }
    const double cpu = seconds(CLOCK_PROCESS_CPUTIME_ID);
    loopyMain(l);
    REQUIRE(seconds(CLOCK_PROCESS_CPUTIME_ID) - cpu < 0.1);
    REQUIRE_IS(served, 1);
    loopyUnregisterReadWrite(l, pair[0]);

    char text[4];
    ssize_t got = 0;
    const int fd = fileWith("child", "abcd");
    loopyFSRequest *req = loopyFSRead(l, fd, text, 4, 0, filesInChild, &got);
    loopyMain(l);
    REQUIRE(got == 4 && memcmp(text, "abcd", 4) == 0);
    loopyFSRequestFree(req);
    loopyDelete(l);
    REQUIRE_IS(write(tellParent, "k", 1), 1);
}
TEST(going_on_as_a_child) {
    (void)l;
    int gone[2], well[2];
    pairOf(SOCK_STREAM, well);
    REQUIRE(pipe2(gone, O_CLOEXEC) == 0);
    const pid_t first = fork();
    if (first == 0) {
        static char bytes[8]; /* the kernel writes here until the parent goes */
        loopyLoop *other = loopyNew(64);
        int pair[2];
        pairOf(SOCK_STREAM, pair);
        REQUIRE(loopyUsingIoUring(other));
        REQUIRE(loopyIoUringRecv(other, pair[0], bytes, 8, 0, noteLast,
                                 &lastOf[0]));
        for (int i = 0; i < 20; i++) { /* told, and never taken */
            REQUIRE(loopyIoUringTimeout(other, 2000000, false, noteLast,
                                        &lastOf[1]));
        }
        REQUIRE_IS(DO_ON(other, loopyIoUringTimeout(other, 1, false, HOW)),
                   -ETIME);
        usleep(20000);
        if (fork() == 0) {
            close(gone[1]);
            goOnAsChild(other, gone[0], well[1]);
        }
        _exit(0); /* the ring is the child's no more than before */
    }
    close(gone[1]);
    close(well[1]);
    int status;
    REQUIRE_IS(waitpid(first, &status, 0), first);
    REQUIRE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    char word = 0;
    REQUIRE_IS(read(well[0], &word, 1), 1);
    REQUIRE_IS(word, 'k');
    close(gone[0]);
    close(well[0]);
}

/* A callback that forks: the child comes back into the loop, and leaves the
 * completions behind this one to its parent. */
static void forkInside(void *userData, int32_t result) {
    REQUIRE_IS(result, -ETIME);
    *(pid_t *)userData = fork();
}
TEST(forking_from_a_callback) {
    const pid_t self = getpid();
    pid_t child = -1;
    told t = {.l = l, .stopAt = 8};
    int served = 0;
    int pair[2];
    pairOf(SOCK_STREAM, pair);
    REQUIRE(loopyIoUringTimeout(l, 1, false, forkInside, &child));
    for (int i = 0; i < 8; i++) {
        REQUIRE(loopyIoUringTimeout(l, 1, false, HOW));
    }
    REQUIRE_IS(write(pair[1], "x", 1), 1);
    REQUIRE(loopyRegisterRead(l, pair[0], childStops, &served));
    while (getpid() == self ? t.calls < 8 : served == 0) {
        loopyMain(l);
    }
    if (getpid() != self) {
        const int heard = t.calls;
        loopyDelete(l);
        _exit(heard < 8 && t.calls == heard ? 0 : 1);
    }
    int status;
    REQUIRE_IS(waitpid(child, &status, 0), child);
    REQUIRE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    REQUIRE_IS(t.calls, 8);
    loopyUnregisterReadWrite(l, pair[0]);
    close(pair[0]);
    close(pair[1]);
}

TEST(what_the_kernel_seldom_does) {
    (void)l;
    REQUIRE_IS(loopyIoUringSelfTest(), 0);
}

/* A loop is made in one thread, run in another and deleted in a third. */
static void *runLoop(void *l) {
    loopyMain(l);
    return NULL;
}
static void *deleteIt(void *l) {
    loopyDelete(l);
    return NULL;
}
TEST(threads) {
    (void)l;
    loopyLoop *other = loopyNew(64);
    told t = {.l = other};
    int32_t late = 1;
    REQUIRE(loopyIoUringTimeout(other, 3600000000000, false, noteLast, &late));
    REQUIRE(loopyIoUringTimeout(other, 20000000, false, HOW));
    pthread_t thread;
    REQUIRE(pthread_create(&thread, NULL, runLoop, other) == 0);
    pthread_join(thread, NULL);
    REQUIRE_IS(t.result, -ETIME);
    REQUIRE(pthread_create(&thread, NULL, deleteIt, other) == 0);
    pthread_join(thread, NULL);
    REQUIRE_IS(late, -ECANCELED);
}

TEST(timeouts) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    const uint64_t at =
        (uint64_t)now.tv_sec * 1000000000 + (uint64_t)now.tv_nsec + 50000000;
    REQUIRE_IS(DO(loopyIoUringTimeout(l, at, true, HOW)), -ETIME);
    clock_gettime(CLOCK_MONOTONIC, &now);
    REQUIRE((uint64_t)now.tv_sec * 1000000000 + (uint64_t)now.tv_nsec >= at);
    REQUIRE_IS(DO(loopyIoUringTimeout(l, 0, false, HOW)), -ETIME);
}

TEST(polls) {
    NEEDS_LINUX_5_15; /* 5.13 */
    told t = {.l = l};
    int pair[2];
    pairOf(SOCK_STREAM, pair);
    const uint64_t id = loopyIoUringPollMultishot(l, pair[0], POLLIN, HOW);
    char byte;
    for (int i = 0; i < 5; i++) {
        REQUIRE_IS(write(pair[1], "x", 1), 1);
        loopyMain(l);
        REQUIRE_IS(t.calls, i + 1);
        REQUIRE(t.result > 0 && t.result & POLLIN);
        REQUIRE(loopyIoUringActive(l, id));
        REQUIRE_IS(read(pair[0], &byte, 1), 1);
    }

    /* The same operation, from now on for something else */
    REQUIRE(loopyIoUringPollUpdate(l, id, POLLOUT));
    loopyMain(l);
    REQUIRE(t.result & POLLOUT && !(t.result & POLLIN));
    REQUIRE(loopyIoUringActive(l, id) && loopyIoUringCancel(l, id));
    while (loopyIoUringActive(l, id)) {
        loopyMain(l);
    }
    REQUIRE_IS(t.result, -ECANCELED);
    close(pair[0]);
    close(pair[1]);
}

/* ====================================================================
 * Files
 * ==================================================================== */

TEST(read_and_write) {
    char buf[16] = {0};
    const int fd = fileWith("rw", "0123456789");
    REQUIRE_IS(DO(loopyIoUringRead(l, fd, buf, 4, 3, HOW)), 4);
    REQUIRE(memcmp(buf, "3456", 5) == 0);
    REQUIRE_IS(DO(loopyIoUringWrite(l, fd, "AB", 2, 5, HOW)), 2);
    requireHolds(fd, "01234AB789");
    REQUIRE_IS(DO(loopyIoUringRead(l, fd, buf, 16, 8, HOW)), 2);  /* short */
    REQUIRE_IS(DO(loopyIoUringRead(l, fd, buf, 16, 10, HOW)), 0); /* the end */

    /* At the file's own position, which moves */
    REQUIRE_IS(lseek(fd, 2, SEEK_SET), 2);
    REQUIRE_IS(DO(loopyIoUringRead(l, fd, buf, 2, -1, HOW)), 2);
    REQUIRE(memcmp(buf, "23", 2) == 0);
    REQUIRE_IS(DO(loopyIoUringWrite(l, fd, "xy", 2, -1, HOW)), 2);
    REQUIRE_IS(lseek(fd, 0, SEEK_CUR), 6);
    requireHolds(fd, "0123xyB789");

    char a[3] = {0}, b[4] = {0};
    const struct iovec out[2] = {{"one", 3}, {"four", 4}};
    const struct iovec back[2] = {{a, 3}, {b, 4}};
    REQUIRE_IS(DO(loopyIoUringWritev(l, fd, out, 2, 1, HOW)), 7);
    requireHolds(fd, "0onefour89");
    REQUIRE_IS(DO(loopyIoUringReadv(l, fd, back, 2, 1, HOW)), 7);
    REQUIRE(memcmp(a, "one", 3) == 0 && memcmp(b, "four", 4) == 0);

    REQUIRE_IS(DO(loopyIoUringFsync(l, fd, false, HOW)), 0);
    REQUIRE_IS(DO(loopyIoUringFsync(l, fd, true, HOW)), 0);
    REQUIRE_IS(
        DO(loopyIoUringSyncFileRange(l, fd, 0, 4, SYNC_FILE_RANGE_WRITE, HOW)),
        0);
    REQUIRE_IS(DO(loopyIoUringFadvise(l, fd, 0, 4, POSIX_FADV_DONTNEED, HOW)),
               0);
    REQUIRE_IS(DO(loopyIoUringFadvise(l, fd, 0, 4, 999, HOW)), -EINVAL);
    close(fd);
}

TEST(open_and_close) {
    const int fd = DO(loopyIoUringOpenat(l, AT_FDCWD, in("opened"),
                                         O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC,
                                         0640, HOW));
    REQUIRE(fd >= 0);
    struct stat st;
    REQUIRE(stat(in("opened"), &st) == 0);
    REQUIRE_IS(st.st_mode & 0777, 0640);
    REQUIRE_IS(fcntl(fd, F_GETFD), FD_CLOEXEC);
    REQUIRE_IS(DO(loopyIoUringOpenat(l, AT_FDCWD, in("opened"),
                                     O_RDWR | O_CREAT | O_EXCL, 0640, HOW)),
               -EEXIST);
    REQUIRE_IS(DO(loopyIoUringClose(l, fd, HOW)), 0);
    REQUIRE(fcntl(fd, F_GETFD) == -1 && errno == EBADF);
    REQUIRE_IS(DO(loopyIoUringClose(l, fd, HOW)), -EBADF);
}

TEST(size_of_files) {
    const int fd = fileWith("size", "0123456789");
    struct stat st;
    REQUIRE_IS(DO(loopyIoUringFallocate(l, fd, 0, 0, 5000, HOW)), 0);
    REQUIRE(fstat(fd, &st) == 0 && st.st_size == 5000);
    NEEDS(FTRUNCATE);
    REQUIRE_IS(DO(loopyIoUringFtruncate(l, fd, 4, HOW)), 0);
    requireHolds(fd, "0123");
    close(fd);
}

TEST(memory_advice) {
    char *page = mmap(NULL, 8192, PROT_READ | PROT_WRITE,
                      MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    memset(page, 7, 8192);
    REQUIRE_IS(
        DO(loopyIoUringMadvise(l, page + 4096, 4096, MADV_DONTNEED, HOW)), 0);
    REQUIRE(page[0] == 7 && page[4096] == 0);
    munmap(page, 8192);
}

TEST(names) {
    struct statx sx = {0};
    struct stat st;
    close(fileWith("name1", "12345"));
    REQUIRE_IS(DO(loopyIoUringStatx(l, AT_FDCWD, in("name1"), 0, STATX_SIZE,
                                    &sx, HOW)),
               0);
    REQUIRE_IS(sx.stx_size, 5);
    REQUIRE_IS(DO(loopyIoUringStatx(l, AT_FDCWD, in("nothing"), 0, STATX_SIZE,
                                    &sx, HOW)),
               -ENOENT);
    REQUIRE_IS(DO(loopyIoUringRenameat(l, AT_FDCWD, in("name1"), AT_FDCWD,
                                       in("name2"), 0, HOW)),
               0);
    REQUIRE(stat(in("name1"), &st) != 0 && stat(in("name2"), &st) == 0);
    REQUIRE_IS(DO(loopyIoUringLinkat(l, AT_FDCWD, in("name2"), AT_FDCWD,
                                     in("name3"), 0, HOW)),
               0);
    REQUIRE(stat(in("name3"), &st) == 0 && st.st_nlink == 2);
    REQUIRE_IS(
        DO(loopyIoUringSymlinkat(l, "name2", AT_FDCWD, in("name4"), HOW)), 0);
    char to[16] = {0};
    REQUIRE_IS(readlink(in("name4"), to, sizeof(to)), 5);
    REQUIRE(strcmp(to, "name2") == 0);
    REQUIRE_IS(DO(loopyIoUringMkdirat(l, AT_FDCWD, in("dir"), 0750, HOW)), 0);
    REQUIRE(stat(in("dir"), &st) == 0 && S_ISDIR(st.st_mode) &&
            (st.st_mode & 0777) == 0750);
    REQUIRE_IS(DO(loopyIoUringUnlinkat(l, AT_FDCWD, in("dir"), 0, HOW)),
               -EISDIR);
    REQUIRE_IS(
        DO(loopyIoUringUnlinkat(l, AT_FDCWD, in("dir"), AT_REMOVEDIR, HOW)), 0);
    REQUIRE(stat(in("dir"), &st) != 0);
    REQUIRE_IS(DO(loopyIoUringUnlinkat(l, AT_FDCWD, in("name3"), 0, HOW)), 0);
    REQUIRE(stat(in("name3"), &st) != 0 && stat(in("name2"), &st) == 0);
}

TEST(attributes) {
    NEEDS(SETXATTR);
    const int fd = fileWith("attributes", "x");
    const char *path = in("attributes");
    char got[16] = {0};
    if (setxattr(path, "user.probe", "1", 1, 0) != 0 && errno == ENOTSUP) {
        printf("%s: this file system has none\n", running);
        close(fd);
        return;
    }
    REQUIRE_IS(DO(loopyIoUringSetxattr(l, path, "user.a", "first", 5, 0, HOW)),
               0);
    REQUIRE_IS(getxattr(path, "user.a", got, 16), 5);
    REQUIRE(memcmp(got, "first", 5) == 0);
    REQUIRE_IS(DO(loopyIoUringFsetxattr(l, fd, "user.b", "second", 6, 0, HOW)),
               0);
    REQUIRE_IS(fgetxattr(fd, "user.b", got, 16), 6);
    REQUIRE_IS(
        DO(loopyIoUringFsetxattr(l, fd, "user.b", "x", 1, XATTR_CREATE, HOW)),
        -EEXIST);
    memset(got, 0, sizeof(got));
    REQUIRE_IS(DO(loopyIoUringGetxattr(l, path, "user.b", got, 16, HOW)), 6);
    REQUIRE(memcmp(got, "second", 6) == 0);
    REQUIRE_IS(DO(loopyIoUringFgetxattr(l, fd, "user.a", got, 16, HOW)), 5);
    REQUIRE(memcmp(got, "first", 5) == 0);
    REQUIRE_IS(DO(loopyIoUringFgetxattr(l, fd, "user.none", got, 16, HOW)),
               -ENODATA);
    close(fd);
}

TEST(between_descriptors) {
    const int from = fileWith("from", "0123456789");
    const int to = fileWith("to", "..........");
    int a[2], b[2];
    char got[16] = {0};
    REQUIRE(pipe2(a, O_CLOEXEC) == 0 && pipe2(b, O_CLOEXEC) == 0);
    REQUIRE_IS(DO(loopyIoUringSplice(l, from, 2, a[1], -1, 5, 0, HOW)), 5);
    REQUIRE_IS(DO(loopyIoUringTee(l, a[0], b[1], 5, 0, HOW)), 5);
    REQUIRE_IS(DO(loopyIoUringSplice(l, a[0], -1, to, 4, 5, 0, HOW)), 5);
    requireHolds(to, "....23456.");
    REQUIRE_IS(read(b[0], got, 16), 5);
    REQUIRE(memcmp(got, "23456", 5) == 0);
    close(from);
    close(to);

    int made[2] = {-1, -1};
    NEEDS(PIPE);
    REQUIRE_IS(DO(loopyIoUringPipe(l, made, O_CLOEXEC, HOW)), 0);
    REQUIRE_IS(write(made[1], "through", 7), 7);
    REQUIRE_IS(read(made[0], got, 16), 7);
    REQUIRE_IS(fcntl(made[0], F_GETFD), FD_CLOEXEC);
    for (int i = 0; i < 2; i++) {
        close(a[i]);
        close(b[i]);
        close(made[i]);
    }
}

TEST(registered_memory) {
    static char one[4096], two[4096];
    const struct iovec set[2] = {{one, 4096}, {two, 4096}};
    const int fd = fileWith("fixed", "0123456789");
    REQUIRE(loopyIoUringRegisterBuffers(l, set, 2));
    REQUIRE(!loopyIoUringRegisterBuffers(l, set, 2) && errno == EBUSY);
    REQUIRE_IS(DO(loopyIoUringReadFixed(l, fd, 1, 4, 2, HOW)), 4);
    REQUIRE(memcmp(two, "2345", 5) == 0 && one[0] == 0);
    memcpy(one, "WXYZ", 4);
    REQUIRE_IS(DO(loopyIoUringWriteFixed(l, fd, 0, 4, 6, HOW)), 4);
    requireHolds(fd, "012345WXYZ");
    told t = {.l = l};
    REQUIRE(loopyIoUringReadFixed(l, fd, 2, 1, 0, HOW) == 0);
    REQUIRE(loopyIoUringReadFixed(l, fd, 1, 4097, 0, HOW) == 0);
    REQUIRE(loopyIoUringUnregisterBuffers(l));
    REQUIRE(!loopyIoUringUnregisterBuffers(l));
    REQUIRE(loopyIoUringReadFixed(l, fd, 0, 1, 0, HOW) == 0);
    REQUIRE(loopyIoUringRegisterBuffers(l, set, 1));
    close(fd);
}

TEST(registered_files) {
    char got[16] = {0};
    int fd = fileWith("slots", "0123456789");
    const int files[4] = {fd, -1, -1, -1};
    REQUIRE(loopyIoUringRegisterFiles(l, files, 4));
    REQUIRE(!loopyIoUringRegisterFiles(l, files, 4) && errno == EBUSY);
    close(fd); /* the slot holds the file */
    REQUIRE_IS(DO(loopyIoUringWriteFixedFile(l, 0, "ab", 2, 1, HOW)), 2);
    REQUIRE_IS(DO(loopyIoUringReadFixedFile(l, 0, got, 4, 0, HOW)), 4);
    REQUIRE(memcmp(got, "0ab3", 4) == 0);
    REQUIRE_IS(DO(loopyIoUringReadFixedFile(l, 1, got, 4, 0, HOW)), -EBADF);

    fd = fileWith("slot1", "hello");
    REQUIRE(loopyIoUringSetFile(l, 1, fd));
    close(fd);
    REQUIRE(!loopyIoUringSetFile(l, 4, 0));
    REQUIRE_IS(DO(loopyIoUringReadFixedFile(l, 1, got, 5, 0, HOW)), 5);
    REQUIRE(memcmp(got, "hello", 5) == 0);

    /* Opened into a slot, the one named and one the kernel chooses */
    REQUIRE_IS(DO(loopyIoUringOpenatDirect(l, AT_FDCWD, in("slots"),
                                           O_RDONLY | O_CLOEXEC, 0, 3, HOW)),
               0);
    REQUIRE_IS(DO(loopyIoUringOpenatDirect(l, AT_FDCWD, in("slot1"), O_RDONLY,
                                           0, LOOPY_IOURING_ANY_SLOT, HOW)),
               2);
    REQUIRE_IS(DO(loopyIoUringOpenatDirect(l, AT_FDCWD, in("slot1"), O_RDONLY,
                                           0, LOOPY_IOURING_ANY_SLOT, HOW)),
               -ENFILE);
    REQUIRE_IS(DO(loopyIoUringReadFixedFile(l, 3, got, 4, 0, HOW)), 4);
    REQUIRE(memcmp(got, "0ab3", 4) == 0);
    REQUIRE_IS(DO(loopyIoUringReadFixedFile(l, 2, got, 5, 0, HOW)), 5);
    REQUIRE(memcmp(got, "hello", 5) == 0);
    REQUIRE_IS(DO(loopyIoUringCloseDirect(l, 3, HOW)), 0);
    REQUIRE_IS(DO(loopyIoUringReadFixedFile(l, 3, got, 4, 0, HOW)), -EBADF);

    if (loopyIoUringSupports(l, LOOPY_IOURING_FIXED_FD_INSTALL)) {
        fd = DO(loopyIoUringFixedFdInstall(l, 1, HOW));
        REQUIRE(fd >= 0);
        requireHolds(fd, "hello");
        REQUIRE_IS(fcntl(fd, F_GETFD), FD_CLOEXEC);
        close(fd);
    }
    REQUIRE(loopyIoUringUnregisterFiles(l) && !loopyIoUringUnregisterFiles(l));
    NEEDS(FIXED_FD_INSTALL);
}

/* ====================================================================
 * Processes, futexes, epoll
 * ==================================================================== */

TEST(processes) {
    NEEDS(WAITID);
    int go[2];
    REQUIRE(pipe2(go, O_CLOEXEC) == 0);
    const pid_t child = fork();
    if (child == 0) {
        char c;
        close(go[1]);
        _exit(read(go[0], &c, 1) == 0 ? 7 : 1);
    }
    told t = {.l = l};
    siginfo_t info = {0};
    const uint64_t id =
        loopyIoUringWaitid(l, P_PID, (id_t)child, &info, WEXITED, HOW);
    REQUIRE_IS(DO(loopyIoUringTimeout(l, 20000000, false, HOW)), -ETIME);
    REQUIRE_IS(t.calls, 0);
    close(go[0]);
    close(go[1]);
    REQUIRE_IS(outcome(&t, id), 0);
    REQUIRE_IS(info.si_pid, child);
    REQUIRE_IS(info.si_status, 7);
    REQUIRE_IS(
        DO(loopyIoUringWaitid(l, P_PID, (id_t)child, NULL, WEXITED, HOW)),
        -ECHILD);
}

TEST(futexes) {
    NEEDS(FUTEX_WAIT);
    static uint32_t words[2] = {5, 6};
    told t = {.l = l};
    REQUIRE_IS(DO(loopyIoUringFutexWait(l, &words[0], 4,
                                        LOOPY_IOURING_FUTEX_PRIVATE, HOW)),
               -EAGAIN);
    uint64_t id = loopyIoUringFutexWait(l, &words[0], 5,
                                        LOOPY_IOURING_FUTEX_PRIVATE, HOW);
    REQUIRE_IS(DO(loopyIoUringTimeout(l, 10000000, false, HOW)), -ETIME);
    REQUIRE_IS(t.calls, 0);
    REQUIRE_IS(DO(loopyIoUringFutexWake(l, &words[1], 1,
                                        LOOPY_IOURING_FUTEX_PRIVATE, HOW)),
               0);
    told w = {.l = l, .stopAt = 99};
    REQUIRE(loopyIoUringFutexWake(l, &words[0], 9, LOOPY_IOURING_FUTEX_PRIVATE,
                                  tell, &w));
    REQUIRE_IS(outcome(&t, id), 0);
    while (!w.calls) {
        DO(loopyIoUringTimeout(l, 1000000, false, HOW));
    }
    REQUIRE_IS(w.result, 1); /* one was woken */

    const uint32_t flags =
        LOOPY_IOURING_FUTEX_U32 | LOOPY_IOURING_FUTEX_PRIVATE;
    const loopyIoUringFutex both[2] = {
        {.value = 5, .word = (uintptr_t)&words[0], .flags = flags},
        {.value = 6, .word = (uintptr_t)&words[1], .flags = flags}};
    id = loopyIoUringFutexWaitv(l, both, 2, HOW);
    REQUIRE_IS(DO(loopyIoUringTimeout(l, 10000000, false, HOW)), -ETIME);
    w = (told){.l = l, .stopAt = 99};
    REQUIRE(loopyIoUringFutexWake(l, &words[1], 1, LOOPY_IOURING_FUTEX_PRIVATE,
                                  tell, &w));
    REQUIRE_IS(outcome(&t, id), 1); /* the second */
}

TEST(epoll_sets) {
    const int epfd = epoll_create1(EPOLL_CLOEXEC);
    int pair[2];
    pairOf(SOCK_STREAM, pair);
    const struct epoll_event want = {.events = EPOLLIN, .data.u64 = 77};
    REQUIRE_IS(
        DO(loopyIoUringEpollCtl(l, epfd, EPOLL_CTL_ADD, pair[0], &want, HOW)),
        0);
    REQUIRE_IS(
        DO(loopyIoUringEpollCtl(l, epfd, EPOLL_CTL_ADD, pair[0], &want, HOW)),
        -EEXIST);
    REQUIRE_IS(write(pair[1], "x", 1), 1);
    struct epoll_event got[4] = {0};
    REQUIRE_IS(epoll_wait(epfd, got, 4, 1000), 1);
    REQUIRE_IS(got[0].data.u64, 77);
    if (loopyIoUringSupports(l, LOOPY_IOURING_EPOLL_WAIT)) {
        told t = {.l = l};
        char byte;
        REQUIRE_IS(read(pair[0], &byte, 1), 1);
        memset(got, 0, sizeof(got));
        const uint64_t id = loopyIoUringEpollWait(l, epfd, got, 4, HOW);
        REQUIRE_IS(DO(loopyIoUringTimeout(l, 10000000, false, HOW)), -ETIME);
        REQUIRE_IS(t.calls, 0);
        REQUIRE_IS(write(pair[1], "x", 1), 1);
        REQUIRE_IS(outcome(&t, id), 1);
        REQUIRE_IS(got[0].data.u64, 77);
    }
    close(epfd);
    close(pair[0]);
    close(pair[1]);
    NEEDS(EPOLL_WAIT);
}

/* ====================================================================
 * Chains
 * ==================================================================== */

/* Which of a chain told what, and when */
typedef struct chainLink {
    loopyLoop *l;
    int32_t *results;
    int *order;
    int *next;
    int place;
    int count;
} chainLink;
static void tellLink(void *userData, int32_t result) {
    chainLink *k = userData;
    k->results[k->place] = result;
    k->order[(*k->next)++] = k->place;
    if (*k->next == k->count) {
        loopyStop(k->l);
    }
}
#define LINKS(n_)                                                              \
    int32_t results[n_];                                                       \
    int order[n_];                                                             \
    int next = 0;                                                              \
    chainLink links[n_];                                                       \
    for (int i = 0; i < (n_); i++) {                                           \
        links[i] = (chainLink){l, results, order, &next, i, (n_)};             \
    }

TEST(chains) {
    char got[8] = {0};
    const int fd = fileWith("chain", "..........");
    LINKS(4);
    loopyIoUringLinkChain *chain =
        loopyIoUringLinkChainNew(l, LOOPY_IOURING_LINK_SOFT);
    REQUIRE(loopyIoUringLinkChainWrite(chain, fd, "abcd", 4, 0, tellLink,
                                       &links[0]));
    REQUIRE(loopyIoUringLinkChainFsync(chain, fd, true, tellLink, &links[1]));
    REQUIRE(
        loopyIoUringLinkChainRead(chain, fd, got, 4, 0, tellLink, &links[2]));
    REQUIRE(loopyIoUringLinkChainClose(chain, fd, tellLink, &links[3]));
    REQUIRE(loopyIoUringLinkChainSubmit(chain));
    loopyMain(l);
    REQUIRE_IS(results[0], 4);
    REQUIRE_IS(results[1], 0);
    REQUIRE_IS(results[2], 4);
    REQUIRE_IS(results[3], 0);
    for (int i = 0; i < 4; i++) {
        REQUIRE_IS(order[i], i);
    }
    REQUIRE(memcmp(got, "abcd", 4) == 0); /* what the first had written */
    REQUIRE(fcntl(fd, F_GETFD) == -1);
}

static void failingChain(loopyLoop *l, loopyIoUringLinkMode mode,
                         int32_t after) {
    const int fd = fileWith("failing", "..........");
    LINKS(3);
    loopyIoUringLinkChain *chain = loopyIoUringLinkChainNew(l, mode);
    REQUIRE(loopyIoUringLinkChainOpenat(chain, AT_FDCWD, in("nowhere/at/all"),
                                        O_RDONLY, 0, tellLink, &links[0]));
    REQUIRE(loopyIoUringLinkChainWrite(chain, fd, "abcd", 4, 0, tellLink,
                                       &links[1]));
    REQUIRE(
        loopyIoUringLinkChainWrite(chain, fd, "ef", 2, 4, tellLink, &links[2]));
    REQUIRE(loopyIoUringLinkChainSubmit(chain));
    loopyMain(l);
    REQUIRE_IS(results[0], -ENOENT);
    REQUIRE_IS(results[1], after < 0 ? after : 4);
    REQUIRE_IS(results[2], after < 0 ? after : 2);
    requireHolds(fd, after < 0 ? ".........." : "abcdef....");
    close(fd);
}
TEST(chains_that_fail) {
    failingChain(l, LOOPY_IOURING_LINK_SOFT, -ECANCELED);
    failingChain(l, LOOPY_IOURING_LINK_HARD, 0);
}

static void limitedChain(loopyLoop *l, loopyIoUringLinkMode mode, bool late) {
    int pair[2];
    char got[4] = {0};
    pairOf(SOCK_STREAM, pair);
    const int fd = fileWith("limited", "....");
    LINKS(3);
    loopyIoUringLinkChain *chain = loopyIoUringLinkChainNew(l, mode);
    REQUIRE(!loopyIoUringLinkChainTimeout(chain, 1, NULL, NULL)); /* of what */
    REQUIRE(loopyIoUringLinkChainRecv(chain, pair[0], got, 1, 0, tellLink,
                                      &links[0]));
    REQUIRE(loopyIoUringLinkChainTimeout(chain, late ? 20000000 : 3600000000000,
                                         tellLink, &links[1]));
    REQUIRE(!loopyIoUringLinkChainTimeout(chain, 1, NULL, NULL));
    REQUIRE(
        loopyIoUringLinkChainWrite(chain, fd, "go", 2, 0, tellLink, &links[2]));
    if (!late) {
        REQUIRE_IS(write(pair[1], "x", 1), 1);
    }
    REQUIRE(loopyIoUringLinkChainSubmit(chain));
    loopyMain(l);
    const bool goesOn = !late || mode == LOOPY_IOURING_LINK_HARD;
    REQUIRE_IS(results[0], late ? -ECANCELED : 1);
    REQUIRE_IS(results[1], late ? -ETIME : -ECANCELED);
    REQUIRE_IS(results[2], goesOn ? 2 : -ECANCELED);
    requireHolds(fd, goesOn ? "go.." : "....");
    close(fd);
    close(pair[0]);
    close(pair[1]);
}
TEST(chains_with_a_limit) {
    limitedChain(l, LOOPY_IOURING_LINK_SOFT, false);
    limitedChain(l, LOOPY_IOURING_LINK_SOFT, true);
    limitedChain(l, LOOPY_IOURING_LINK_HARD, false);
    limitedChain(l, LOOPY_IOURING_LINK_HARD, true);
}

TEST(chains_as_long_as_can_be) {
    enum { LONG = 256 };
    static char byte[LONG];
    const int fd = fileWith("long", "");
    LINKS(LONG);
    /* Others are waiting to be submitted: the chain goes whole all the same. */
    told t = {.l = l, .stopAt = 9999};
    for (int i = 0; i < 100; i++) {
        REQUIRE(loopyIoUringTimeout(l, 1, false, HOW));
    }
    loopyIoUringLinkChain *chain =
        loopyIoUringLinkChainNew(l, LOOPY_IOURING_LINK_SOFT);
    for (int i = 0; i < LONG; i++) {
        byte[i] = (char)i;
        REQUIRE(loopyIoUringLinkChainWrite(chain, fd, &byte[i], 1, -1, tellLink,
                                           &links[i]));
    }
    REQUIRE(!loopyIoUringLinkChainWrite(chain, fd, byte, 1, -1, NULL, NULL));
    REQUIRE(loopyIoUringLinkChainSubmit(chain));
    loopyMain(l);
    char got[LONG];
    REQUIRE_IS(pread(fd, got, LONG, 0), LONG);
    REQUIRE(memcmp(got, byte, LONG) == 0);
    close(fd);

    loopyIoUringLinkChainFree(NULL);
    chain = loopyIoUringLinkChainNew(l, LOOPY_IOURING_LINK_SOFT);
    REQUIRE(!loopyIoUringLinkChainSubmit(chain)); /* of nothing */
    loopyIoUringLinkChainFree(chain);
}

/* ====================================================================
 * Sockets
 * ==================================================================== */

/* A whole conversation, and not one other system call that matters */
TEST(conversation) {
    NEEDS(BIND);
    NEEDS(LISTEN);
    struct sockaddr_in *addr = zcalloc(1, sizeof(*addr));
    *addr = (struct sockaddr_in){.sin_family = AF_INET,
                                 .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    told t = {.l = l};
    const int listening =
        DO(loopyIoUringSocket(l, AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0, HOW));
    REQUIRE(listening >= 0);
    uint64_t id = loopyIoUringBind(l, listening, (struct sockaddr *)addr,
                                   sizeof(*addr), HOW);
    memset(addr, 0xff, sizeof(*addr)); /* it was copied */
    REQUIRE_IS(outcome(&t, id), 0);
    REQUIRE_IS(DO(loopyIoUringListen(l, listening, 16, HOW)), 0);
    socklen_t len = sizeof(*addr);
    REQUIRE(getsockname(listening, (struct sockaddr *)addr, &len) == 0);
    REQUIRE(addr->sin_port != 0);

    told accepted = {.l = l, .stopAt = 99};
    struct sockaddr_in from = {0};
    socklen_t fromLen = sizeof(from);
    const uint64_t acceptId =
        loopyIoUringAccept(l, listening, (struct sockaddr *)&from, &fromLen,
                           SOCK_CLOEXEC, tell, &accepted);
    const int near =
        DO(loopyIoUringSocket(l, AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0, HOW));
    id = loopyIoUringConnect(l, near, (struct sockaddr *)addr, sizeof(*addr),
                             HOW);
    zfree(addr);
    REQUIRE_IS(outcome(&t, id), 0);
    while (loopyIoUringActive(l, acceptId)) {
        DO(loopyIoUringTimeout(l, 1000000, false, HOW));
    }
    const int far = accepted.result;
    REQUIRE(far >= 0 && fcntl(far, F_GETFD) == FD_CLOEXEC);
    struct sockaddr_in mine;
    len = sizeof(mine);
    REQUIRE(getsockname(near, (struct sockaddr *)&mine, &len) == 0);
    REQUIRE(from.sin_port == mine.sin_port && fromLen == sizeof(from));

    char got[16] = {0};
    REQUIRE_IS(DO(loopyIoUringSend(l, near, "question", 8, MSG_NOSIGNAL, HOW)),
               8);
    REQUIRE_IS(DO(loopyIoUringRecv(l, far, got, 16, 0, HOW)), 8);
    REQUIRE(memcmp(got, "question", 8) == 0);
    REQUIRE_IS(DO(loopyIoUringShutdown(l, near, SHUT_WR, HOW)), 0);
    REQUIRE_IS(DO(loopyIoUringRecv(l, far, got, 16, 0, HOW)), 0);
    REQUIRE_IS(DO(loopyIoUringSend(l, near, "x", 1, MSG_NOSIGNAL, HOW)),
               -EPIPE);
    REQUIRE_IS(DO(loopyIoUringSend(l, far, "answer", 6, MSG_NOSIGNAL, HOW)), 6);
    REQUIRE_IS(DO(loopyIoUringRecv(l, near, got, 16, 0, HOW)), 6);
    REQUIRE_IS(DO(loopyIoUringClose(l, near, HOW)), 0);
    REQUIRE_IS(DO(loopyIoUringClose(l, far, HOW)), 0);
    close(listening);
}

TEST(messages) {
    int pair[2];
    pairOf(SOCK_STREAM, pair);
    char a[3] = {0}, b[8] = {0};
    struct iovec out[2] = {{"abc", 3}, {"defgh", 5}};
    struct iovec back[2] = {{a, 3}, {b, 8}};
    struct msghdr send = {.msg_iov = out, .msg_iovlen = 2};
    struct msghdr recv = {.msg_iov = back, .msg_iovlen = 2};
    REQUIRE_IS(DO(loopyIoUringSendmsg(l, pair[0], &send, 0, HOW)), 8);
    REQUIRE_IS(DO(loopyIoUringRecvmsg(l, pair[1], &recv, 0, HOW)), 8);
    REQUIRE(memcmp(a, "abc", 3) == 0 && memcmp(b, "defgh", 5) == 0);

    /* Pieces as one, more than the socket takes at a time; the list of them
     * may go at once. */
    enum { PIECE = 300000 };
    char *big = zmalloc(3 * PIECE), *all = zmalloc(3 * PIECE);
    for (int i = 0; i < 3 * PIECE; i++) {
        big[i] = (char)(i * 7);
    }
    struct iovec *pieces = zmalloc(3 * sizeof(*pieces));
    for (int i = 0; i < 3; i++) {
        pieces[i] = (struct iovec){big + i * PIECE, PIECE};
    }
    told t = {.l = l, .stopAt = 99};
    const uint64_t id =
        loopyIoUringSendBundle(l, pair[0], pieces, 3, MSG_NOSIGNAL, tell, &t);
    zfree(pieces);
    int had = 0;
    while (had < 3 * PIECE) {
        const int32_t n = DO(
            loopyIoUringRecv(l, pair[1], all + had, 3 * PIECE - had, 0, HOW));
        REQUIRE(n > 0);
        had += n;
    }
    while (loopyIoUringActive(l, id)) {
        DO(loopyIoUringTimeout(l, 1000000, false, HOW));
    }
    REQUIRE_IS(t.result, 3 * PIECE);
    REQUIRE(memcmp(big, all, 3 * PIECE) == 0);
    zfree(big);
    zfree(all);
    close(pair[0]);
    close(pair[1]);
}

TEST(datagrams) {
    struct sockaddr_in *to = zcalloc(1, sizeof(*to));
    *to = (struct sockaddr_in){.sin_family = AF_INET,
                               .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    const int near = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
    const int far = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
    socklen_t len = sizeof(*to);
    REQUIRE(bind(far, (struct sockaddr *)to, len) == 0);
    REQUIRE(getsockname(far, (struct sockaddr *)to, &len) == 0);
    told t = {.l = l};
    const uint64_t id = loopyIoUringSendto(l, near, "to you", 6, 0,
                                           (struct sockaddr *)to, len, HOW);
    zfree(to);
    REQUIRE_IS(outcome(&t, id), 6);
    char got[16] = {0};
    REQUIRE_IS(recv(far, got, 16, 0), 6);
    REQUIRE(memcmp(got, "to you", 6) == 0);
    close(near);
    close(far);
}

/* The memory is the caller's again with the callback, which comes once. */
TEST(sending_without_a_copy) {
    NEEDS(SEND_ZC);
    NEEDS(SENDMSG_ZC);
    struct sockaddr_in addr;
    const int listening = listener(&addr);
    const int near = connectedTo(&addr);
    const int far = accept(listening, NULL, NULL);
    enum { SIZE = 100000, ROUNDS = 40 };
    char *out = zmalloc(SIZE), *back = zmalloc(SIZE);
    for (int round = 0; round < ROUNDS; round++) {
        memset(out, 'a' + round % 26, SIZE);
        told t = {.l = l, .stopAt = 99};
        struct iovec piece = {out, SIZE};
        struct msghdr msg = {.msg_iov = &piece, .msg_iovlen = 1};
        const uint64_t id =
            round % 2 ? loopyIoUringSendmsgZeroCopy(l, near, &msg, MSG_WAITALL,
                                                    tell, &t)
                      : loopyIoUringSendZeroCopy(l, near, out, SIZE,
                                                 MSG_WAITALL, tell, &t);
        REQUIRE(id != 0);
        int had = 0;
        bool reused = false;
        while (had < SIZE) {
            if (!reused && !loopyIoUringActive(l, id)) {
                memset(out, '!', SIZE); /* what is on its way must not change */
                reused = true;
            }
            const int32_t n =
                DO(loopyIoUringRecv(l, far, back + had, 30000, 0, HOW));
            REQUIRE(n > 0);
            had += n;
        }
        while (loopyIoUringActive(l, id)) {
            DO(loopyIoUringTimeout(l, 1000000, false, HOW));
        }
        REQUIRE_IS(t.calls, 1);
        REQUIRE_IS(t.result, SIZE);
        for (int i = 0; i < SIZE; i++) {
            REQUIRE_IS(back[i], 'a' + round % 26);
        }
    }
    /* One that fails tells once as well. */
    REQUIRE_IS(DO(loopyIoUringSendZeroCopy(l, -1, out, 1, 0, HOW)), -EBADF);
    zfree(out);
    zfree(back);
    close(near);
    close(far);
    close(listening);
}

TEST(accepting_many) {
    NEEDS_LINUX_5_19;
    struct sockaddr_in addr;
    const int listening = listener(&addr);
    enum { CALLERS = 30 };
    told t = {.l = l, .stopAt = CALLERS};
    const uint64_t id =
        loopyIoUringAcceptMultishot(l, listening, SOCK_CLOEXEC, HOW);
    int near[CALLERS];
    for (int i = 0; i < CALLERS; i++) {
        near[i] = connectedTo(&addr);
    }
    loopyMain(l);
    REQUIRE_IS(t.calls, CALLERS);
    REQUIRE(loopyIoUringActive(l, id));
    for (int i = 0; i < CALLERS; i++) {
        REQUIRE(t.results[i] >= 0);
        REQUIRE_IS(fcntl(t.results[i], F_GETFD), FD_CLOEXEC);
        close(t.results[i]);
        close(near[i]);
    }
    t.stopAt = 0;
    REQUIRE(loopyIoUringCancel(l, id));
    REQUIRE_IS(outcome(&t, id), -ECANCELED);
    close(listening);
}

/* Sockets that are slots, never descriptors */
TEST(sockets_in_slots) {
    struct sockaddr_in addr;
    const int listening = listener(&addr);
    const int slots[4] = {-1, -1, -1, -1};
    REQUIRE(loopyIoUringRegisterFiles(l, slots, 4));
    REQUIRE_IS(DO(loopyIoUringSocketDirect(
                   l, AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0, 2, HOW)),
               0);
    const int any = DO(loopyIoUringSocketDirect(l, AF_INET, SOCK_STREAM, 0,
                                                LOOPY_IOURING_ANY_SLOT, HOW));
    REQUIRE(any == 0 || any == 1 || any == 3);
    const int near = connectedTo(&addr);
    const uint32_t slot = any == 3 ? 1 : 3;
    REQUIRE_IS(DO(loopyIoUringAcceptDirect(l, listening, NULL, NULL,
                                           SOCK_CLOEXEC, slot, HOW)),
               0);
    REQUIRE_IS(write(near, "into a slot", 11), 11);
    char got[16] = {0};
    REQUIRE_IS(DO(loopyIoUringReadFixedFile(l, slot, got, 16, 0, HOW)), 11);
    REQUIRE(memcmp(got, "into a slot", 11) == 0);
    REQUIRE_IS(DO(loopyIoUringWriteFixedFile(l, slot, "back", 4, 0, HOW)), 4);
    REQUIRE_IS(read(near, got, 16), 4);
    REQUIRE_IS(DO(loopyIoUringCloseDirect(l, slot, HOW)), 0);
    REQUIRE_IS(read(near, got, 16), 0); /* it was the only holder */
    close(near);
    close(listening);
}

/* ====================================================================
 * Buffer pools
 * ==================================================================== */

typedef struct stream {
    told self;
    char got[8192];
    size_t had;
    size_t want;
    loopyIoUringBufferPool *freeHere;
} stream;
static void take(void *userData, int32_t result, const void *data) {
    stream *s = userData;
    s->self.calls++;
    s->self.result = result;
    REQUIRE((data != NULL) == (result > 0));
    if (result > 0) {
        REQUIRE(s->had + (size_t)result <= sizeof(s->got));
        memcpy(s->got + s->had, data, (size_t)result);
        s->had += (size_t)result;
    }
    if (s->freeHere) {
        loopyIoUringBufferPoolFree(s->freeHere);
        REQUIRE(!data || ((const char *)data)[0] == s->got[s->had - result]);
        s->freeHere = NULL;
    }
    if (result <= 0 || s->had >= s->want) {
        loopyStop(s->self.l);
    }
}

TEST(pooled_streams) {
    NEEDS_LINUX_6_0;
    int pair[2];
    pairOf(SOCK_STREAM, pair);
    loopyIoUringBufferPool *pool = loopyIoUringBufferPoolNew(l, 16, 3);
    REQUIRE(pool);
    REQUIRE(!loopyIoUringBufferPoolNew(l, 16, 40000) && errno == EINVAL);
    REQUIRE(!loopyIoUringBufferPoolNew(l, 0, 4));
    stream s = {.self.l = l};
    uint64_t id = loopyIoUringRecvMultishot(l, pair[0], pool, 0, take, &s);
    REQUIRE(id != 0);
    char sent[8192];
    size_t out = 0;
    int ended = 0;
    /* Hundreds of times the buffers there are: each is given back. */
    while (out < 6000) {
        const size_t n = 1 + (size_t)rand() % 100;
        for (size_t i = 0; i < n; i++) {
            sent[out + i] = (char)rand();
        }
        REQUIRE_IS(write(pair[1], sent + out, n), n);
        out += n;
        s.want = out;
        while (s.had < out) {
            loopyMain(l);
            if (!loopyIoUringActive(l, id)) {
                REQUIRE_IS(s.self.result, -ENOBUFS);
                ended++;
                id = loopyIoUringRecvMultishot(l, pair[0], pool, 0, take, &s);
            }
        }
    }
    REQUIRE(s.had == out && memcmp(sent, s.got, out) == 0);
    printf("%s: %zu bytes in %d buffers of 16, %d times all in use\n", running,
           out, s.self.calls, ended);

    /* The other side ends */
    shutdown(pair[1], SHUT_WR);
    s.want = SIZE_MAX;
    loopyMain(l);
    REQUIRE_IS(s.self.result, 0);
    REQUIRE(!loopyIoUringActive(l, id));
    loopyIoUringBufferPoolFree(pool);
    close(pair[0]);
    close(pair[1]);
}

TEST(freeing_a_pool) {
    NEEDS_LINUX_6_0;
    int pair[2], pair2[2];
    pairOf(SOCK_STREAM, pair);
    pairOf(SOCK_STREAM, pair2);
    /* From its own callback, with that and another operation using it */
    stream s = {.self.l = l, .want = 1}, other = {.self.l = l};
    s.freeHere = loopyIoUringBufferPoolNew(l, 64, 2);
    const uint64_t id =
        loopyIoUringRecvMultishot(l, pair[0], s.freeHere, 0, take, &s);
    const uint64_t id2 =
        loopyIoUringRecvMultishot(l, pair2[0], s.freeHere, 0, take, &other);
    REQUIRE(id && id2);
    REQUIRE_IS(write(pair[1], "hello", 5), 5);
    while (loopyIoUringActive(l, id) || loopyIoUringActive(l, id2)) {
        loopyMain(l);
    }
    REQUIRE(s.had == 5 && memcmp(s.got, "hello", 5) == 0);
    REQUIRE_IS(s.self.result, -ECANCELED);
    REQUIRE_IS(other.self.result, -ECANCELED);

    /* Groups are found again: far more pools than there could be at once */
    for (int i = 0; i < 1000; i++) {
        loopyIoUringBufferPool *a = loopyIoUringBufferPoolNew(l, 8, 5);
        loopyIoUringBufferPool *b = loopyIoUringBufferPoolNew(l, 8, 8);
        REQUIRE(a && b);
        loopyIoUringBufferPoolFree(i % 2 ? a : b);
        loopyIoUringBufferPoolFree(i % 2 ? b : a);
    }
    loopyIoUringBufferPoolFree(NULL);
    for (int i = 0; i < 2; i++) {
        close(pair[i]);
        close(pair2[i]);
    }
}

TEST(pooled_reads) {
    NEEDS_LINUX_5_19;
    const int fd = fileWith("pooled", "0123456789");
    loopyIoUringBufferPool *pool = loopyIoUringBufferPoolNew(l, 4, 1);
    for (int i = 0; i < 10; i++) { /* one buffer, ten times */
        stream s = {.self.l = l, .want = 1};
        REQUIRE(loopyIoUringReadPooled(l, fd, pool, i, take, &s));
        loopyMain(l);
        REQUIRE_IS(s.self.result, i <= 6 ? 4 : 10 - i);
        REQUIRE_IS(s.got[0], '0' + i);
    }
    close(fd);

    NEEDS(READ_MULTISHOT);
    int ends[2];
    REQUIRE(pipe2(ends, O_CLOEXEC | O_NONBLOCK) == 0);
    stream s = {.self.l = l};
    const uint64_t id = loopyIoUringReadMultishot(l, ends[0], pool, take, &s);
    for (size_t i = 0; i < 20; i++) {
        REQUIRE_IS(write(ends[1], "abc", 3), 3);
        s.want = 3 * (i + 1);
        loopyMain(l);
        REQUIRE_IS(s.had, s.want);
        REQUIRE(memcmp(s.got + 3 * i, "abc", 3) == 0);
        REQUIRE(loopyIoUringActive(l, id));
    }
    close(ends[1]);
    loopyMain(l);
    REQUIRE_IS(s.self.result, 0);
    close(ends[0]);
}

typedef struct letters {
    told self;
    struct sockaddr_in from[8];
    char text[8][16];
    size_t len[8];
    uint32_t flags[8];
} letters;
static void takeLetter(void *userData, int32_t result,
                       const loopyIoUringMessage *m) {
    letters *s = userData;
    const int i = s->self.calls++;
    s->self.result = result;
    if (m) {
        REQUIRE(m->nameLen == sizeof(s->from[i]) && m->payloadLen <= 16);
        memcpy(&s->from[i], m->name, m->nameLen);
        memcpy(s->text[i], m->payload, m->payloadLen);
        s->len[i] = m->payloadLen;
        s->flags[i] = m->flags;
    }
    if (!m || s->self.calls >= s->self.stopAt) {
        loopyStop(s->self.l);
    }
}
TEST(pooled_messages) {
    NEEDS_LINUX_6_0;
    struct sockaddr_in to = {.sin_family = AF_INET,
                             .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    socklen_t len = sizeof(to);
    const int far = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
    REQUIRE(bind(far, (struct sockaddr *)&to, len) == 0);
    REQUIRE(getsockname(far, (struct sockaddr *)&to, &len) == 0);
    int near[2];
    struct sockaddr_in mine[2];
    for (int i = 0; i < 2; i++) {
        near[i] = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
        len = sizeof(mine[i]);
        REQUIRE(connect(near[i], (struct sockaddr *)&to, sizeof(to)) == 0);
        REQUIRE(getsockname(near[i], (struct sockaddr *)&mine[i], &len) == 0);
    }
    /* Room for 16 bytes of message behind the head and the name, and a buffer
     * for each message even if all come at once */
    loopyIoUringBufferPool *pool =
        loopyIoUringBufferPoolNew(l, 16 + sizeof(to) + 16, 8);
    static letters s; /* told once more, as the loop is deleted */
    s = (letters){.self = {.l = l, .stopAt = 5}};
    const uint64_t id = loopyIoUringRecvmsgMultishot(l, far, pool, sizeof(to),
                                                     0, 0, takeLetter, &s);
    REQUIRE(id != 0);
    for (int i = 0; i < 5; i++) {
        char text[32];
        const int n = snprintf(text, sizeof(text), "letter %d%s", i,
                               i == 4 ? " that is too long" : "");
        REQUIRE_IS(write(near[i % 2], text, (size_t)n), n);
    }
    loopyMain(l);
    REQUIRE_IS(s.self.calls, 5);
    REQUIRE(loopyIoUringActive(l, id));
    for (int i = 0; i < 4; i++) {
        char text[16];
        snprintf(text, sizeof(text), "letter %d", i);
        REQUIRE(s.len[i] == 8 && memcmp(s.text[i], text, 8) == 0);
        REQUIRE_IS(s.from[i].sin_port, mine[i % 2].sin_port);
        REQUIRE_IS(s.flags[i] & MSG_TRUNC, 0);
    }
    REQUIRE(s.len[4] == 16 && s.flags[4] & MSG_TRUNC);
    REQUIRE(memcmp(s.text[4], "letter 4 that is", 16) == 0);
    close(far);
    close(near[0]);
    close(near[1]);
}

/* ====================================================================
 * loopy's own files
 * ==================================================================== */

typedef struct fsTold {
    loopyLoop *l;
    int calls;
    ssize_t result;
    int error;
} fsTold;
static void fsDone(loopyLoop *l, loopyFSRequest *req, ssize_t result,
                   void *userData) {
    fsTold *t = userData;
    (void)req;
    t->calls++;
    t->result = result;
    t->error = errno;
    loopyStop(l);
}
TEST(file_requests) {
    fsTold t = {.l = l};
    char *buf = zcalloc(1, 16);
    const int fd = fileWith("request", "0123456789");
    loopyFSRequest *req = loopyFSRead(l, fd, buf, 4, 2, fsDone, &t);
    loopyMain(l);
    REQUIRE(t.calls == 1 && t.result == 4 && memcmp(buf, "2345", 4) == 0);
    loopyFSRequestFree(req);

    /* An error is -1 and errno, whoever carried the operation */
    req = loopyFSOpen(l, in("nowhere/at/all"), O_RDONLY, 0, fsDone, &t);
    loopyMain(l);
    REQUIRE_IS(t.result, -1);
    REQUIRE_IS(t.error, ENOENT);
    loopyFSRequestFree(req);

    /* Cancelled, and freed before it is done */
    int pair[2];
    pairOf(SOCK_STREAM, pair);
    req = loopyFSRead(l, pair[0], buf, 16, -1, fsDone, &t);
    REQUIRE(loopyFSCancel(req));
    loopyMain(l);
    REQUIRE_IS(t.calls, 3);
    REQUIRE_IS(t.result, -1);
    REQUIRE_IS(t.error, ECANCELED);
    loopyFSRequestFree(req);
    req = loopyFSRead(l, pair[0], buf, 16, -1, fsDone, &t);
    loopyFSRequestFree(req);
    REQUIRE_IS(DO(loopyIoUringTimeout(l, 20000000, false, HOW)), -ETIME);
    REQUIRE_IS(t.calls, 3); /* nobody is left to tell */
    zfree(buf);
    close(fd);
    close(pair[0]);
    close(pair[1]);
}

/* ==================================================================== */

int main(int argc, char **argv) {
    const char *base = getenv("TMPDIR");
    snprintf(directory, sizeof(directory), "%.40s/loopy-iouring-XXXXXX",
             base ? base : ".");
    if (!mkdtemp(directory)) {
        perror(directory);
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);
    int ran = 0;
    for (const testCase *t = tests; t; t = t->next) {
        if (argc > 1 && strcmp(argv[1], t->name) != 0) {
            continue;
        }

        running = t->name;
        alarm(80); /* a loop that never wakes */
        loopyLoop *l = loopyNew(64);
        if (!loopyUsingIoUring(l)) {
            fprintf(stderr, "this machine allows no io_uring\n");
            return getenv("LOOPY_IOURING_REQUIRE_ALL") ? 1 : 77;
        }
        t->run(l);
        loopyDelete(l);
        printf("%s: passes\n", t->name);
        ran++;
    }
    char command[128];
    snprintf(command, sizeof(command), "rm -rf -- '%s'", directory);
    return ran && system(command) == 0 ? 0 : 1;
}
