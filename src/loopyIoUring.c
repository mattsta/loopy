/* loopyIoUring.c - operations carried by io_uring, for a loop on epoll
 *
 * Copyright 2024 Matt Stancliff <matt@genges.com>
 *
 * Licensed under the Apache License, Version 2.0
 *
 * THE LOOP STAYS ON EPOLL.  Which descriptors are ready is epoll's to say, as
 * without this file.  The ring carries operations only, and its descriptor is
 * one more in the epoll set: it is readable when completions wait.
 *
 * What holds, and who holds it:
 *
 *  - Room and records are taken for all entries of a submission before the
 *    kernel can see any: a refusal leaves nothing behind.  (ringSubmit)
 *  - An entry the kernel can see is never taken back and never reported as not
 *    submitted.  It is offered until the kernel takes it.  (ringFlush)
 *  - An id is a record's place and the generation of its use, so a completion
 *    finds the operation it is of, or none.  (ringComplete)
 *  - A record ends with the last completion of its operation, and before the
 *    callback, which may submit the next one into it.  (ringComplete)
 *  - A completion is off the queue before its callback runs, so nothing the
 *    callback does can bring it again.  (ringReap)
 *  - When a loop is gone, the kernel holds none of the memory it was given, and
 *    every callback has run.  (loopyIoUringEnd)
 *  - The ring is of the process that made it.  A forked child has the mapping,
 *    and would take its parent's completions and submit in its name: it touches
 *    nothing, and lets go of all of it.  (isMine)
 *  - What this kernel cannot do, and would refuse where nobody is told, is
 * asked of it beforehand.  (ringTries)
 */

#include "loopyIoUring.h"
#include "loopyInternal.h"

#include "../deps/datakit/src/datakit.h"

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <stdatomic.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>

/* ====================================================================
 * What the kernel defines
 *
 * Written out here, since the headers of the machine that builds may be older
 * than the kernel that runs.  scripts/check_iouring_constants.py compares
 * them with <linux/io_uring.h>.
 * ==================================================================== */

#ifndef MADV_WIPEONFORK
#define MADV_WIPEONFORK 18
#endif

#ifndef __NR_io_uring_setup
#define __NR_io_uring_setup 425
#define __NR_io_uring_enter 426
#define __NR_io_uring_register 427
#endif

enum {
    IORING_SETUP_COOP_TASKRUN = 1U << 8,

    IORING_FEAT_SINGLE_MMAP = 1U << 0,
    IORING_FEAT_NODROP = 1U << 1,
    IORING_FEAT_SUBMIT_STABLE = 1U << 2,

    IORING_ENTER_GETEVENTS = 1U << 0,
    IORING_SQ_CQ_OVERFLOW = 1U << 1,

    IORING_REGISTER_BUFFERS = 0,
    IORING_UNREGISTER_BUFFERS = 1,
    IORING_REGISTER_FILES = 2,
    IORING_UNREGISTER_FILES = 3,
    IORING_REGISTER_FILES_UPDATE = 6,
    IORING_REGISTER_PROBE = 8,
    IORING_REGISTER_PBUF_RING = 22,
    IORING_UNREGISTER_PBUF_RING = 23,
    IORING_REGISTER_SYNC_CANCEL = 24,

    IO_URING_OP_SUPPORTED = 1U << 0,

    /* sqe->flags */
    IOSQE_FIXED_FILE = 1U << 0,
    IOSQE_IO_LINK = 1U << 2,
    IOSQE_IO_HARDLINK = 1U << 3,
    IOSQE_BUFFER_SELECT = 1U << 5,

    /* cqe->flags */
    IORING_CQE_F_BUFFER = 1U << 0,
    IORING_CQE_F_MORE = 1U << 1,
    IORING_CQE_F_NOTIF = 1U << 3,
    IORING_CQE_BUFFER_SHIFT = 16,

    IORING_FSYNC_DATASYNC = 1U << 0,
    IORING_TIMEOUT_ABS = 1U << 0,
    IORING_TIMEOUT_UPDATE = 1U << 1,
    IORING_POLL_ADD_MULTI = 1U << 0,
    IORING_POLL_UPDATE_EVENTS = 1U << 1,
    IORING_ASYNC_CANCEL_ALL = 1U << 0,
    IORING_ASYNC_CANCEL_FD = 1U << 1,
    IORING_ASYNC_CANCEL_ANY = 1U << 2,
    IORING_RECV_MULTISHOT = 1U << 1,
    IORING_ACCEPT_MULTISHOT = 1U << 0,
};

#define IORING_FILE_INDEX_ALLOC (~0U)
#define IORING_OFF_SQ_RING 0ULL
#define IORING_OFF_SQES 0x10000000ULL

/* struct io_uring_sqe, with one name for each place */
typedef struct ringEntry {
    uint8_t opcode;
    uint8_t flags;
    uint16_t ioprio;
    int32_t fd;
    uint64_t off; /* or addr2 */
    uint64_t addr;
    uint32_t len;
    uint32_t opFlags; /* each operation's own */
    uint64_t userData;
    uint16_t bufIndex; /* or the group to choose a buffer from */
    uint16_t personality;
    uint32_t fileIndex; /* or splice_fd_in */
    uint64_t addr3;
    uint64_t pad;
} ringEntry;
_Static_assert(sizeof(ringEntry) == 64, "the size of struct io_uring_sqe");

typedef struct ringCompletion {
    uint64_t userData;
    int32_t result;
    uint32_t flags;
} ringCompletion;

typedef struct ringSetup {
    uint32_t sqEntries, cqEntries, flags, sqThreadCpu, sqThreadIdle, features,
        wqFd, resv[3];
    struct {
        uint32_t head, tail, ringMask, ringEntries, flags, dropped, array,
            resv1;
        uint64_t userAddr;
    } sqOff;
    struct {
        uint32_t head, tail, ringMask, ringEntries, overflow, cqes, flags,
            resv1;
        uint64_t userAddr;
    } cqOff;
} ringSetup;
_Static_assert(sizeof(ringSetup) == 120, "the size of io_uring_params");

typedef struct ringProbe {
    uint8_t lastOp, opsLen;
    uint16_t resv;
    uint32_t resv2[3];
    struct {
        uint8_t op, resv;
        uint16_t flags;
        uint32_t resv2;
    } ops[256];
} ringProbe;

/* struct __kernel_timespec */
typedef struct ringTime {
    int64_t sec;
    int64_t nsec;
} ringTime;

/* struct io_uring_buf: the tail of the buffer ring is the resv of the first */
typedef struct ringBuffer {
    uint64_t addr;
    uint32_t len;
    uint16_t id;
    uint16_t resv;
} ringBuffer;
_Static_assert(sizeof(ringBuffer) == 16, "the size of struct io_uring_buf");

typedef struct ringBufferReg {
    uint64_t ringAddr;
    uint32_t ringEntries;
    uint16_t group;
    uint16_t flags;
    uint64_t resv[3];
} ringBufferReg;

/* struct io_uring_sync_cancel_reg */
typedef struct ringSyncCancel {
    uint64_t addr;
    int32_t fd;
    uint32_t flags;
    ringTime timeout;
    uint8_t opcode;
    uint8_t pad[7];
    uint64_t pad2[3];
} ringSyncCancel;
_Static_assert(sizeof(ringSyncCancel) == 64, "the size of its struct");

static int ringEnter(int fd, uint32_t submit, uint32_t wait, uint32_t flags) {
    return (int)syscall(__NR_io_uring_enter, fd, submit, wait, flags, NULL, 0);
}

static int ringRegister(int fd, uint32_t what, const void *arg, uint32_t n) {
    return (int)syscall(__NR_io_uring_register, fd, what, arg, n);
}

/* ====================================================================
 * The ring and its records
 * ==================================================================== */

enum {
    RING_ENTRIES = 256,

    /* Records stand in blocks that never move: the kernel reads the time of a
     * timeout out of one. */
    RECORDS_A_BLOCK = 64,
};

/* One operation, from its submission to its last completion */
typedef struct ringRecord {
    uint32_t generation; /* of this use of the place; never 0 when in use */
    bool live;
    bool zeroCopy; /* told once, when the kernel is done with the memory */
    int32_t result;
    ringTime time; /* what the kernel reads for a timeout */
    void *own;     /* what else it reads and this file made; freed at the end */
    loopyIoUringCallback *cb;
    loopyIoUringBufferCallback *bufferCb;
    loopyIoUringMessageCallback *messageCb;
    void *userData;
    loopyIoUringBufferPool *pool;
    uint32_t nextFree; /* place + 1, or 0 */
} ringRecord;

struct loopyIoUringRing {
    int fd;
    const volatile uint32_t *mine; /* on a page that is zero in a child */
    bool closing;
    bool cancelsFiles;    /* Linux 5.19 */
    bool updatesPolls;    /* Linux 5.13 */
    bool updatesTimeouts; /* Linux 5.11 */

    void *rings;
    size_t ringsSize;
    ringEntry *entries;
    size_t entriesSize;

    _Atomic uint32_t *sqHead;
    _Atomic uint32_t *sqTail;
    _Atomic uint32_t *sqFlags;
    uint32_t sqMask;
    _Atomic uint32_t *cqHead;
    _Atomic uint32_t *cqTail;
    _Atomic uint32_t *cqLost; /* completions the kernel could not keep */
    uint32_t cqMask;
    ringCompletion *completions;

    bool supported[256];

    ringRecord **blocks;
    uint32_t blockCount;
    uint32_t firstFree; /* place + 1, or 0 */
    uint32_t live;

    struct iovec *buffers; /* the registered ones */
    uint32_t bufferCount;
    uint32_t fileCount;
    loopyIoUringBufferPool *pools;
};

struct loopyIoUringBufferPool {
    loopyLoop *l;
    loopyIoUringBufferPool *next;
    uint8_t *memory;
    ringBuffer *ring;
    size_t ringSize;
    uint32_t mask;
    uint32_t bufferSize;
    uint32_t count;
    uint32_t users; /* operations that take from it, and callbacks reading it */
    uint16_t group;
    uint16_t tail;
    bool gone; /* freed by its owner: goes with its last user */
};

/* What a caller of ringSubmit() asks for */
typedef struct ringRequest {
    ringEntry entry;
    loopyIoUringCallback *cb;
    loopyIoUringBufferCallback *bufferCb;
    loopyIoUringMessageCallback *messageCb;
    void *userData;
    loopyIoUringBufferPool *pool;
    ringTime time;
    enum { TIME_NONE, TIME_AT_ADDR, TIME_AT_OFF } timeAt;
    bool zeroCopy;
    void *own;
} ringRequest;

static bool isMine(const loopyIoUringRing *r) {
    return *r->mine;
}

/* The ring of a loop, or NULL if there is none for this process. */
static loopyIoUringRing *ringOf(const loopyLoop *l) {
    return l && l->ring && isMine(l->ring) ? l->ring : NULL;
}

static uint64_t at(const void *p) {
    return (uint64_t)(uintptr_t)p;
}

static ringRecord *recordAt(const loopyIoUringRing *r, uint32_t place) {
    return &r->blocks[place / RECORDS_A_BLOCK][place % RECORDS_A_BLOCK];
}

/* An id is never 0: its low half is a place + 1. */
static uint64_t idOf(const ringRecord *rec, uint32_t place) {
    return (uint64_t)rec->generation << 32 | (place + 1);
}

/* The live record of an id, or NULL. */
static ringRecord *recordOf(const loopyIoUringRing *r, uint64_t id) {
    const uint32_t place = (uint32_t)id - 1;
    if ((uint32_t)id == 0 || place >= r->blockCount * RECORDS_A_BLOCK) {
        return NULL;
    }

    ringRecord *rec = recordAt(r, place);
    return rec->live && rec->generation == id >> 32 ? rec : NULL;
}

/* Have 'n' free records.  Returns false on out of memory. */
static bool reserveRecords(loopyIoUringRing *r, uint32_t n) {
    while (r->blockCount * RECORDS_A_BLOCK - r->live < n) {
        ringRecord **blocks =
            zrealloc(r->blocks, (r->blockCount + 1) * sizeof(*blocks));
        if (!blocks) {
            return false;
        }

        r->blocks = blocks;
        ringRecord *block = zcalloc(RECORDS_A_BLOCK, sizeof(*block));
        if (!block) {
            return false;
        }

        const uint32_t first = r->blockCount * RECORDS_A_BLOCK;
        for (uint32_t i = 0; i < RECORDS_A_BLOCK; i++) {
            block[i].nextFree =
                i + 1 < RECORDS_A_BLOCK ? first + i + 2 : r->firstFree;
        }

        r->blocks[r->blockCount++] = block;
        r->firstFree = first + 1;
    }

    return true;
}

static void releaseRecord(loopyIoUringRing *r, ringRecord *rec,
                          uint32_t place) {
    zfree(rec->own);
    *rec =
        (ringRecord){.generation = rec->generation, .nextFree = r->firstFree};
    r->firstFree = place + 1;
    r->live--;
}

/* ====================================================================
 * Submission
 * ==================================================================== */

static uint32_t ringPending(const loopyIoUringRing *r) {
    return atomic_load_explicit(r->sqTail, memory_order_relaxed) -
           atomic_load_explicit(r->sqHead, memory_order_acquire);
}

/* Offer the kernel all entries.  Returns whether it took them; if not, it has
 * no memory or too many completions wait, and they stay for the next time. */
static bool ringFlush(loopyIoUringRing *r) {
    uint32_t pending;
    while ((pending = ringPending(r))) {
        const int taken = ringEnter(r->fd, pending, 0, 0);
        if (taken == 0 || (taken < 0 && errno != EINTR)) {
            return false;
        }
    }

    return true;
}

/* Submit all requests or none.  Returns the id of the first, or 0 with errno
 * set and nothing submitted; the requests' own memory is freed then. */
static uint64_t ringSubmit(loopyLoop *l, ringRequest *requests, uint32_t n) {
    loopyIoUringRing *r = ringOf(l);
    int refused = 0;
    if (!r) {
        refused = ENOSYS;
    } else if (r->closing) {
        refused = ECANCELED;
    } else if (n == 0 || n > RING_ENTRIES) {
        refused = EINVAL;
    } else {
        for (uint32_t i = 0; i < n; i++) {
            if (!r->supported[requests[i].entry.opcode]) {
                refused = EOPNOTSUPP;
            }
        }
    }

    if (!refused && RING_ENTRIES - ringPending(r) < n) {
        ringFlush(r);
        refused = RING_ENTRIES - ringPending(r) < n ? EAGAIN : 0;
    }

    if (!refused && !reserveRecords(r, n)) {
        refused = ENOMEM;
    }

    if (refused) {
        for (uint32_t i = 0; i < n; i++) {
            zfree(requests[i].own);
        }

        errno = refused;
        return 0;
    }

    uint64_t firstId = 0;
    const uint32_t tail = atomic_load_explicit(r->sqTail, memory_order_relaxed);
    for (uint32_t i = 0; i < n; i++) {
        const ringRequest *q = &requests[i];
        const uint32_t place = r->firstFree - 1;
        ringRecord *rec = recordAt(r, place);
        r->firstFree = rec->nextFree;
        r->live++;
        const uint32_t generation = rec->generation + 1;
        *rec = (ringRecord){
            .generation = generation ? generation : 1,
            .live = true,
            .zeroCopy = q->zeroCopy,
            .time = q->time,
            .own = q->own,
            .cb = q->cb,
            .bufferCb = q->bufferCb,
            .messageCb = q->messageCb,
            .userData = q->userData,
            .pool = q->pool,
        };
        if (rec->pool) {
            rec->pool->users++;
        }

        ringEntry *entry = &r->entries[(tail + i) & r->sqMask];
        *entry = q->entry;
        entry->userData = idOf(rec, place);
        if (q->timeAt == TIME_AT_ADDR) {
            entry->addr = at(&rec->time);
        } else if (q->timeAt == TIME_AT_OFF) {
            entry->off = at(&rec->time);
        }

        firstId = firstId ? firstId : entry->userData;
    }

    atomic_store_explicit(r->sqTail, tail + n, memory_order_release);
    return firstId;
}

static uint64_t submitOne(loopyLoop *l, ringRequest request) {
    return ringSubmit(l, &request, 1);
}

/* An entry that no record waits for: what comes of it is dropped. */
static bool submitSilent(loopyIoUringRing *r, ringEntry entry) {
    if (!isMine(r) || !r->supported[entry.opcode] ||
        (ringPending(r) == RING_ENTRIES && !ringFlush(r))) {
        return false;
    }

    const uint32_t tail = atomic_load_explicit(r->sqTail, memory_order_relaxed);
    entry.userData = 0;
    r->entries[tail & r->sqMask] = entry;
    atomic_store_explicit(r->sqTail, tail + 1, memory_order_release);
    return true;
}

static bool cancelId(loopyIoUringRing *r, uint64_t id) {
    return submitSilent(r, (ringEntry){.opcode = LOOPY_IOURING_ASYNC_CANCEL,
                                       .fd = -1,
                                       .addr = id});
}

/* ====================================================================
 * Buffer pools
 *
 * A ring of buffers the kernel takes from by itself.  Its tail is this side's,
 * and counts on past 16 bits.
 * ==================================================================== */

static void poolGive(loopyIoUringBufferPool *pool, uint16_t id) {
    /* Field by field: the last of the first entry is the tail. */
    ringBuffer *b = &pool->ring[pool->tail & pool->mask];
    b->addr = at(pool->memory + (size_t)id * pool->bufferSize);
    b->len = pool->bufferSize;
    b->id = id;
    pool->tail++;
}

static void poolPublish(loopyIoUringBufferPool *pool) {
    atomic_store_explicit((_Atomic uint16_t *)&pool->ring[0].resv, pool->tail,
                          memory_order_release);
}

static void poolDestroy(loopyIoUringBufferPool *pool) {
    loopyIoUringRing *r = pool->l->ring;
    for (loopyIoUringBufferPool **p = &r->pools; *p; p = &(*p)->next) {
        if (*p == pool) {
            *p = pool->next;
            break;
        }
    }

    if (isMine(r)) {
        const ringBufferReg reg = {.group = pool->group};
        ringRegister(r->fd, IORING_UNREGISTER_PBUF_RING, &reg, 1);
    }

    munmap(pool->ring, pool->ringSize);
    zfree(pool->memory);
    zfree(pool);
}

static void poolLeave(loopyIoUringBufferPool *pool) {
    if (--pool->users == 0 && pool->gone) {
        poolDestroy(pool);
    }
}

loopyIoUringBufferPool *
loopyIoUringBufferPoolNew(loopyLoop *l, uint32_t bufferSize, uint32_t count) {
    loopyIoUringRing *r = ringOf(l);
    if (!r || !bufferSize || !count || count > 32768) {
        errno = r ? EINVAL : ENOSYS;
        return NULL;
    }

    /* The lowest group nobody has */
    uint16_t group = 0;
    for (const loopyIoUringBufferPool *p = r->pools; p;) {
        const bool taken = p->group == group;
        group += taken;
        p = taken ? r->pools : p->next;
    }

    loopyIoUringBufferPool *pool = zcalloc(1, sizeof(*pool));
    if (!pool) {
        return NULL;
    }

    uint32_t slots = 1;
    while (slots < count) {
        slots *= 2;
    }

    pool->l = l;
    pool->group = group;
    pool->mask = slots - 1;
    pool->bufferSize = bufferSize;
    pool->count = count;
    pool->memory = zmalloc((size_t)bufferSize * count);
    pool->ringSize = slots * sizeof(ringBuffer);
    pool->ring = mmap(NULL, pool->ringSize, PROT_READ | PROT_WRITE,
                      MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    const ringBufferReg reg = {
        .ringAddr = at(pool->ring), .ringEntries = slots, .group = group};
    if (!pool->memory || pool->ring == MAP_FAILED ||
        ringRegister(r->fd, IORING_REGISTER_PBUF_RING, &reg, 1) != 0) {
        const int why = errno;
        if (pool->ring != MAP_FAILED) {
            munmap(pool->ring, pool->ringSize);
        }

        zfree(pool->memory);
        zfree(pool);
        errno = why;
        return NULL;
    }

    for (uint32_t i = 0; i < count; i++) {
        poolGive(pool, (uint16_t)i);
    }

    poolPublish(pool);
    pool->next = r->pools;
    r->pools = pool;
    return pool;
}

void loopyIoUringBufferPoolFree(loopyIoUringBufferPool *pool) {
    if (!pool || pool->gone) {
        return;
    }

    pool->gone = true;
    pool->users++; /* for the length of this call */
    const loopyIoUringRing *r = pool->l->ring;
    for (uint32_t i = 0; i < r->blockCount * RECORDS_A_BLOCK; i++) {
        const ringRecord *rec = recordAt(r, i);
        if (rec->live && rec->pool == pool) {
            cancelId(pool->l->ring, idOf(rec, i));
        }
    }

    poolLeave(pool);
}

/* ====================================================================
 * Completion
 * ==================================================================== */

/* What the kernel puts at the start of a buffer for a message
 * (struct io_uring_recvmsg_out) */
typedef struct messageHead {
    uint32_t nameLen;
    uint32_t controlLen;
    uint32_t payloadLen;
    uint32_t flags;
} messageHead;

/* Take a message apart.  'asked' is the header the operation was made with,
 * which says how much room was kept for the name and the control data. */
static bool readMessage(uint8_t *buffer, int32_t result,
                        const struct msghdr *asked, loopyIoUringMessage *out) {
    messageHead head;
    const size_t fixed =
        sizeof(head) + asked->msg_namelen + asked->msg_controllen;
    if (result < 0 || (size_t)result < fixed) {
        return false;
    }

    memcpy(&head, buffer, sizeof(head));
    const size_t came = (size_t)result - fixed;
    *out = (loopyIoUringMessage){
        .name = buffer + sizeof(head),
        .nameLen = head.nameLen < asked->msg_namelen ? head.nameLen
                                                     : asked->msg_namelen,
        .control = buffer + sizeof(head) + asked->msg_namelen,
        .controlLen = head.controlLen,
        .payload = buffer + fixed,
        .payloadLen = head.payloadLen < came ? head.payloadLen : came,
        .flags = head.flags,
    };
    return true;
}

/* Returns whether an operation told somebody something, or ended. */
static bool ringComplete(loopyIoUringRing *r, const ringCompletion *c) {
    ringRecord *rec = recordOf(r, c->userData);
    if (!rec) {
        return false;
    }

    const bool more = c->flags & IORING_CQE_F_MORE;
    int32_t result = c->result;
    if (rec->zeroCopy) {
        if (more) {
            rec->result = result; /* sent; the memory is still being read */
            return false;
        }

        if (c->flags & IORING_CQE_F_NOTIF) {
            result = rec->result;
        }
    }

    ringRecord was = *rec;
    if (!more) {
        rec->own = NULL; /* 'was' has it, until the callback is done */
        rec->pool = NULL;
        releaseRecord(r, rec, (uint32_t)c->userData - 1);
    } else if (was.pool) {
        was.pool->users++; /* this callback; the operation has its own */
    }

    /* A buffer is lent for the length of the callback. */
    loopyIoUringBufferPool *pool = was.pool;
    const bool lent = pool && c->flags & IORING_CQE_F_BUFFER;
    const uint16_t id = (uint16_t)(c->flags >> IORING_CQE_BUFFER_SHIFT);
    uint8_t *buffer =
        lent ? pool->memory + (size_t)id * pool->bufferSize : NULL;
    if (was.messageCb) {
        loopyIoUringMessage message = {0};
        const bool whole =
            lent && readMessage(buffer, result, was.own, &message);
        was.messageCb(was.userData, whole || !lent ? result : -EMSGSIZE,
                      whole ? &message : NULL);
    } else if (was.bufferCb) {
        was.bufferCb(was.userData, result, buffer);
    } else if (was.cb) {
        was.cb(was.userData, result);
    }

    if (lent) {
        poolGive(pool, id);
        poolPublish(pool);
    }

    if (pool) {
        poolLeave(pool);
    }

    if (!more) {
        zfree(was.own);
    }

    return true;
}

/* Take the completions there are now: what a callback submits is for the next
 * time.  Returns how many operations told something.  A callback may fork: the
 * child comes back from it into this function, and takes nothing more. */
static size_t ringReap(loopyIoUringRing *r) {
    size_t told = 0;
    for (int again = 0; again < 2 && isMine(r); again++) {
        const uint32_t tail =
            atomic_load_explicit(r->cqTail, memory_order_acquire);
        while (isMine(r)) {
            /* Asked anew each time: a callback may run the loop itself, which
             * then took some of these, or all and more. */
            const uint32_t head =
                atomic_load_explicit(r->cqHead, memory_order_relaxed);
            if ((int32_t)(tail - head) <= 0) {
                break;
            }

            const ringCompletion c = r->completions[head & r->cqMask];
            atomic_store_explicit(r->cqHead, head + 1, memory_order_release);
            told += ringComplete(r, &c);
        }

        /* Those that found no room wait in the kernel, for an enter. */
        if (!isMine(r) ||
            !(atomic_load_explicit(r->sqFlags, memory_order_relaxed) &
              IORING_SQ_CQ_OVERFLOW)) {
            break;
        }

        ringEnter(r->fd, 0, 0, IORING_ENTER_GETEVENTS);
    }

    return told;
}

/* ====================================================================
 * For the loop
 * ==================================================================== */

/* Give up the descriptor and the mappings. */
static void ringLetGo(loopyIoUringRing *r) {
    if (r->rings != MAP_FAILED) {
        munmap(r->rings, r->ringsSize);
        r->rings = MAP_FAILED;
    }

    if (r->entries != MAP_FAILED) {
        munmap(r->entries, r->entriesSize);
        r->entries = MAP_FAILED;
    }

    if (r->fd >= 0) {
        close(r->fd);
        r->fd = -1;
    }
}

static void ringFree(loopyIoUringRing *r) {
    ringLetGo(r);
    if (r->mine != MAP_FAILED) {
        munmap((void *)(uintptr_t)r->mine, (size_t)sysconf(_SC_PAGESIZE));
    }

    for (uint32_t i = 0; i < r->blockCount; i++) {
        zfree(r->blocks[i]);
    }

    zfree(r->blocks);
    zfree(r->buffers);
    zfree(r);
}

/* Have a word that is 1 here, and 0 in a child. */
static bool ringClaim(loopyIoUringRing *r) {
    const size_t page = (size_t)sysconf(_SC_PAGESIZE);
    uint32_t *mine = mmap(NULL, page, PROT_READ | PROT_WRITE,
                          MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    r->mine = mine;
    if (mine == MAP_FAILED || madvise(mine, page, MADV_WIPEONFORK) != 0) {
        return false;
    }

    *mine = 1;
    return true;
}

/* The kernel says which operations it has, and not which forms of them.  Those
 * that would fail unseen are tried here on nothing: one it does not know is
 * -EINVAL.  The queues are empty before and after. */
static bool ringTries(loopyIoUringRing *r) {
    const ringTime soon = {0};
    const struct {
        ringEntry entry;
        bool *can;
    } forms[] = {
        {{.opcode = LOOPY_IOURING_ASYNC_CANCEL,
          .fd = r->fd,
          .opFlags = IORING_ASYNC_CANCEL_FD | IORING_ASYNC_CANCEL_ALL},
         &r->cancelsFiles},
        {{.opcode = LOOPY_IOURING_POLL_REMOVE,
          .fd = -1,
          .len = IORING_POLL_UPDATE_EVENTS},
         &r->updatesPolls},
        {{.opcode = LOOPY_IOURING_TIMEOUT_REMOVE,
          .fd = -1,
          .off = at(&soon),
          .opFlags = IORING_TIMEOUT_UPDATE},
         &r->updatesTimeouts},
    };
    const uint32_t count = sizeof(forms) / sizeof(*forms);
    for (uint32_t i = 0; i < count; i++) {
        r->entries[i] = forms[i].entry;
        r->entries[i].userData = i;
    }

    atomic_store_explicit(r->sqTail, count, memory_order_release);
    while (atomic_load_explicit(r->cqTail, memory_order_acquire) < count) {
        if (ringEnter(r->fd, ringPending(r), count, IORING_ENTER_GETEVENTS) <
                0 &&
            errno != EINTR) {
            return false;
        }
    }

    for (uint32_t i = 0; i < count; i++) {
        const ringCompletion *c = &r->completions[i & r->cqMask];
        *forms[c->userData].can = c->result != -EINVAL;
    }

    atomic_store_explicit(r->cqHead, count, memory_order_release);
    return true;
}

bool loopyIoUringBegin(loopyLoop *l, int epollFd) {
    ringSetup setup = {.flags = IORING_SETUP_COOP_TASKRUN};
    int fd = (int)syscall(__NR_io_uring_setup, RING_ENTRIES, &setup);
    if (fd < 0 && errno == EINVAL) {
        setup = (ringSetup){0};
        fd = (int)syscall(__NR_io_uring_setup, RING_ENTRIES, &setup);
    }

    if (fd < 0) {
        return false; /* no such kernel, or it is not allowed here */
    }

    loopyIoUringRing *r = zcalloc(1, sizeof(*r));
    if (!r) {
        close(fd);
        return false;
    }

    r->fd = fd;
    const bool claimed = ringClaim(r);
    const size_t sqSize =
        setup.sqOff.array + setup.sqEntries * sizeof(uint32_t);
    const size_t cqSize =
        setup.cqOff.cqes + setup.cqEntries * sizeof(ringCompletion);
    r->ringsSize = sqSize > cqSize ? sqSize : cqSize;
    r->entriesSize = setup.sqEntries * sizeof(ringEntry);
    r->rings = mmap(NULL, r->ringsSize, PROT_READ | PROT_WRITE,
                    MAP_SHARED | MAP_POPULATE, fd, IORING_OFF_SQ_RING);
    r->entries = mmap(NULL, r->entriesSize, PROT_READ | PROT_WRITE,
                      MAP_SHARED | MAP_POPULATE, fd, IORING_OFF_SQES);

    const uint32_t needed = IORING_FEAT_SINGLE_MMAP | IORING_FEAT_NODROP |
                            IORING_FEAT_SUBMIT_STABLE;
    ringProbe probe = {0};
    struct epoll_event marker = {.events = EPOLLIN,
                                 .data.fd = LOOPY_IOURING_MARKER};
    if (!claimed || (setup.features & needed) != needed ||
        setup.sqEntries != RING_ENTRIES || r->rings == MAP_FAILED ||
        r->entries == MAP_FAILED ||
        ringRegister(fd, IORING_REGISTER_PROBE, &probe, 256) != 0) {
        ringFree(r);
        return false;
    }

    char *base = r->rings;
    r->sqHead = (_Atomic uint32_t *)(base + setup.sqOff.head);
    r->sqTail = (_Atomic uint32_t *)(base + setup.sqOff.tail);
    r->sqFlags = (_Atomic uint32_t *)(base + setup.sqOff.flags);
    r->sqMask = *(uint32_t *)(base + setup.sqOff.ringMask);
    r->cqHead = (_Atomic uint32_t *)(base + setup.cqOff.head);
    r->cqTail = (_Atomic uint32_t *)(base + setup.cqOff.tail);
    r->cqLost = (_Atomic uint32_t *)(base + setup.cqOff.overflow);
    r->cqMask = *(uint32_t *)(base + setup.cqOff.ringMask);
    r->completions = (ringCompletion *)(base + setup.cqOff.cqes);

    /* Entries go in order, so the list of which comes next is written once. */
    uint32_t *array = (uint32_t *)(base + setup.sqOff.array);
    for (uint32_t i = 0; i < setup.sqEntries; i++) {
        array[i] = i;
    }

    for (uint32_t i = 0; i < probe.opsLen; i++) {
        r->supported[probe.ops[i].op] =
            probe.ops[i].flags & IO_URING_OP_SUPPORTED;
    }

    if (!ringTries(r) || epoll_ctl(epollFd, EPOLL_CTL_ADD, fd, &marker) != 0) {
        ringFree(r);
        return false;
    }

    l->ring = r;
    return true;
}

bool loopyIoUringIsHere(const loopyLoop *l) {
    return ringOf(l);
}

int loopyIoUringTurn(loopyLoop *l) {
    loopyIoUringRing *r = l->ring;
    const bool told = ringReap(r) > 0;
    if (!isMine(r)) {
        return told ? 0 : -1;
    }

    /* Nothing tells when the kernel has memory again: entries it did not take
     * are offered anew after a millisecond, and not at once for ever. */
    const bool taken = ringFlush(r);
    return told ? 0 : taken ? -1 : 1;
}

bool loopyIoUringLetGo(loopyLoop *l) {
    loopyIoUringRing *r = l->ring;
    if (isMine(r) || r->fd < 0) {
        return false;
    }

    ringLetGo(r);
    return true;
}

bool loopyIoUringBusy(const loopyLoop *l) {
    const loopyIoUringRing *r = ringOf(l);
    return r && r->live > 0;
}

/* The kernel had no memory to keep a completion for which there was no room,
 * and counted it.  Which operation it was of nobody knows, and waiting for it
 * has no end.  So the kernel is made to end all it holds, and whoever has not
 * heard then is told -EIO.  Returns false before Linux 6.0, which cannot be
 * asked to: then the wait goes on, since the memory of an operation that runs
 * must not be given back. */
static bool ringEndLost(loopyIoUringRing *r) {
    const ringSyncCancel any = {.fd = -1,
                                .flags = IORING_ASYNC_CANCEL_ANY,
                                .timeout = {.sec = -1, .nsec = -1}};
    while (true) {
        /* How many it found.  One that is running, such as a disk read, it
         * finds again until that is done. */
        const int found =
            ringRegister(r->fd, IORING_REGISTER_SYNC_CANCEL, &any, 1);
        if (found < 0 && errno != ENOENT && errno != EINTR &&
            errno != EALREADY) {
            return false;
        }

        const bool none = found == 0 || (found < 0 && errno == ENOENT);
        ringEnter(r->fd, 0, 0, IORING_ENTER_GETEVENTS);
        if (ringReap(r) == 0) {
            if (none) {
                break;
            }

            struct pollfd done = {.fd = r->fd, .events = POLLIN};
            poll(&done, 1, 1);
        }

        if (!isMine(r)) {
            return true;
        }
    }

    for (uint32_t i = 0; isMine(r) && i < r->blockCount * RECORDS_A_BLOCK;
         i++) {
        const ringRecord *rec = recordAt(r, i);
        if (rec->live) {
            const ringCompletion lost = {.userData = idOf(rec, i),
                                         .result = -EIO};
            ringComplete(r, &lost);
        }
    }

    return true;
}

void loopyIoUringEnd(loopyLoop *l) {
    loopyIoUringRing *r = l->ring;
    if (!r || r->closing) {
        return;
    }

    /* The callbacks may do anything but submit.  One that deletes the loop asks
     * for what is being done, and one that runs it gets nothing to run. */
    r->closing = true;
    l->pendingDelete = true;
    l->processingDepth++;

    /* Each is asked to end, and again after one has ended: a linked one starts
     * only then.  One that cannot be ended, such as a disk read, is waited for:
     * the kernel is writing to its memory. */
    bool ask = true;
    bool canEndLost = true;
    while (r->live > 0 && isMine(r)) {
        bool asked = true;
        for (uint32_t i = 0; ask && i < r->blockCount * RECORDS_A_BLOCK; i++) {
            const ringRecord *rec = recordAt(r, i);
            asked = (!rec->live || cancelId(r, idOf(rec, i))) && asked;
        }

        const bool lost =
            canEndLost &&
            atomic_load_explicit(r->cqLost, memory_order_relaxed) > 0;
        ringEnter(r->fd, ringPending(r), asked && !lost ? 1 : 0,
                  IORING_ENTER_GETEVENTS);
        ask = ringReap(r) > 0 || !asked;
        if (lost && isMine(r) && ringPending(r) == 0) {
            canEndLost = ringEndLost(r);
        }
    }

    while (r->pools) {
        poolDestroy(r->pools);
    }

    l->processingDepth--;
    l->ring = NULL;
    ringFree(r);
}

/* ====================================================================
 * Asking about, ending and changing operations
 * ==================================================================== */

bool loopyIoUringSupports(const loopyLoop *l, loopyIoUringOperation op) {
    const loopyIoUringRing *r = ringOf(l);
    return r && op < LOOPY_IOURING_OPERATIONS && r->supported[op];
}

bool loopyIoUringActive(const loopyLoop *l, uint64_t id) {
    const loopyIoUringRing *r = ringOf(l);
    return r && recordOf(r, id);
}

bool loopyIoUringCancel(loopyLoop *l, uint64_t id) {
    return loopyIoUringActive(l, id) && cancelId(l->ring, id);
}

/* For what tells nobody when the kernel refuses it */
static bool can(const loopyIoUringRing *r, bool form) {
    if (!r || !form) {
        errno = r ? EOPNOTSUPP : ENOSYS;
        return false;
    }

    return true;
}

bool loopyIoUringCancelFd(loopyLoop *l, int fd) {
    loopyIoUringRing *r = ringOf(l);
    return can(r, r && r->cancelsFiles) &&
           submitSilent(r, (ringEntry){.opcode = LOOPY_IOURING_ASYNC_CANCEL,
                                       .fd = fd,
                                       .opFlags = IORING_ASYNC_CANCEL_FD |
                                                  IORING_ASYNC_CANCEL_ALL});
}

static ringTime toTime(uint64_t nanoseconds) {
    return (ringTime){.sec = (int64_t)(nanoseconds / 1000000000),
                      .nsec = (int64_t)(nanoseconds % 1000000000)};
}

uint64_t loopyIoUringTimeout(loopyLoop *l, uint64_t nanoseconds, bool absolute,
                             loopyIoUringCallback *cb, void *userData) {
    return submitOne(
        l,
        (ringRequest){.entry = {.opcode = LOOPY_IOURING_TIMEOUT,
                                .fd = -1,
                                .len = 1,
                                .opFlags = absolute ? IORING_TIMEOUT_ABS : 0},
                      .time = toTime(nanoseconds),
                      .timeAt = TIME_AT_ADDR,
                      .cb = cb,
                      .userData = userData});
}

bool loopyIoUringTimeoutUpdate(loopyLoop *l, uint64_t id, uint64_t nanoseconds,
                               bool absolute) {
    const loopyIoUringRing *r = ringOf(l);
    return loopyIoUringActive(l, id) && can(r, r->updatesTimeouts) &&
           submitOne(
               l, (ringRequest){
                      .entry = {.opcode = LOOPY_IOURING_TIMEOUT_REMOVE,
                                .fd = -1,
                                .addr = id,
                                .opFlags = IORING_TIMEOUT_UPDATE |
                                           (absolute ? IORING_TIMEOUT_ABS : 0)},
                      .time = toTime(nanoseconds),
                      .timeAt = TIME_AT_OFF}) != 0;
}

/* The kernel takes the events of a poll as two halves in the order of a little
 * endian machine. */
static uint32_t pollEvents(uint32_t events) {
#if __BYTE_ORDER__ == __ORDER_BIG_ENDIAN__
    return events << 16 | events >> 16;
#else
    return events;
#endif
}

uint64_t loopyIoUringPollMultishot(loopyLoop *l, int fd, uint32_t events,
                                   loopyIoUringCallback *cb, void *userData) {
    return submitOne(l,
                     (ringRequest){.entry = {.opcode = LOOPY_IOURING_POLL_ADD,
                                             .fd = fd,
                                             .len = IORING_POLL_ADD_MULTI,
                                             .opFlags = pollEvents(events)},
                                   .cb = cb,
                                   .userData = userData});
}

bool loopyIoUringPollUpdate(loopyLoop *l, uint64_t id, uint32_t events) {
    const loopyIoUringRing *r = ringOf(l);
    return loopyIoUringActive(l, id) && can(r, r->updatesPolls) &&
           submitSilent(l->ring,
                        (ringEntry){.opcode = LOOPY_IOURING_POLL_REMOVE,
                                    .fd = -1,
                                    .addr = id,
                                    .len = IORING_POLL_UPDATE_EVENTS,
                                    .opFlags = pollEvents(events)});
}

/* ====================================================================
 * Files
 * ==================================================================== */

/* The most one read or write moves, as with read(2) */
static uint32_t transfer(size_t len) {
    return len > 0x7ffff000 ? 0x7ffff000 : (uint32_t)len;
}

/* The kernel counts slots from 1: 0 is "no slot". */
static uint32_t slotIndex(uint32_t slot) {
    return slot == LOOPY_IOURING_ANY_SLOT ? IORING_FILE_INDEX_ALLOC : slot + 1;
}

/* A read or write is a description on its own, for the chains too */
static ringEntry transferEntry(loopyIoUringOperation op, int fd,
                               const void *buf, size_t len, off_t offset) {
    return (ringEntry){.opcode = op,
                       .fd = fd,
                       .off = (uint64_t)offset,
                       .addr = at(buf),
                       .len = transfer(len)};
}

static ringEntry openEntry(int dirfd, const char *path, int flags,
                           mode_t mode) {
    return (ringEntry){.opcode = LOOPY_IOURING_OPENAT,
                       .fd = dirfd,
                       .addr = at(path),
                       .len = mode,
                       .opFlags = (uint32_t)flags};
}

static ringEntry fsyncEntry(int fd, bool datasync) {
    return (ringEntry){.opcode = LOOPY_IOURING_FSYNC,
                       .fd = fd,
                       .opFlags = datasync ? IORING_FSYNC_DATASYNC : 0};
}

static uint64_t plain(loopyLoop *l, ringEntry entry, loopyIoUringCallback *cb,
                      void *userData) {
    return submitOne(
        l, (ringRequest){.entry = entry, .cb = cb, .userData = userData});
}

uint64_t loopyIoUringRead(loopyLoop *l, int fd, void *buf, size_t len,
                          off_t offset, loopyIoUringCallback *cb,
                          void *userData) {
    return plain(l, transferEntry(LOOPY_IOURING_READ, fd, buf, len, offset), cb,
                 userData);
}

uint64_t loopyIoUringWrite(loopyLoop *l, int fd, const void *buf, size_t len,
                           off_t offset, loopyIoUringCallback *cb,
                           void *userData) {
    return plain(l, transferEntry(LOOPY_IOURING_WRITE, fd, buf, len, offset),
                 cb, userData);
}

uint64_t loopyIoUringReadv(loopyLoop *l, int fd, const struct iovec *iov,
                           uint32_t count, off_t offset,
                           loopyIoUringCallback *cb, void *userData) {
    ringEntry e = transferEntry(LOOPY_IOURING_READV, fd, iov, 0, offset);
    e.len = count;
    return plain(l, e, cb, userData);
}

uint64_t loopyIoUringWritev(loopyLoop *l, int fd, const struct iovec *iov,
                            uint32_t count, off_t offset,
                            loopyIoUringCallback *cb, void *userData) {
    ringEntry e = transferEntry(LOOPY_IOURING_WRITEV, fd, iov, 0, offset);
    e.len = count;
    return plain(l, e, cb, userData);
}

uint64_t loopyIoUringOpenat(loopyLoop *l, int dirfd, const char *path,
                            int flags, mode_t mode, loopyIoUringCallback *cb,
                            void *userData) {
    return plain(l, openEntry(dirfd, path, flags, mode), cb, userData);
}

uint64_t loopyIoUringOpenatDirect(loopyLoop *l, int dirfd, const char *path,
                                  int flags, mode_t mode, uint32_t slot,
                                  loopyIoUringCallback *cb, void *userData) {
    /* A slot is not inherited, so the kernel refuses to be told so. */
    ringEntry e = openEntry(dirfd, path, flags & ~O_CLOEXEC, mode);
    e.fileIndex = slotIndex(slot);
    return plain(l, e, cb, userData);
}

uint64_t loopyIoUringClose(loopyLoop *l, int fd, loopyIoUringCallback *cb,
                           void *userData) {
    return plain(l, (ringEntry){.opcode = LOOPY_IOURING_CLOSE, .fd = fd}, cb,
                 userData);
}

uint64_t loopyIoUringCloseDirect(loopyLoop *l, uint32_t slot,
                                 loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_CLOSE,
                             .fileIndex = slotIndex(slot)},
                 cb, userData);
}

uint64_t loopyIoUringFsync(loopyLoop *l, int fd, bool datasync,
                           loopyIoUringCallback *cb, void *userData) {
    return plain(l, fsyncEntry(fd, datasync), cb, userData);
}

uint64_t loopyIoUringSyncFileRange(loopyLoop *l, int fd, off_t offset,
                                   off_t len, uint32_t flags,
                                   loopyIoUringCallback *cb, void *userData) {
    /* The length has 32 bits, and 0 is to the end: more than was asked. */
    return plain(
        l,
        (ringEntry){.opcode = LOOPY_IOURING_SYNC_FILE_RANGE,
                    .fd = fd,
                    .off = (uint64_t)offset,
                    .len = (uint64_t)len > UINT32_MAX ? 0 : (uint32_t)len,
                    .opFlags = flags},
        cb, userData);
}

uint64_t loopyIoUringFallocate(loopyLoop *l, int fd, int mode, off_t offset,
                               off_t len, loopyIoUringCallback *cb,
                               void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_FALLOCATE,
                             .fd = fd,
                             .off = (uint64_t)offset,
                             .addr = (uint64_t)len,
                             .len = (uint32_t)mode},
                 cb, userData);
}

uint64_t loopyIoUringFtruncate(loopyLoop *l, int fd, off_t length,
                               loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_FTRUNCATE,
                             .fd = fd,
                             .off = (uint64_t)length},
                 cb, userData);
}

uint64_t loopyIoUringFadvise(loopyLoop *l, int fd, off_t offset, off_t len,
                             int advice, loopyIoUringCallback *cb,
                             void *userData) {
    const bool wide = (uint64_t)len > UINT32_MAX;
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_FADVISE,
                             .fd = fd,
                             .off = (uint64_t)offset,
                             .addr = wide ? (uint64_t)len : 0,
                             .len = wide ? 0 : (uint32_t)len,
                             .opFlags = (uint32_t)advice},
                 cb, userData);
}

uint64_t loopyIoUringMadvise(loopyLoop *l, void *addr, size_t len, int advice,
                             loopyIoUringCallback *cb, void *userData) {
    const bool wide = len > UINT32_MAX;
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_MADVISE,
                             .fd = -1,
                             .off = wide ? len : 0,
                             .addr = at(addr),
                             .len = wide ? 0 : (uint32_t)len,
                             .opFlags = (uint32_t)advice},
                 cb, userData);
}

uint64_t loopyIoUringStatx(loopyLoop *l, int dirfd, const char *path, int flags,
                           uint32_t mask, struct statx *out,
                           loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_STATX,
                             .fd = dirfd,
                             .off = at(out),
                             .addr = at(path),
                             .len = mask,
                             .opFlags = (uint32_t)flags},
                 cb, userData);
}

uint64_t loopyIoUringRenameat(loopyLoop *l, int olddirfd, const char *oldpath,
                              int newdirfd, const char *newpath, uint32_t flags,
                              loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_RENAMEAT,
                             .fd = olddirfd,
                             .off = at(newpath),
                             .addr = at(oldpath),
                             .len = (uint32_t)newdirfd,
                             .opFlags = flags},
                 cb, userData);
}

uint64_t loopyIoUringUnlinkat(loopyLoop *l, int dirfd, const char *path,
                              int flags, loopyIoUringCallback *cb,
                              void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_UNLINKAT,
                             .fd = dirfd,
                             .addr = at(path),
                             .opFlags = (uint32_t)flags},
                 cb, userData);
}

uint64_t loopyIoUringMkdirat(loopyLoop *l, int dirfd, const char *path,
                             mode_t mode, loopyIoUringCallback *cb,
                             void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_MKDIRAT,
                             .fd = dirfd,
                             .addr = at(path),
                             .len = mode},
                 cb, userData);
}

uint64_t loopyIoUringSymlinkat(loopyLoop *l, const char *target, int newdirfd,
                               const char *linkpath, loopyIoUringCallback *cb,
                               void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_SYMLINKAT,
                             .fd = newdirfd,
                             .off = at(linkpath),
                             .addr = at(target)},
                 cb, userData);
}

uint64_t loopyIoUringLinkat(loopyLoop *l, int olddirfd, const char *oldpath,
                            int newdirfd, const char *newpath, int flags,
                            loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_LINKAT,
                             .fd = olddirfd,
                             .off = at(newpath),
                             .addr = at(oldpath),
                             .len = (uint32_t)newdirfd,
                             .opFlags = (uint32_t)flags},
                 cb, userData);
}

uint64_t loopyIoUringSetxattr(loopyLoop *l, const char *path, const char *name,
                              const void *value, size_t size, int flags,
                              loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_SETXATTR,
                             .off = at(value),
                             .addr = at(name),
                             .len = (uint32_t)size,
                             .opFlags = (uint32_t)flags,
                             .addr3 = at(path)},
                 cb, userData);
}

uint64_t loopyIoUringFsetxattr(loopyLoop *l, int fd, const char *name,
                               const void *value, size_t size, int flags,
                               loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_FSETXATTR,
                             .fd = fd,
                             .off = at(value),
                             .addr = at(name),
                             .len = (uint32_t)size,
                             .opFlags = (uint32_t)flags},
                 cb, userData);
}

uint64_t loopyIoUringGetxattr(loopyLoop *l, const char *path, const char *name,
                              void *value, size_t size,
                              loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_GETXATTR,
                             .off = at(value),
                             .addr = at(name),
                             .len = (uint32_t)size,
                             .addr3 = at(path)},
                 cb, userData);
}

uint64_t loopyIoUringFgetxattr(loopyLoop *l, int fd, const char *name,
                               void *value, size_t size,
                               loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_FGETXATTR,
                             .fd = fd,
                             .off = at(value),
                             .addr = at(name),
                             .len = (uint32_t)size},
                 cb, userData);
}

uint64_t loopyIoUringSplice(loopyLoop *l, int fdIn, off_t offIn, int fdOut,
                            off_t offOut, size_t len, uint32_t flags,
                            loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_SPLICE,
                             .fd = fdOut,
                             .off = (uint64_t)offOut,
                             .addr = (uint64_t)offIn,
                             .len = transfer(len),
                             .opFlags = flags,
                             .fileIndex = (uint32_t)fdIn},
                 cb, userData);
}

uint64_t loopyIoUringTee(loopyLoop *l, int fdIn, int fdOut, size_t len,
                         uint32_t flags, loopyIoUringCallback *cb,
                         void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_TEE,
                             .fd = fdOut,
                             .len = transfer(len),
                             .opFlags = flags,
                             .fileIndex = (uint32_t)fdIn},
                 cb, userData);
}

uint64_t loopyIoUringPipe(loopyLoop *l, int pipefds[2], int flags,
                          loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_PIPE,
                             .addr = at(pipefds),
                             .opFlags = (uint32_t)flags},
                 cb, userData);
}

/* ====================================================================
 * Registered memory and files
 * ==================================================================== */

bool loopyIoUringRegisterBuffers(loopyLoop *l, const struct iovec *buffers,
                                 uint32_t count) {
    loopyIoUringRing *r = ringOf(l);
    if (!r || !buffers || !count || r->buffers) {
        errno = !r ? ENOSYS : r->buffers ? EBUSY : EINVAL;
        return false;
    }

    r->buffers = zmalloc(count * sizeof(*buffers));
    if (!r->buffers) {
        return false;
    }

    if (ringRegister(r->fd, IORING_REGISTER_BUFFERS, buffers, count) != 0) {
        const int why = errno;
        zfree(r->buffers);
        r->buffers = NULL;
        errno = why;
        return false;
    }

    memcpy(r->buffers, buffers, count * sizeof(*buffers));
    r->bufferCount = count;
    return true;
}

bool loopyIoUringUnregisterBuffers(loopyLoop *l) {
    loopyIoUringRing *r = ringOf(l);
    if (!r || !r->buffers ||
        ringRegister(r->fd, IORING_UNREGISTER_BUFFERS, NULL, 0) != 0) {
        return false;
    }

    zfree(r->buffers);
    r->buffers = NULL;
    r->bufferCount = 0;
    return true;
}

static uint64_t fixedTransfer(loopyLoop *l, loopyIoUringOperation op, int fd,
                              uint32_t buffer, size_t len, off_t offset,
                              loopyIoUringCallback *cb, void *userData) {
    const loopyIoUringRing *r = ringOf(l);
    if (!r || buffer >= r->bufferCount || len > r->buffers[buffer].iov_len) {
        errno = r ? EINVAL : ENOSYS;
        return 0;
    }

    ringEntry e =
        transferEntry(op, fd, r->buffers[buffer].iov_base, len, offset);
    e.bufIndex = (uint16_t)buffer;
    return plain(l, e, cb, userData);
}

uint64_t loopyIoUringReadFixed(loopyLoop *l, int fd, uint32_t buffer,
                               size_t len, off_t offset,
                               loopyIoUringCallback *cb, void *userData) {
    return fixedTransfer(l, LOOPY_IOURING_READ_FIXED, fd, buffer, len, offset,
                         cb, userData);
}

uint64_t loopyIoUringWriteFixed(loopyLoop *l, int fd, uint32_t buffer,
                                size_t len, off_t offset,
                                loopyIoUringCallback *cb, void *userData) {
    return fixedTransfer(l, LOOPY_IOURING_WRITE_FIXED, fd, buffer, len, offset,
                         cb, userData);
}

bool loopyIoUringRegisterFiles(loopyLoop *l, const int *files, uint32_t count) {
    loopyIoUringRing *r = ringOf(l);
    if (!r || !files || !count || r->fileCount) {
        errno = !r ? ENOSYS : r->fileCount ? EBUSY : EINVAL;
        return false;
    }

    if (ringRegister(r->fd, IORING_REGISTER_FILES, files, count) != 0) {
        return false;
    }

    r->fileCount = count;
    return true;
}

bool loopyIoUringSetFile(loopyLoop *l, uint32_t slot, int fd) {
    loopyIoUringRing *r = ringOf(l);
    if (!r || slot >= r->fileCount) {
        errno = r ? EINVAL : ENOSYS;
        return false;
    }

    const struct {
        uint32_t offset, resv;
        uint64_t fds;
    } update = {.offset = slot, .fds = at(&fd)};
    return ringRegister(r->fd, IORING_REGISTER_FILES_UPDATE, &update, 1) == 1;
}

bool loopyIoUringUnregisterFiles(loopyLoop *l) {
    loopyIoUringRing *r = ringOf(l);
    if (!r || !r->fileCount ||
        ringRegister(r->fd, IORING_UNREGISTER_FILES, NULL, 0) != 0) {
        return false;
    }

    r->fileCount = 0;
    return true;
}

uint64_t loopyIoUringReadFixedFile(loopyLoop *l, uint32_t slot, void *buf,
                                   size_t len, off_t offset,
                                   loopyIoUringCallback *cb, void *userData) {
    ringEntry e =
        transferEntry(LOOPY_IOURING_READ, (int32_t)slot, buf, len, offset);
    e.flags = IOSQE_FIXED_FILE;
    return plain(l, e, cb, userData);
}

uint64_t loopyIoUringWriteFixedFile(loopyLoop *l, uint32_t slot,
                                    const void *buf, size_t len, off_t offset,
                                    loopyIoUringCallback *cb, void *userData) {
    ringEntry e =
        transferEntry(LOOPY_IOURING_WRITE, (int32_t)slot, buf, len, offset);
    e.flags = IOSQE_FIXED_FILE;
    return plain(l, e, cb, userData);
}

uint64_t loopyIoUringFixedFdInstall(loopyLoop *l, uint32_t slot,
                                    loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_FIXED_FD_INSTALL,
                             .flags = IOSQE_FIXED_FILE,
                             .fd = (int32_t)slot},
                 cb, userData);
}

/* ====================================================================
 * Processes, futexes and other epoll sets
 * ==================================================================== */

uint64_t loopyIoUringWaitid(loopyLoop *l, idtype_t idtype, id_t id,
                            siginfo_t *info, int options,
                            loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_WAITID,
                             .fd = (int32_t)id,
                             .off = at(info),
                             .len = (uint32_t)idtype,
                             .fileIndex = (uint32_t)options},
                 cb, userData);
}

uint64_t loopyIoUringFutexWait(loopyLoop *l, const uint32_t *word,
                               uint32_t value, uint32_t flags,
                               loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_FUTEX_WAIT,
                             .fd = (int32_t)(flags | LOOPY_IOURING_FUTEX_U32),
                             .off = value,
                             .addr = at(word),
                             .addr3 = UINT32_MAX},
                 cb, userData);
}

uint64_t loopyIoUringFutexWake(loopyLoop *l, const uint32_t *word,
                               uint32_t most, uint32_t flags,
                               loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_FUTEX_WAKE,
                             .fd = (int32_t)(flags | LOOPY_IOURING_FUTEX_U32),
                             .off = most,
                             .addr = at(word),
                             .addr3 = UINT32_MAX},
                 cb, userData);
}

uint64_t loopyIoUringFutexWaitv(loopyLoop *l, const loopyIoUringFutex *futexes,
                                uint32_t count, loopyIoUringCallback *cb,
                                void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_FUTEX_WAITV,
                             .addr = at(futexes),
                             .len = count},
                 cb, userData);
}

uint64_t loopyIoUringEpollCtl(loopyLoop *l, int epfd, int op, int fd,
                              const struct epoll_event *event,
                              loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_EPOLL_CTL,
                             .fd = epfd,
                             .off = (uint64_t)fd,
                             .addr = at(event),
                             .len = (uint32_t)op},
                 cb, userData);
}

uint64_t loopyIoUringEpollWait(loopyLoop *l, int epfd,
                               struct epoll_event *events, uint32_t most,
                               loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_EPOLL_WAIT,
                             .fd = epfd,
                             .addr = at(events),
                             .len = most},
                 cb, userData);
}

/* ====================================================================
 * Chains
 * ==================================================================== */

struct loopyIoUringLinkChain {
    loopyLoop *l;
    uint8_t link; /* the flag that ties an entry to the next */
    uint32_t count;
    ringRequest requests[RING_ENTRIES];
};

loopyIoUringLinkChain *loopyIoUringLinkChainNew(loopyLoop *l,
                                                loopyIoUringLinkMode mode) {
    if (!ringOf(l)) {
        errno = ENOSYS;
        return NULL;
    }

    loopyIoUringLinkChain *chain = zmalloc(sizeof(*chain));
    if (chain) {
        chain->l = l;
        chain->link =
            mode == LOOPY_IOURING_LINK_HARD ? IOSQE_IO_HARDLINK : IOSQE_IO_LINK;
        chain->count = 0;
    }

    return chain;
}

static bool chainAdd(loopyIoUringLinkChain *chain, ringRequest request) {
    if (!chain || chain->count == RING_ENTRIES) {
        errno = EINVAL;
        return false;
    }

    chain->requests[chain->count++] = request;
    return true;
}

bool loopyIoUringLinkChainRead(loopyIoUringLinkChain *chain, int fd, void *buf,
                               size_t len, off_t offset,
                               loopyIoUringCallback *cb, void *userData) {
    return chainAdd(chain,
                    (ringRequest){.entry = transferEntry(LOOPY_IOURING_READ, fd,
                                                         buf, len, offset),
                                  .cb = cb,
                                  .userData = userData});
}

bool loopyIoUringLinkChainWrite(loopyIoUringLinkChain *chain, int fd,
                                const void *buf, size_t len, off_t offset,
                                loopyIoUringCallback *cb, void *userData) {
    return chainAdd(chain,
                    (ringRequest){.entry = transferEntry(LOOPY_IOURING_WRITE,
                                                         fd, buf, len, offset),
                                  .cb = cb,
                                  .userData = userData});
}

bool loopyIoUringLinkChainOpenat(loopyIoUringLinkChain *chain, int dirfd,
                                 const char *path, int flags, mode_t mode,
                                 loopyIoUringCallback *cb, void *userData) {
    return chainAdd(chain,
                    (ringRequest){.entry = openEntry(dirfd, path, flags, mode),
                                  .cb = cb,
                                  .userData = userData});
}

bool loopyIoUringLinkChainClose(loopyIoUringLinkChain *chain, int fd,
                                loopyIoUringCallback *cb, void *userData) {
    return chainAdd(
        chain, (ringRequest){.entry = {.opcode = LOOPY_IOURING_CLOSE, .fd = fd},
                             .cb = cb,
                             .userData = userData});
}

bool loopyIoUringLinkChainFsync(loopyIoUringLinkChain *chain, int fd,
                                bool datasync, loopyIoUringCallback *cb,
                                void *userData) {
    return chainAdd(chain, (ringRequest){.entry = fsyncEntry(fd, datasync),
                                         .cb = cb,
                                         .userData = userData});
}

bool loopyIoUringLinkChainRecv(loopyIoUringLinkChain *chain, int sockfd,
                               void *buf, size_t len, int flags,
                               loopyIoUringCallback *cb, void *userData) {
    ringEntry e = transferEntry(LOOPY_IOURING_RECV, sockfd, buf, len, 0);
    e.opFlags = (uint32_t)flags;
    return chainAdd(chain,
                    (ringRequest){.entry = e, .cb = cb, .userData = userData});
}

bool loopyIoUringLinkChainTimeout(loopyIoUringLinkChain *chain,
                                  uint64_t nanoseconds,
                                  loopyIoUringCallback *cb, void *userData) {
    /* It stands behind what it limits, which is not another limit. */
    if (!chain || chain->count == 0 ||
        chain->requests[chain->count - 1].entry.opcode ==
            LOOPY_IOURING_LINK_TIMEOUT) {
        errno = EINVAL;
        return false;
    }

    return chainAdd(
        chain,
        (ringRequest){
            .entry = {.opcode = LOOPY_IOURING_LINK_TIMEOUT, .fd = -1, .len = 1},
            .time = toTime(nanoseconds),
            .timeAt = TIME_AT_ADDR,
            .cb = cb,
            .userData = userData});
}

bool loopyIoUringLinkChainSubmit(loopyIoUringLinkChain *chain) {
    if (!chain) {
        errno = EINVAL;
        return false;
    }

    for (uint32_t i = 0; i < chain->count; i++) {
        chain->requests[i].entry.flags =
            i + 1 == chain->count ? 0 : chain->link;
    }

    const bool made = ringSubmit(chain->l, chain->requests, chain->count) != 0;
    if (made) {
        zfree(chain);
    }

    return made;
}

void loopyIoUringLinkChainFree(loopyIoUringLinkChain *chain) {
    zfree(chain);
}

/* ====================================================================
 * Sockets
 * ==================================================================== */

uint64_t loopyIoUringSocket(loopyLoop *l, int domain, int type, int protocol,
                            loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_SOCKET,
                             .fd = domain,
                             .off = (uint64_t)type,
                             .len = (uint32_t)protocol},
                 cb, userData);
}

uint64_t loopyIoUringSocketDirect(loopyLoop *l, int domain, int type,
                                  int protocol, uint32_t slot,
                                  loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_SOCKET,
                             .fd = domain,
                             .off = (uint64_t)(type & ~SOCK_CLOEXEC),
                             .len = (uint32_t)protocol,
                             .fileIndex = slotIndex(slot)},
                 cb, userData);
}

/* An address is small, so it is copied: the caller's may go at once. */
static uint64_t withAddress(loopyLoop *l, ringEntry entry,
                            const struct sockaddr *addr, socklen_t addrlen,
                            loopyIoUringCallback *cb, void *userData) {
    void *copy = addr && addrlen ? zmalloc(addrlen) : NULL;
    if (!copy) {
        errno = addr && addrlen ? ENOMEM : EINVAL;
        return 0;
    }

    memcpy(copy, addr, addrlen);
    entry.addr = at(copy);
    entry.off = addrlen;
    return submitOne(
        l, (ringRequest){
               .entry = entry, .cb = cb, .userData = userData, .own = copy});
}

uint64_t loopyIoUringBind(loopyLoop *l, int sockfd, const struct sockaddr *addr,
                          socklen_t addrlen, loopyIoUringCallback *cb,
                          void *userData) {
    return withAddress(l,
                       (ringEntry){.opcode = LOOPY_IOURING_BIND, .fd = sockfd},
                       addr, addrlen, cb, userData);
}

uint64_t loopyIoUringConnect(loopyLoop *l, int sockfd,
                             const struct sockaddr *addr, socklen_t addrlen,
                             loopyIoUringCallback *cb, void *userData) {
    return withAddress(
        l, (ringEntry){.opcode = LOOPY_IOURING_CONNECT, .fd = sockfd}, addr,
        addrlen, cb, userData);
}

uint64_t loopyIoUringListen(loopyLoop *l, int sockfd, int backlog,
                            loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_LISTEN,
                             .fd = sockfd,
                             .len = (uint32_t)backlog},
                 cb, userData);
}

static ringEntry acceptEntry(int sockfd, struct sockaddr *addr,
                             socklen_t *addrlen, int flags) {
    return (ringEntry){.opcode = LOOPY_IOURING_ACCEPT,
                       .fd = sockfd,
                       .off = at(addrlen),
                       .addr = at(addr),
                       .opFlags = (uint32_t)flags};
}

uint64_t loopyIoUringAccept(loopyLoop *l, int sockfd, struct sockaddr *addr,
                            socklen_t *addrlen, int flags,
                            loopyIoUringCallback *cb, void *userData) {
    return plain(l, acceptEntry(sockfd, addr, addrlen, flags), cb, userData);
}

uint64_t loopyIoUringAcceptDirect(loopyLoop *l, int sockfd,
                                  struct sockaddr *addr, socklen_t *addrlen,
                                  int flags, uint32_t slot,
                                  loopyIoUringCallback *cb, void *userData) {
    ringEntry e = acceptEntry(sockfd, addr, addrlen, flags & ~SOCK_CLOEXEC);
    e.fileIndex = slotIndex(slot);
    return plain(l, e, cb, userData);
}

uint64_t loopyIoUringAcceptMultishot(loopyLoop *l, int sockfd, int flags,
                                     loopyIoUringCallback *cb, void *userData) {
    ringEntry e = acceptEntry(sockfd, NULL, NULL, flags);
    e.ioprio = IORING_ACCEPT_MULTISHOT;
    return plain(l, e, cb, userData);
}

uint64_t loopyIoUringShutdown(loopyLoop *l, int sockfd, int how,
                              loopyIoUringCallback *cb, void *userData) {
    return plain(l,
                 (ringEntry){.opcode = LOOPY_IOURING_SHUTDOWN,
                             .fd = sockfd,
                             .len = (uint32_t)how},
                 cb, userData);
}

static uint64_t socketTransfer(loopyLoop *l, loopyIoUringOperation op, int fd,
                               const void *buf, size_t len, int flags,
                               loopyIoUringCallback *cb, void *userData) {
    ringEntry e = transferEntry(op, fd, buf, len, 0);
    e.opFlags = (uint32_t)flags;
    return submitOne(l, (ringRequest){.entry = e,
                                      .cb = cb,
                                      .userData = userData,
                                      .zeroCopy = op == LOOPY_IOURING_SEND_ZC});
}

uint64_t loopyIoUringSend(loopyLoop *l, int sockfd, const void *buf, size_t len,
                          int flags, loopyIoUringCallback *cb, void *userData) {
    return socketTransfer(l, LOOPY_IOURING_SEND, sockfd, buf, len, flags, cb,
                          userData);
}

uint64_t loopyIoUringSendZeroCopy(loopyLoop *l, int sockfd, const void *buf,
                                  size_t len, int flags,
                                  loopyIoUringCallback *cb, void *userData) {
    return socketTransfer(l, LOOPY_IOURING_SEND_ZC, sockfd, buf, len, flags, cb,
                          userData);
}

uint64_t loopyIoUringRecv(loopyLoop *l, int sockfd, void *buf, size_t len,
                          int flags, loopyIoUringCallback *cb, void *userData) {
    return socketTransfer(l, LOOPY_IOURING_RECV, sockfd, buf, len, flags, cb,
                          userData);
}

static ringEntry messageEntry(loopyIoUringOperation op, int fd,
                              const struct msghdr *msg, int flags) {
    return (ringEntry){.opcode = op,
                       .fd = fd,
                       .addr = at(msg),
                       .len = 1,
                       .opFlags = (uint32_t)flags};
}

uint64_t loopyIoUringSendmsg(loopyLoop *l, int sockfd, const struct msghdr *msg,
                             int flags, loopyIoUringCallback *cb,
                             void *userData) {
    return plain(l, messageEntry(LOOPY_IOURING_SENDMSG, sockfd, msg, flags), cb,
                 userData);
}

uint64_t loopyIoUringSendmsgZeroCopy(loopyLoop *l, int sockfd,
                                     const struct msghdr *msg, int flags,
                                     loopyIoUringCallback *cb, void *userData) {
    return submitOne(
        l, (ringRequest){.entry = messageEntry(LOOPY_IOURING_SENDMSG_ZC, sockfd,
                                               msg, flags),
                         .cb = cb,
                         .userData = userData,
                         .zeroCopy = true});
}

uint64_t loopyIoUringRecvmsg(loopyLoop *l, int sockfd, struct msghdr *msg,
                             int flags, loopyIoUringCallback *cb,
                             void *userData) {
    return plain(l, messageEntry(LOOPY_IOURING_RECVMSG, sockfd, msg, flags), cb,
                 userData);
}

/* A message made here: the header, its pieces, and the address behind them */
typedef struct ownMessage {
    struct msghdr header;
    struct iovec pieces[];
} ownMessage;

static uint64_t sendPieces(loopyLoop *l, int sockfd, const struct iovec *pieces,
                           uint32_t count, const struct sockaddr *addr,
                           socklen_t addrlen, int flags,
                           loopyIoUringCallback *cb, void *userData) {
    ownMessage *own =
        zcalloc(1, sizeof(*own) + count * sizeof(*pieces) + addrlen);
    if (!own) {
        errno = ENOMEM;
        return 0;
    }

    memcpy(own->pieces, pieces, count * sizeof(*pieces));
    own->header.msg_iov = own->pieces;
    own->header.msg_iovlen = count;
    if (addrlen) {
        own->header.msg_name = own->pieces + count;
        own->header.msg_namelen = addrlen;
        memcpy(own->header.msg_name, addr, addrlen);
    }

    return submitOne(
        l, (ringRequest){.entry = messageEntry(LOOPY_IOURING_SENDMSG, sockfd,
                                               &own->header, flags),
                         .cb = cb,
                         .userData = userData,
                         .own = own});
}

uint64_t loopyIoUringSendto(loopyLoop *l, int sockfd, const void *buf,
                            size_t len, int flags, const struct sockaddr *addr,
                            socklen_t addrlen, loopyIoUringCallback *cb,
                            void *userData) {
    const struct iovec piece = {.iov_base = (void *)buf, .iov_len = len};
    return sendPieces(l, sockfd, &piece, 1, addr, addr ? addrlen : 0, flags, cb,
                      userData);
}

uint64_t loopyIoUringSendBundle(loopyLoop *l, int sockfd,
                                const struct iovec *pieces, uint32_t count,
                                int flags, loopyIoUringCallback *cb,
                                void *userData) {
    if (!pieces || !count) {
        errno = EINVAL;
        return 0;
    }

    return sendPieces(l, sockfd, pieces, count, NULL, 0, flags | MSG_WAITALL,
                      cb, userData);
}

/* ====================================================================
 * Into the buffers of a pool
 * ==================================================================== */

static uint64_t pooled(loopyLoop *l, ringEntry entry,
                       loopyIoUringBufferPool *pool,
                       loopyIoUringBufferCallback *cb, void *userData) {
    if (!pool || pool->gone || pool->l != l) {
        errno = EINVAL;
        return 0;
    }

    entry.flags |= IOSQE_BUFFER_SELECT;
    entry.bufIndex = pool->group;
    return submitOne(l, (ringRequest){.entry = entry,
                                      .bufferCb = cb,
                                      .userData = userData,
                                      .pool = pool});
}

uint64_t loopyIoUringReadPooled(loopyLoop *l, int fd,
                                loopyIoUringBufferPool *pool, off_t offset,
                                loopyIoUringBufferCallback *cb,
                                void *userData) {
    return pooled(l,
                  transferEntry(LOOPY_IOURING_READ, fd, NULL,
                                pool ? pool->bufferSize : 0, offset),
                  pool, cb, userData);
}

uint64_t loopyIoUringReadMultishot(loopyLoop *l, int fd,
                                   loopyIoUringBufferPool *pool,
                                   loopyIoUringBufferCallback *cb,
                                   void *userData) {
    return pooled(l,
                  (ringEntry){.opcode = LOOPY_IOURING_READ_MULTISHOT,
                              .fd = fd,
                              .off = UINT64_MAX},
                  pool, cb, userData);
}

uint64_t loopyIoUringRecvMultishot(loopyLoop *l, int sockfd,
                                   loopyIoUringBufferPool *pool, int flags,
                                   loopyIoUringBufferCallback *cb,
                                   void *userData) {
    return pooled(l,
                  (ringEntry){.opcode = LOOPY_IOURING_RECV,
                              .ioprio = IORING_RECV_MULTISHOT,
                              .fd = sockfd,
                              .opFlags = (uint32_t)flags},
                  pool, cb, userData);
}

uint64_t loopyIoUringRecvmsgMultishot(loopyLoop *l, int sockfd,
                                      loopyIoUringBufferPool *pool,
                                      socklen_t nameLen, size_t controlLen,
                                      int flags,
                                      loopyIoUringMessageCallback *cb,
                                      void *userData) {
    if (!pool || pool->gone || pool->l != l || !cb) {
        errno = EINVAL;
        return 0;
    }

    struct msghdr *asked = zcalloc(1, sizeof(*asked));
    if (!asked) {
        errno = ENOMEM;
        return 0;
    }

    asked->msg_namelen = nameLen;
    asked->msg_controllen = controlLen;
    ringEntry e = messageEntry(LOOPY_IOURING_RECVMSG, sockfd, asked, flags);
    e.ioprio = IORING_RECV_MULTISHOT;
    e.flags = IOSQE_BUFFER_SELECT;
    e.bufIndex = pool->group;
    return submitOne(l, (ringRequest){.entry = e,
                                      .messageCb = cb,
                                      .userData = userData,
                                      .pool = pool,
                                      .own = asked});
}

/* ====================================================================
 * Self-test: what the kernel does too seldom for a test to wait for
 * ==================================================================== */

typedef struct unseen {
    int calls;
    int32_t result;
} unseen;

static void noteUnseen(void *userData, int32_t result) {
    unseen *u = userData;
    u->calls++;
    u->result = result;
}

int loopyIoUringSelfTest(void) {
    loopyLoop *l = loopyNew(64);
    loopyIoUringRing *r = ringOf(l);
    if (!r) {
        loopyDelete(l);
        return 0;
    }

    int fails = 0;
    unseen of[3] = {0};

    /* Entries the kernel does not take wait, and the loop asks again soon. */
    const int fd = r->fd;
    r->fd = -1;
    fails += !loopyIoUringTimeout(l, 1, false, noteUnseen, &of[0]);
    fails += loopyIoUringTurn(l) != 1;
    fails += ringPending(r) != 1;
    r->fd = fd;

    /* What this kernel could not do is refused, where nobody would be told. */
    const uint64_t hour =
        loopyIoUringTimeout(l, 3600000000000, false, noteUnseen, &of[1]);
    r->cancelsFiles = r->updatesPolls = r->updatesTimeouts = false;
    errno = 0;
    fails += loopyIoUringCancelFd(l, 0) || errno != EOPNOTSUPP;
    errno = 0;
    fails += loopyIoUringPollUpdate(l, hour, 0) || errno != EOPNOTSUPP;
    errno = 0;
    fails +=
        loopyIoUringTimeoutUpdate(l, hour, 1, false) || errno != EOPNOTSUPP;
    fails += ringPending(r) != 2;

    /* A completion is lost: the loop still ends, and tells all three, once. */
    const bool endsLost = loopyIoUringSupports(l, LOOPY_IOURING_SEND_ZC);
    fails += !loopyIoUringTimeout(l, 1, false, noteUnseen, &of[2]);
    fails += !ringFlush(r);
    ringEnter(r->fd, 0, 2, IORING_ENTER_GETEVENTS);
    if (endsLost) {
        atomic_fetch_add(r->cqHead, 1);
        atomic_fetch_add(r->cqLost, 1);
    }

    loopyDelete(l);
    int lost = 0;
    for (int i = 0; i < 3; i++) {
        fails += of[i].calls != 1;
        lost += of[i].result == -EIO;
        fails += of[i].result != -EIO &&
                 of[i].result != (i == 1 ? -ECANCELED : -ETIME);
    }

    return fails + (lost != endsLost);
}
