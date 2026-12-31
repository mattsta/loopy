/* loopy - An efficient space-time aware event loop
 *
 * Copyright 2016 Matt Stancliff <matt@genges.com>
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "loopyPlatform.h"
#include <assert.h>
#include <fcntl.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>

#include "loopyInternal.h"
#include "loopyMetrics.h"

#include "../deps/datakit/src/datakit.h"
#include "../deps/datakit/src/timeUtil.h"

/* These are protocol functions defined by each individual adapter */
static bool loopyInternalNew(loopyLoop *l);
static bool loopyInternalResize(loopyLoop *l, size_t setSize);
static void loopyInternalFree(loopyLoop *l);
static bool loopyInternalAddEvent(loopyLoop *l, int fd, loopyAction mask);
static void loopyInternalDelEvent(loopyLoop *l, int fd, loopyAction mask);
static int loopyInternalPoll(loopyLoop *l, const struct timeval *tvp);
static char *loopyInternalName(void);

/* Local interface */
static void loopyFree(loopyLoop *l);

/* Tiny array-based data structure doubling as an O(1) lookup
 * table for FDs. We just use the FD as an index into the
 * array. */
#define fdStorageOkay(checkFd) ((checkFd) < l->setSize)

static bool fdStorageResize(loopyLoop *l, int setSize) {
    if (setSize == l->setSize) {
        return false;
    }

    /* Grow-only for now */
    assert(setSize > l->setSize);

    if (l->maxfd >= setSize) {
        /* can't resize becase our highest tracked fd is larger
         * than this resize request (which would end up being a shrink) */
        return false;
    }

    /* Grow (or shrink) to new 'setSize' */
    l->events = zrealloc(l->events, sizeof(*l->events) * setSize);
    l->fired = zrealloc(l->fired, sizeof(*l->fired) * setSize);

#if 1
    /* zero out newly allocated memory starting at previously highest offset */
    /* This math is okay becasue we are only GROWING here */
    memset(l->events + l->setSize, 0,
           (setSize - l->setSize) * sizeof(*l->events));
    memset(l->fired + l->setSize, 0,
           (setSize - l->setSize) * sizeof(*l->fired));
#endif

    l->setSize = setSize;

    if (l->state) {
        return loopyInternalResize(l, l->setSize);
    }

    return true;
}

/* Smart growth: directly calculate target size instead of repeated doubling.
 * For a fd of 100000 with initial setSize of 16, the naive loop would require
 * 12 realloc calls. This version computes the target size and resizes once. */
static inline void fdConformStorageBounds(loopyLoop *l, int fd) {
    if (likely(fdStorageOkay(fd))) {
        return;
    }

    /* Calculate minimum power-of-two size to hold fd.
     * We double until we exceed fd, then use that as the new size.
     * This provides O(1) amortized growth while ensuring alignment. */
    int newSize = l->setSize;
    while (newSize <= fd) {
        newSize *= 2;
    }

    fdStorageResize(l, newSize);
}

bool loopyInit(loopyLoop *l, int setSize) {
    if (!fdStorageResize(l, setSize)) {
        return false;
    }

    l->maxfd = -1;
    l->idle = NULL; /* a caller-provided (stack) loop is not zeroed */

    /* Initialize the fd max-heap for O(1) maxfd tracking */
    if (!loopyMaxHeapInit(&l->fdHeap, setSize)) {
        return false;
    }

    if (!loopyInternalNew(l)) {
        /* We don't free 'l' here because it could
         * be a stack allocated loopy */
        loopyMaxHeapDeinit(&l->fdHeap);
        return false;
    }

    return true;
}

bool loopyInited(const loopyLoop *l) {
    return !!l->state;
}

loopyLoop *loopyNew(int setSize) {
    loopyLoop *l = zcalloc(1, sizeof(*l));

    if (!l) {
        return NULL;
    }

    /* We also allow 'loopyLoop' to be struct allocated and initialized to all
     * zeroes, so set an 'allocated' flag for loopyFree() to check if we can
     * free 'l' directly later. */
    l->allocated = true;

    if (!loopyInit(l, setSize)) {
        loopyFree(l);
        return NULL;
    }

    assert(l->allocated);
    return l;
}

static void loopyFree(loopyLoop *l) {
    if (l) {
        loopyDeinit(l);

        if (l->allocated) {
            zfree(l);
        }
    }
}

/* Return the current set size. */
int loopyGetSetSize(const loopyLoop *l) {
    return l->setSize;
}

/* Return the highest fd currently registered. */
int loopyGetMaxFd(const loopyLoop *l) {
    return l->maxfd;
}

/* Check if the event loop has been stopped. */
bool loopyIsStopped(const loopyLoop *l) {
    return atomic_load_explicit(&l->stop, memory_order_acquire);
}

/* Get user-associated data. */
void *loopyGetUserData(const loopyLoop *l) {
    return l->userData;
}

/* Set user-associated data. */
void loopySetUserData(loopyLoop *l, void *data) {
    l->userData = data;
}

/* Return size of loopyLoop struct for stack allocation. */
size_t loopySize(void) {
    return sizeof(loopyLoop);
}

bool loopyResizeSetSize(loopyLoop *l, int setSize) {
    fdStorageResize(l, setSize);
    return true;
}

/* A loop that is running is on the stack below: its end is asked for, and done
 * when the outermost run of it is over (loopyDo). */
static bool loopyEndsLater(loopyLoop *l) {
    if (l->processingDepth == 0) {
        return false;
    }

    l->pendingDelete = true;
    loopyStop(l);
    return true;
}

void loopyDeinit(loopyLoop *l) {
    if (l && !loopyEndsLater(l)) {
#ifdef USE_IOURING
        /* The last callbacks run while the loop is whole. */
        loopyIoUringEnd(l);
#endif

        /* Mark as deleting FIRST to prevent use-after-free in callbacks */
        l->deleting = true;

        /* Disable metrics first as it may access internal state */
        loopyMetricsDisable(l);

        /* Idle/prepare/check state is keyed by this loop's address; it
         * must not outlive the loop (needs the timer wheel, freed below) */
        loopyIdleLoopDeinit(l);

        /* Free timer wheel if exists */
        if (l->timer) {
            timerWheelFree(l->timer);
            l->timer = NULL;
        }

        /* Free max heap - this handles its own null checks */
        loopyMaxHeapDeinit(&l->fdHeap);

        /* Free fd storage arrays */
        if (l->events) {
            zfree(l->events);
            l->events = NULL;
        }

        if (l->fired) {
            zfree(l->fired);
            l->fired = NULL;
        }

        /* Free platform-specific internal state, safe to call even if already
         * freed */
        loopyInternalFree(l);

        /* Zero out structure to ensure clean state */
        *l = (loopyLoop){0};
    }
}

void loopyDelete(loopyLoop *l) {
    if (l) {
        /* IDEMPOTENT: If already deleted (state is NULL), nothing to do.
         * This handles test suite cleanup calling delete after deferred
         * completion. */
        if (!l->state && !l->timer && !l->events) {
            return; /* Already deleted */
        }

        if (loopyEndsLater(l)) {
            return;
        }

        /* Safe to delete now - not currently processing events */
        /* Save allocated because loopyDeinit() zeroes out 'l' memory */
        const bool isAllocated = l->allocated;
        loopyInternalFree(l);

        loopyDeinit(l);

        if (isAllocated) {
            zfree(l);
        }
    }
}

void loopyStop(loopyLoop *l) {
    /* Callable from a callback, a signal handler, or another thread —
     * so this is a release store into `stop`'s OWN storage, never a
     * bitfield update that would drag its neighbours along with it
     * (see the field's note in loopyInternal.h). */
    atomic_store_explicit(&l->stop, true, memory_order_release);
}

static bool _loopyNewFileEvent(loopyLoop *l, int fd, loopyAction mask,
                               loopyFileCallback *cb, void *clientData) {
    fdConformStorageBounds(l, fd);

    loopyFileEvent *fe = &l->events[fd];
    const bool wasEmpty = (fe->mask == LOOPY_ACTION_NONE);

    /* READ and PEER_CLOSED never share an fd: kqueue serves both through
     * the fd's one read filter, level-triggered for READ and EV_CLEAR for
     * PEER_CLOSED, and a second EV_ADD would re-arm the first's filter.
     * Refused here, for every adapter, before any kernel call. */
    if ((loopyActionIsRead(mask) && loopyActionIsPeerClosed(fe->mask)) ||
        (loopyActionIsPeerClosed(mask) && loopyActionIsRead(fe->mask))) {
        return false;
    }

    // cppcheck-suppress knownConditionTrueFalse
    if (!loopyInternalAddEvent(l, fd, mask)) {
        return false;
    }

    fe->mask |= mask;
    if (loopyActionIsRead(mask)) {
        fe->readCallback = cb;
    }

    if (loopyActionIsWrite(mask)) {
        fe->writeCallback = cb;
    }

    if (loopyActionIsPeerClosed(mask)) {
        fe->peerClosedCallback = cb;
    }

    fe->clientData = clientData;

    /* Add fd to heap if this is a new registration */
    if (wasEmpty) {
        loopyMaxHeapInsert(&l->fdHeap, fd);
    }

    /* Update maxfd from heap - O(1) */
    loopyHeapValue heapMax = loopyMaxHeapPeek(&l->fdHeap);
    l->maxfd = (heapMax != LOOPY_HEAP_EMPTY_VALUE) ? heapMax : -1;

    return true;
}

bool loopyRegisterRead(loopyLoop *l, int fd, loopyFileCallback *cb,
                       void *clientData) {
    return _loopyNewFileEvent(l, fd, LOOPY_ACTION_READ, cb, clientData);
}

bool loopyRegisterWrite(loopyLoop *l, int fd, loopyFileCallback *cb,
                        void *clientData) {
    return _loopyNewFileEvent(l, fd, LOOPY_ACTION_WRITE, cb, clientData);
}

bool loopyRegisterPeerClosed(loopyLoop *l, int fd, loopyFileCallback *cb,
                             void *clientData) {
    return _loopyNewFileEvent(l, fd, LOOPY_ACTION_PEER_CLOSED, cb, clientData);
}

bool loopyRegisterWriteIfNoneExists(loopyLoop *l, int fd, loopyFileCallback *cb,
                                    void *clientData) {
    fdConformStorageBounds(l, fd);

    const loopyFileEvent *const fe = &l->events[fd];
    if (fe->mask & LOOPY_ACTION_WRITE) {
        /* Already registered for writing, don't register again. */
        return false;
    }

    return loopyRegisterWrite(l, fd, cb, clientData);
}

static void _loopyDeleteFileEvent(loopyLoop *l, int fd, loopyAction mask) {
    if (!fdStorageOkay(fd)) {
        /* 'fd' is beyond our storage extent, so we can't delete anything. */
        return;
    }

    loopyFileEvent *fe = &l->events[fd];

    /* If mask is LOOPY_ACTION_NONE, then this 'fd' slot in 'l->events'
     * is already empty.  Nothing to delete. */
    if (fe->mask == LOOPY_ACTION_NONE) {
        return;
    }

    loopyInternalDelEvent(l, fd, mask);
    fe->mask = fe->mask & (~mask);

    /* If we just deleted all active masks, remove fd from heap and update
     * maxfd. Using max-heap gives O(log n) removal instead of O(n) scan.
     * The registration ends here, so its generation moves on: an event a
     * batch already fired for it reaches no later registration. */
    if (fe->mask == LOOPY_ACTION_NONE) {
        fe->generation++;
        loopyMaxHeapRemove(&l->fdHeap, fd);

        /* Update maxfd from heap - O(1) */
        loopyHeapValue heapMax = loopyMaxHeapPeek(&l->fdHeap);
        l->maxfd = (heapMax != LOOPY_HEAP_EMPTY_VALUE) ? heapMax : -1;
    }
}

void loopyUnregisterRead(loopyLoop *l, int fd) {
    _loopyDeleteFileEvent(l, fd, LOOPY_ACTION_READ);
}

void loopyUnregisterWrite(loopyLoop *l, int fd) {
    _loopyDeleteFileEvent(l, fd, LOOPY_ACTION_WRITE);
}

void loopyUnregisterReadWrite(loopyLoop *l, int fd) {
    _loopyDeleteFileEvent(l, fd, LOOPY_ACTION_ALL | LOOPY_ACTION_PEER_CLOSED);
}

void loopyUnregisterPeerClosed(loopyLoop *l, int fd) {
    /* Only an armed interest is deleted, so a disarm with none armed makes
     * no kernel call (epoll would re-MOD the fd; io_uring's poll ring
     * removes and re-arms its poll on any delete) */
    if (loopyActionIsPeerClosed(loopyGetEvents(l, fd))) {
        _loopyDeleteFileEvent(l, fd, LOOPY_ACTION_PEER_CLOSED);
    }
}

loopyAction loopyGetEvents(loopyLoop *l, int fd) {
    if (!fdStorageOkay(fd)) {
        return 0;
    }

    const loopyFileEvent *fe = &l->events[fd];

    return fe->mask;
}

uint64_t loopyRegisterTimer(loopyLoop *l, uint64_t startAfterMicroseconds,
                            uint64_t repeatEveryMicroseconds,
                            timerWheelCallback *cb, void *clientData) {
    if (!l->timer) {
        l->timer = timerWheelNew();
        if (!l->timer) {
            return false;
        }
    }

    return timerWheelRegister(l->timer, startAfterMicroseconds,
                              repeatEveryMicroseconds, cb, clientData);
}

bool loopyUnregisterTimer(loopyLoop *l, timerWheelId id) {
    return timerWheelUnregister(l->timer, id);
}

/* Process every pending time event, then every pending file event
 * (that may be registered by time event callbacks just processed).
 * Without special flags the function sleeps until some file event
 * fires, or when the next time event occurs (if any).
 *
 * If flags is 0, the function does nothing and returns.
 * LOOPY_EVENTS_ALL processes all events
 * LOOPY_EVENTS_FILE processes only file events
 * LOOPY_EVENTS_TIME processes only time events
 * LOOPY_EVENTS_NOWAIT processes all events without any blocking
 *
 * Returns number of events processed. */

#define NOWAIT(f) ((f) & LOOPY_EVENTS_NOWAIT)
#define WAIT(f) (!NOWAIT(f))
#define HAS_TIMERS(f) ((l->timer) && ((f) & LOOPY_EVENTS_TIME))
#define HAS_FDS(f) ((f) & LOOPY_EVENTS_FILE)

/* ONE POLL BATCH'S DELIVERY: every fired event of the batch the poll
 * just wrote into `l->fired`, in order.
 *
 * An event the poll
 * fired for an fd reaches that fd's registration as it stood at the
 * poll, never a later one at the same number: an earlier callback of the
 * batch may close the fd and a new socket take its number and register.
 * Each event is stamped with its fd's generation before any callback
 * runs, and delivered only while the generation is unchanged.  Nothing
 * is lost by a skip: readiness is level-triggered, so a live
 * registration is reported again by the next poll, and a peer-closed
 * interest is armed against the end of input as it already stands.
 *
 * Within one fired event: read, then write, then peer-closed (kqueue
 * fires each filter as its own event).  The readiness callbacks see only
 * the readiness bits (LOOPY_ACTION_ALL).  The peer-closed interest ends
 * BEFORE its callback runs, so it is delivered once per registration
 * whatever the adapter reports again; the callback may close the fd,
 * register anew, or unregister (a no-op). */
static size_t loopyFiredDeliver(loopyLoop *l, const int numevents) {
    for (int j = 0; j < numevents; j++) {
        l->fired[j].generation = l->events[l->fired[j].fd].generation;
    }
    size_t processed = 0;
    for (int j = 0; j < numevents; j++, processed++) {
        const int fd = l->fired[j].fd;
        const uint64_t generation = l->fired[j].generation;
        loopyFileEvent *fe = &l->events[fd];
        const loopyAction mask = l->fired[j].mask;
        const loopyAction readiness = (loopyAction)(mask & LOOPY_ACTION_ALL);

        /* fe->mask & mask & ... code: maybe an already processed
         * event removed an element that fired and we still didn't
         * process, so we check if event is still valid. */
        if (fe->generation == generation &&
            (fe->mask & loopyActionIsRead(mask))) {
            /* Cache events pointer to detect reallocation during callback.
             * This avoids unconditional re-fetch on the common path where
             * no reallocation occurs. */
            const loopyFileEvent *const eventsBefore = l->events;
            fe->readCallback(l, fd, fe->clientData, readiness);
            /* Only re-fetch if events array was reallocated during callback
             */
            if (unlikely(l->events != eventsBefore)) {
                fe = &l->events[fd];
            }
        }

        if (fe->generation == generation &&
            (fe->mask & loopyActionIsWrite(mask))) {
            const loopyFileEvent *const eventsBefore = l->events;
            fe->writeCallback(l, fd, fe->clientData, readiness);
            if (unlikely(l->events != eventsBefore)) {
                fe = &l->events[fd];
            }
        }

        if (fe->generation == generation &&
            (fe->mask & loopyActionIsPeerClosed(mask))) {
            loopyFileCallback *const cb = fe->peerClosedCallback;
            void *const clientData = fe->clientData;
            _loopyDeleteFileEvent(l, fd, LOOPY_ACTION_PEER_CLOSED);
            cb(l, fd, clientData, LOOPY_ACTION_PEER_CLOSED);
        }
    }
    return processed;
}

static size_t loopyProcessEvents(loopyLoop *l, loopyEvents flags) {
    size_t processed = 0;

    const bool hasTimers = HAS_TIMERS(flags);
    const bool requestedWait = WAIT(flags);
    int numevents = 0;
    timerWheelSystemMonotonicUs shortest = 0;
#ifdef USE_IOURING
    const bool busy = loopyIoUringBusy(l);
#else
    const bool busy = false;
#endif
    if (l->maxfd >= 0 || busy || (hasTimers && requestedWait)) {
        struct timeval tv = {0};

        if (hasTimers && requestedWait) {
            shortest = timerWheelNextTimerEventStartUs(l->timer);
            if (shortest > 0) {
                /* Calculate time missing for nearest timer to fire. */
                const int64_t nowUs = timeUtilMonotonicUs();

                /* How long until next timer event? */
                const int64_t startOffsetUs = (int64_t)shortest - nowUs;

                if (startOffsetUs > 0) {
                    tv.tv_sec = startOffsetUs / 1000000;
                    tv.tv_usec = startOffsetUs % 1000000;
                }

                loopyMetricsPollEntry(l);
                numevents = loopyInternalPoll(l, &tv);
                loopyMetricsPollExit(l, numevents);
            } else {
                /* else, 'requestedWait' with no timer, so wait forever */
                loopyMetricsPollEntry(l);
                numevents = loopyInternalPoll(l, NULL);
                loopyMetricsPollExit(l, numevents);
            }
        } else {
            /* If nowait requested, run with immediate return 'tv',
             * else wait forever. */
            if (NOWAIT(flags)) {
                /* poll for any waiting events;
                 * if no events, return immediately. */

                /* here, 'tv' is still initialized zero. */
                loopyMetricsPollEntry(l);
                numevents = loopyInternalPoll(l, &tv);
                loopyMetricsPollExit(l, numevents);
            } else {
                /* poll for events forever until an inbound event appears. */
                loopyMetricsPollEntry(l);
                numevents = loopyInternalPoll(l, NULL);
                loopyMetricsPollExit(l, numevents);
            }
        }

        /* Track events processed */
        loopyMetricsAddEventsProcessed(l, numevents);

        processed += loopyFiredDeliver(l, numevents);
    }

    /* Check time events */
    if (hasTimers) {
        /* Only run timer if we have 0 'numevents' (meaning
         * we triggered the timeout) OR if the shortest duration
         * is less than the current monotonic time (or would activate really
         * soon anyway) */
        if (!atomic_load_explicit(&l->stop, memory_order_acquire) && shortest &&
            (!numevents || (shortest + 10) <= (int64_t)timeUtilMonotonicUs())) {
            loopyMetricsIncrementTimersProcessed(l);
            timerWheelProcessTimerEvents(l->timer);
        }
    }

    /* return count of total processed file events */
    return processed;
}

/* THE STALE-EVENT SELF-TEST.  One batch holds a READ on a trigger fd and
 * a WRITE on fd x.  The trigger's callback closes x and puts a new socket
 * at x's number, registered for WRITE.  The batch's WRITE was x's, not the
 * new socket's, so the new socket's callback must not run in this batch
 * (and x's own never can).  The batch is written by hand, as a poll
 * writes it, and delivered by the batch's own delivery. */
typedef struct loopyStaleProbe {
    int xfd;
    int peer;
    int replacementDelivered;
    int originalDelivered;
    int setupFailed;
} loopyStaleProbe;

static void loopyStaleReplacementWrite(loopyLoop *l, int fd, void *clientData,
                                       loopyAction mask) {
    (void)l;
    (void)fd;
    (void)mask;
    ((loopyStaleProbe *)clientData)->replacementDelivered++;
}

static void loopyStaleOriginalWrite(loopyLoop *l, int fd, void *clientData,
                                    loopyAction mask) {
    (void)l;
    (void)fd;
    (void)mask;
    ((loopyStaleProbe *)clientData)->originalDelivered++;
}

static void loopyStaleTriggerRead(loopyLoop *l, int fd, void *clientData,
                                  loopyAction mask) {
    (void)fd;
    (void)mask;
    loopyStaleProbe *p = clientData;
    loopyUnregisterReadWrite(l, p->xfd);
    int y[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, y) != 0) {
        p->setupFailed++;
        return;
    }
    /* dup2 closes x and puts the new socket at x's number in one act. */
    if (dup2(y[0], p->xfd) < 0) {
        p->setupFailed++;
        close(y[0]);
        close(y[1]);
        return;
    }
    close(y[0]);
    p->peer = y[1];
    if (!loopyRegisterWrite(l, p->xfd, loopyStaleReplacementWrite, p)) {
        p->setupFailed++;
    }
}

int loopyStaleFiredEventSelfTest(void) {
    int trigger[2];
    int x[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, trigger) != 0) {
        return 1;
    }
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, x) != 0) {
        close(trigger[0]);
        close(trigger[1]);
        return 1;
    }
    loopyLoop *l = loopyNew(64);
    int fails = 0;
    loopyStaleProbe p = {.xfd = x[0], .peer = -1};
    if (!l || !loopyRegisterRead(l, trigger[0], loopyStaleTriggerRead, &p) ||
        !loopyRegisterWrite(l, x[0], loopyStaleOriginalWrite, &p)) {
        fails++;
    } else {
        l->fired[0].fd = trigger[0];
        l->fired[0].mask = LOOPY_ACTION_READ;
        l->fired[1].fd = x[0];
        l->fired[1].mask = LOOPY_ACTION_WRITE;
        l->processingDepth++;
        (void)loopyFiredDeliver(l, 2);
        l->processingDepth--;
        if (p.setupFailed != 0) {
            fails++;
        }
        if (p.replacementDelivered != 0) {
            fails++; /* the closed fd's WRITE reached the socket reusing it */
        }
        if (p.originalDelivered != 0) {
            fails++; /* a closed fd's own callback ran */
        }
        loopyUnregisterReadWrite(l, trigger[0]);
        loopyUnregisterReadWrite(l, x[0]);
    }
    fprintf(stderr,
            "loopyStaleFiredEventSelfTest: %s (replacement %d, "
            "original %d)\n",
            fails == 0 ? "PASS" : "FAIL", p.replacementDelivered,
            p.originalDelivered);
    close(trigger[0]);
    close(trigger[1]);
    close(x[0]);
    close(x[1]);
    if (p.peer >= 0) {
        close(p.peer);
    }
    loopyDelete(l);
    return fails;
}

/* How a callback ends the loop it is run by */
typedef struct loopyEndProbe {
    bool deinit; /* or delete */
    bool inside; /* run the loop from the callback first, and end it there */
    int calls;
} loopyEndProbe;

static void loopyEndIt(loopyLoop *l, void *clientData) {
    loopyEndProbe *p = clientData;
    if (++p->calls == 1 && p->inside) {
        loopyMain(l); /* comes back here, and ends it */
        loopyMain(l); /* runs nothing: the end was asked for */
        return;
    }

    if (p->deinit) {
        loopyDeinit(l);
    } else {
        loopyDelete(l);
    }
}

static void loopyEndNothing(loopyLoop *l, int fd, void *clientData,
                            loopyAction mask) {
    (void)l;
    (void)fd;
    (void)clientData;
    (void)mask;
}

static void loopyEndOnWrite(loopyLoop *l, int fd, void *clientData,
                            loopyAction mask) {
    (void)fd;
    (void)mask;
    loopyEndIt(l, clientData);
}

/* A descriptor closed while another one keeps its file open stays in an epoll
 * set, where nobody can take it out: more can be ready than the loop tracks. */
int loopyMoreReadyThanFitsSelfTest(void) {
    enum { SIZE = 128, FROM = 32, FILES = 3 };
    int fails = 0;
    int ends[FILES][2];
    loopyLoop *l = loopyNew(SIZE);
    if (!l) {
        return 1;
    }

    for (int f = 0; f < FILES; f++) {
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, ends[f]) != 0 ||
            write(ends[f][1], "x", 1) != 1) {
            return 1;
        }
    }

    for (int f = 0; f < FILES - 1; f++) {
        for (int at = FROM; at < SIZE; at++) {
            const int fd = fcntl(ends[f][0], F_DUPFD_CLOEXEC, at);
            if (fd >= 0 && fd < SIZE) {
                loopyRegisterRead(l, fd, loopyEndNothing, NULL);
            }

            if (fd >= 0) {
                close(fd);
            }

            if (fd >= 0 && fd < SIZE) {
                loopyUnregisterReadWrite(l, fd);
            }
        }
    }

    /* None is written behind the end, and one that is wanted comes through. */
    const int wanted = ends[FILES - 1][0];
    bool came = false;
    fails += !loopyRegisterRead(l, wanted, loopyEndNothing, NULL);
    for (int round = 0; round < 16 && !came; round++) {
        const struct timeval now = {0};
        const int ready = loopyInternalPoll(l, &now);
        fails += ready > l->setSize;
        for (int i = 0; i < ready && i < l->setSize; i++) {
            came |= l->fired[i].fd == wanted;
        }
    }

    fails += !came || l->setSize != SIZE;
    loopyDelete(l);
    for (int f = 0; f < FILES; f++) {
        close(ends[f][0]);
        close(ends[f][1]);
    }

    fprintf(stderr, "loopyMoreReadyThanFitsSelfTest: %s\n",
            fails == 0 ? "PASS" : "FAIL");
    return fails;
}

int loopyEndsFromInsideSelfTest(void) {
    int fails = 0;
    int ends[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, ends) != 0) {
        return 1;
    }

    enum { FILE_EVENT, BEFORE_SLEEP, AFTER_SLEEP, KINDS };
    for (int i = 0; i < KINDS * 4; i++) {
        const int kind = i % KINDS;
        loopyEndProbe p = {.deinit = i / KINDS % 2, .inside = i / KINDS / 2};
        loopyLoop own = {0};
        loopyLoop *l = p.deinit ? &own : loopyNew(64);
        if (!l || (p.deinit && !loopyInit(l, 64)) ||
            !loopyRegisterWrite(l, ends[0], loopyEndOnWrite, &p)) {
            fails++;
            continue;
        }

        if (kind != FILE_EVENT) {
            loopyUnregisterReadWrite(l, ends[0]);
            if (kind == BEFORE_SLEEP) {
                l->sleep.before.cb = loopyEndIt;
                l->sleep.before.clientData = &p;
            } else {
                l->sleep.after.cb = loopyEndIt;
                l->sleep.after.clientData = &p;
            }
            /* The hook after the poll is reached by a poll that returns */
            if (!loopyRegisterRead(l, ends[1], loopyEndNothing, NULL) ||
                write(ends[0], "x", 1) != 1) {
                fails++;
            }
        }

        loopyMain(l);
        fails += p.calls != (p.inside ? 2 : 1);
        fails += p.deinit && loopyInited(&own); /* not ended */
        char bytes[8];
        if (kind != FILE_EVENT && read(ends[1], bytes, sizeof(bytes)) < 1) {
            fails++;
        }
    }

    close(ends[0]);
    close(ends[1]);
    fprintf(stderr, "loopyEndsFromInsideSelfTest: %s\n",
            fails == 0 ? "PASS" : "FAIL");
    return fails;
}

#if 0
/* Removed because... why use it? */
/* Wait for milliseconds until the given file descriptor becomes
 * writable/readable/exception */
int loopyWait(int fd, loopyAction mask, uint64_t milliseconds) {
    struct pollfd pfd = {0};
    int retmask = 0;
    int retval = 0;

    pfd.fd = fd;
    if (loopyActionIsRead(mask)) {
        pfd.events |= POLLIN;
    }

    if (loopyActionIsWrite(mask)) {
        pfd.events |= POLLOUT;
    }

    if ((retval = poll(&pfd, 1, milliseconds)) == 1) {
        if (pfd.revents & POLLIN) {
            retmask |= LOOPY_ACTION_READ;
        }

        if (pfd.revents & POLLOUT) {
            retmask |= LOOPY_ACTION_WRITE;
        }

        if (pfd.revents & POLLERR) {
            retmask |= LOOPY_ACTION_WRITE;
        }

        if (pfd.revents & POLLHUP) {
            retmask |= LOOPY_ACTION_WRITE;
        }

        return retmask;
    }

    return retval;
}
#endif

DK_INLINE_ALWAYS void loopyDo(loopyLoop *l, loopyEvents mode) {
    /* Run from a callback of a loop whose end was asked for: there is nothing
     * more to run, and the stop must stay for the run outside. */
    if (l->pendingDelete) {
        return;
    }

    /* Every callback of the loop runs inside this, the sleep hooks included. */
    l->processingDepth++;

    /* The documented entry reset: a loop re-run after a stop runs
     * again.  It is the loop thread's own store and it RACES A STOPPER
     * BY DESIGN — a loopyStop issued before the loop reaches here is
     * discarded, which is why an embedder that stops a loop it has not
     * yet seen start must re-issue the stop rather than assume it took.
     * Atomic so the discard is the only hazard, not a torn flag. */
    atomic_store_explicit(&l->stop, false, memory_order_relaxed);
    while (!atomic_load_explicit(&l->stop, memory_order_acquire)) {
        /* Track loop iterations for metrics */
        loopyMetricsIncrementIterations(l);

        if (l->sleep.before.cb) {
            l->sleep.before.cb(l, l->sleep.before.clientData);
            if (atomic_load_explicit(&l->stop, memory_order_acquire)) {
                break;
            }
        }

        loopyProcessEvents(l, mode);

        if (l->sleep.after.cb &&
            !atomic_load_explicit(&l->stop, memory_order_acquire)) {
            l->sleep.after.cb(l, l->sleep.after.clientData);
        }
    }

    /* The end that a callback asked for, once no run of the loop is left */
    if (--l->processingDepth == 0 && l->pendingDelete) {
        const bool isAllocated = l->allocated;
        loopyInternalFree(l);
        loopyDeinit(l);
        if (isAllocated) {
            zfree(l);
        }
    }
}

void loopyMain(loopyLoop *l) {
    loopyDo(l, LOOPY_EVENTS_ALL);
}

void loopyMainFdOnly(loopyLoop *l) {
    loopyDo(l, LOOPY_EVENTS_FILE);
}

const char *loopyAdapterName(void) {
    return loopyInternalName();
}

const char *loopyStatusString(loopyStatus status) {
    switch (status) {
    case LOOPY_OK:
        return "OK";
    case LOOPY_ERROR:
        return "Error";
    case LOOPY_INVALID:
        return "Invalid argument";
    case LOOPY_TIMEOUT:
        return "Timeout";
    case LOOPY_CANCELLED:
        return "Cancelled";
    case LOOPY_CLOSED:
        return "Closed";
    case LOOPY_WOULD_BLOCK:
        return "Would block";
    case LOOPY_NOMEM:
        return "Out of memory";
    case LOOPY_NOT_FOUND:
        return "Not found";
    case LOOPY_BUSY:
        return "Busy";
    case LOOPY_AGAIN:
        return "Try again";
    case LOOPY_EOF:
        return "End of file";
    default:
        return "Unknown status";
    }
}

bool loopyHasCapability(loopyCapability cap) {
    switch (cap) {
    /* I/O backends - determined at compile time */
    case LOOPY_CAP_EPOLL:
#ifdef __linux__
        return true;
#else
        return false;
#endif

    case LOOPY_CAP_KQUEUE:
#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) ||      \
    defined(__NetBSD__) || defined(__DragonFly__)
        return true;
#else
        return false;
#endif

    case LOOPY_CAP_IOURING:
#ifdef USE_IOURING
        return true;
#else
        return false;
#endif

    case LOOPY_CAP_DEVPOLL:
#ifdef __sun
        return true;
#else
        return false;
#endif

    case LOOPY_CAP_SELECT:
        return true; /* Always available as fallback */

    /* Features - always available in this build */
    case LOOPY_CAP_TLS:
        return true; /* mbedTLS is always linked */

    case LOOPY_CAP_DNS_ASYNC:
        return true; /* loopyDNS always available */

    case LOOPY_CAP_FS_EVENTS:
#if defined(__APPLE__) || defined(__linux__) || defined(__FreeBSD__)
        return true; /* kqueue or inotify */
#else
        return false;
#endif

    case LOOPY_CAP_PROCESS:
        return true; /* loopyProcess always available on POSIX */

    case LOOPY_CAP_SIGNALS:
        return true; /* loopySignal always available on POSIX */

    default:
        return false;
    }
}

void loopySetBeforeSleepCallback(loopyLoop *l, loopyCallback *cb,
                                 void *clientData) {
    l->sleep.before.cb = cb;
    l->sleep.before.clientData = clientData;
}

void loopySetAfterSleepCallback(loopyLoop *l, loopyCallback *cb,
                                void *clientData) {
    l->sleep.after.cb = cb;
    l->sleep.after.clientData = clientData;
}

/* Originally, long ago, before updating modern features, and modern standards:
 * Copyright (c) 2006-2010, Salvatore Sanfilippo <antirez at gmail dot com>
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 *   * Redistributions of source code must retain the above copyright notice,
 *     this list of conditions and the following disclaimer.
 *   * Redistributions in binary form must reproduce the above copyright
 *     notice, this list of conditions and the following disclaimer in the
 *     documentation and/or other materials provided with the distribution.
 *   * Neither the name of Redis nor the names of its contributors may be used
 *     to endorse or promote products derived from this software without
 *     specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */
