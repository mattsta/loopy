/* loopyInternal.h - Internal implementation details for loopy
 *
 * This header is for internal use only and should not be included by
 * library users. The structures defined here may change without notice
 * between versions.
 *
 * Copyright 2016-2024 Matt Stancliff <matt@genges.com>
 *
 * Licensed under the Apache License, Version 2.0
 */

#ifndef LOOPY_INTERNAL_H
#define LOOPY_INTERNAL_H

#include "../deps/datakit/src/timerWheel.h"
#include "loopy.h"
#include "loopyMaxHeap.h"

#include <stdatomic.h>

/* ============================================================================
 * Internal Structures
 * ============================================================================
 */

/* File event structure */
typedef struct loopyFileEvent {
    loopyFileCallback *readCallback;
    loopyFileCallback *writeCallback;
    /* LOOPY_ACTION_PEER_CLOSED's: run once, the interest ended first */
    loopyFileCallback *peerClosedCallback;
    void *clientData;
    loopyAction mask;
    /* The registration's generation: raised when the fd's last interest
     * is removed, so a later registration at the same number (the fd
     * closed and reused) is a different generation. */
    uint64_t generation;
} loopyFileEvent;

/* A fired event, stamped with its fd's generation when its batch's
 * delivery begins */
typedef struct loopyFiredEvent {
    int fd;
    uint32_t mask;
    uint64_t generation;
} loopyFiredEvent;

/* Forward declaration for metrics */
struct loopyMetricsInternal;

/* Event loop structure (opaque to users, defined here for internal use) */
struct loopyLoop {
    void *state;            /* internal platform adapter state */
    loopyFileEvent *events; /* array of registered events of length 'setSize' */
    loopyFiredEvent *fired; /* array of fired events of length 'setSize' */
    loopyMaxHeap fdHeap;    /* max-heap for O(1) maxfd tracking (embedded) */
    struct {
        struct {
            loopyCallback *cb;
            void *clientData;
        } before;
        struct {
            loopyCallback *cb;
            void *clientData;
        } after;
    } sleep;
    timerWheel *timer;
    struct loopyMetricsInternal *metrics; /* optional performance metrics */
    void *userData;                       /* user-provided data pointer */
    int setSize; /* max number of file descriptors tracked */
    int maxfd;   /* highest fd registered (bounds checking 'events', 'fired') */
    struct {
        int writeFd;
        int readFd;
    } managementPipe;
    /* Nesting level of event processing (deferred deletion) */
    int processingDepth;
    /* Event loop should stop.
     *
     * THE ONE CROSS-THREAD FIELD IN THIS STRUCT, and the reason it is
     * not a bitfield beside its neighbours.  loopyStop is documented
     * callable from a signal handler or another thread entirely, which
     * makes this an object two threads touch — and a bitfield write is
     * a read-modify-write of the whole containing storage unit, so a
     * foreign loopyStop packed in here would reload and write back
     * `deleting`, `pendingDelete` and `allocated` as it found them.
     * The loop thread sets exactly those three around a deferred
     * delete, so the clobber lands precisely where its cost is a lost
     * teardown rather than a lost stop.
     *
     * Its own storage, then, and atomic: RELEASE on the stop so
     * whatever the stopper arranged before it is visible to the loop,
     * ACQUIRE on every loop-side read. */
    atomic_bool stop;
    /* Loop-thread-owned; never touched from off the loop. */
    /* Loop is being deleted (use-after-free protection) */
    uint8_t deleting : 1;
    /* Deletion requested while processing (deferred) */
    uint8_t pendingDelete : 1;
    /* Loop was heap-allocated (vs stack) */
    uint8_t allocated : 1;
    /* Idle/prepare/check state (loopyIdle.c), created on the first handle.
     * Owned by this loop and touched only from its thread, so loops on
     * different threads share nothing.  Last so earlier offsets keep. */
    struct loopyIdleManager *idle;
    /* Operations carried by io_uring (loopyIoUring.c), or NULL */
    struct loopyIoUringRing *ring;
};

/* ============================================================================
 * Internal API (for adapters and modules)
 * ============================================================================
 */

/**
 * Process file descriptor events that have fired.
 *
 * Internal function called by I/O adapters to notify the event loop of
 * file descriptor events that occurred. This processes the events and invokes
 * registered callbacks for each affected file descriptor.
 *
 * @param l The event loop
 * @param numevents Number of file descriptor events that have fired
 *
 * @note Internal function - called by event loop adapters only
 * @note Thread Safety: Must be called from the event loop thread
 * @note This is called after a poll/select/epoll/kqueue operation returns
 */
void loopyProcessFiredEvents(loopyLoop *l, int numevents);

/* The ring of a loop on epoll (loopyIoUring.c, built with USE_IOURING) */
typedef struct loopyIoUringRing loopyIoUringRing;

/* What an epoll event of the ring's descriptor carries in place of one */
#define LOOPY_IOURING_MARKER (-1)

/**
 * Make the ring of a loop and put it into its epoll set.
 *
 * Without a ring the loop is what it is without USE_IOURING.
 *
 * @param l The event loop
 * @param epollFd The loop's epoll set
 * @return true if the loop has a ring now, false if the kernel has no io_uring,
 *         does not allow it here, or lacks something it needs
 */
bool loopyIoUringBegin(loopyLoop *l, int epollFd);

/**
 * Whether a loop has a ring that this process may use.
 *
 * @param l The event loop
 * @return true if so, false if there is none or it is the parent's of a fork
 */
bool loopyIoUringIsHere(const loopyLoop *l);

/**
 * Call back for what is done, and hand over what was submitted.
 *
 * @param l The event loop, which must have a ring
 * @return The most milliseconds the poll may wait after it, or -1 for no limit
 */
int loopyIoUringTurn(loopyLoop *l);

/**
 * In a forked child, give up what it has of its parent's ring.
 *
 * @param l The event loop, which must have a ring
 * @return true the one time that this was done: the epoll set is the parent's
 *         too, so the child needs one of its own
 */
bool loopyIoUringLetGo(loopyLoop *l);

/**
 * Whether operations are under way: the loop has something to wait for.
 *
 * @param l The event loop
 * @return true if so, false if not or if there is no ring
 */
bool loopyIoUringBusy(const loopyLoop *l);

/**
 * End all operations, wait for them, and take the ring down.
 *
 * Their callbacks run in here. Does nothing if there is no ring.
 *
 * @param l The event loop
 */
void loopyIoUringEnd(loopyLoop *l);

/**
 * Tear down the idle/prepare/check state of a loop (loopyIdle.c).
 *
 * Called from loopyDeinit() while the loop is still intact.
 *
 * @param l The event loop being deinitialized
 */
void loopyIdleLoopDeinit(loopyLoop *l);

/* ============================================================================
 * Internal Timer API
 *
 * Low-level timer registration used by loopyTimer.h implementation.
 * Users should use loopyTimer.h for timer operations.
 * ============================================================================
 */

/**
 * Register a timer on the loop's wheel, creating the wheel on first use.
 *
 * The wheel's clock starts at that first registration, so a loop first served
 * long after it fires every repeating timer once per missed period as the wheel
 * catches up.
 *
 * @param l The event loop
 * @param startAfterMicroseconds Delay before the timer first fires
 * @param repeatEveryMicroseconds Interval after that, or 0 to fire once
 * @param cb Called each time the timer fires
 * @param clientData Passed to the callback
 * @return The timer id for loopyUnregisterTimer(), or 0 on failure
 *
 * @note Internal function - use loopyTimer.h instead
 * @note Thread Safety: Must be called from the event loop thread
 */
uint64_t loopyRegisterTimer(loopyLoop *l, uint64_t startAfterMicroseconds,
                            uint64_t repeatEveryMicroseconds,
                            timerWheelCallback *cb, void *clientData);

/**
 * Unregister and cancel a timer.
 *
 * Removes a timer from the event loop's timer wheel and cancels it. If the
 * timer has already fired or been cancelled, this is a no-op. After this call,
 * the timer's callback will not be invoked.
 *
 * @param l The event loop
 * @param id The timer ID returned by loopyRegisterTimer()
 *
 * @return true if the timer was successfully cancelled, false if the timer
 *         was already fired, already cancelled, or the ID is invalid
 *
 * @note Internal function - call loopyTimerCancel() from loopyTimer.h instead
 * @note Thread Safety: Must be called from the event loop thread
 * @note Idempotent - safe to call multiple times with the same ID
 * @note If called while the timer's callback is executing, the return value
 *       is undefined (race condition)
 */
bool loopyUnregisterTimer(loopyLoop *l, timerWheelId id);

#endif /* LOOPY_INTERNAL_H */
