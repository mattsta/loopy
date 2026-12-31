/* Linux epoll(2) based loopy.c module
 *
 * Copyright (c) 2009-2012, Salvatore Sanfilippo <antirez at gmail dot com>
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

#include "loopy.c"

#include <fcntl.h>
#include <limits.h>
#include <sys/epoll.h>
#include <sys/syscall.h>
#include <unistd.h>

/* epoll_pwait2(2), Linux 5.11, by its number: headers older than it build a
 * program that newer kernels run.  A call added since 5.1 has one number on
 * every architecture but these. */
#if !defined(SYS_epoll_pwait2) && !defined(__alpha__) && !defined(__mips__) && \
    !(defined(__x86_64__) && defined(__ILP32__))
#define SYS_epoll_pwait2 441
#endif

/* struct __kernel_timespec, as wide on a 32-bit machine */
typedef struct epollWait {
    int64_t seconds;
    int64_t nanoseconds;
} epollWait;

typedef struct loopyInternalState {
    struct epoll_event *events;
    int epollFd;
    bool wholeMs; /* this kernel has no epoll_pwait2(2) */
} loopyInternalState;

static bool loopyInternalNew(loopyLoop *l) {
    loopyInternalState *state = zcalloc(1, sizeof(*state));

    if (!state) {
        return false;
    }

    /* One more than the descriptors: the ring's own (loopyIoUring.c) */
    state->events = zcalloc(l->setSize + 1, sizeof(*state->events));
    if (!state->events) {
        zfree(state);
        return false;
    }

    state->epollFd = epoll_create1(EPOLL_CLOEXEC);
    if (state->epollFd == -1) {
        zfree(state->events);
        zfree(state);
        return false;
    }

    l->state = state;
#ifdef USE_IOURING
    loopyIoUringBegin(l, state->epollFd);
#endif
    return true;
}

static bool loopyInternalResize(loopyLoop *l, size_t setSize) {
    loopyInternalState *state = l->state;

    state->events =
        zrealloc(state->events, sizeof(*state->events) * (setSize + 1));
    return true;
}

static void loopyInternalFree(loopyLoop *l) {
    if (l && l->state) {
        loopyInternalState *state = l->state;
#ifdef USE_IOURING
        /* Its last callbacks may still take descriptors off the epoll set. */
        loopyIoUringEnd(l);
#endif

        close(state->epollFd);
#if 0
        close(state->timerFd);
#endif
        zfree(state->events);
        zfree(state);
        l->state = NULL; /* Clear state pointer to prevent double-free */
    }
}

static bool loopyInternalAddEvent(loopyLoop *l, int fd, loopyAction mask) {
    loopyInternalState *state = l->state;
    struct epoll_event ee = {0};

    /* If fd was already monitored for some event, we need a MOD
     * operation. Otherwise need ADD operation. */
    int op =
        l->events[fd].mask == LOOPY_ACTION_NONE ? EPOLL_CTL_ADD : EPOLL_CTL_MOD;

    ee.events = 0;
    mask |= l->events[fd].mask; /* Merge old events */
    if (loopyActionIsRead(mask)) {
        ee.events |= EPOLLIN;
    }

    if (loopyActionIsWrite(mask)) {
        ee.events |= EPOLLOUT;
    }

    /* The peer's end of input without asking for its bytes: RDHUP alone
     * stays quiet while bytes arrive unread, and is level-triggered, so a
     * peer already gone is reported by the next epoll_wait */
    if (loopyActionIsPeerClosed(mask)) {
        ee.events |= EPOLLRDHUP;
    }

    ee.data.fd = fd;

    if (epoll_ctl(state->epollFd, op, fd, &ee) == -1) {
        return false;
    }

    return true;
}

static void loopyInternalDelEvent(loopyLoop *l, int fd, loopyAction delmask) {
    loopyInternalState *state = l->state;
    struct epoll_event ee = {0};
    loopyAction mask = l->events[fd].mask & (~delmask);

    ee.events = 0;
    if (loopyActionIsRead(mask)) {
        ee.events |= EPOLLIN;
    }

    if (loopyActionIsWrite(mask)) {
        ee.events |= EPOLLOUT;
    }

    if (loopyActionIsPeerClosed(mask)) {
        ee.events |= EPOLLRDHUP;
    }

    ee.data.fd = fd;

    if (mask != LOOPY_ACTION_NONE) {
        epoll_ctl(state->epollFd, EPOLL_CTL_MOD, fd, &ee);
    } else {
        /* Note, Kernel < 2.6.9 requires a non null event pointer even for
         * EPOLL_CTL_DEL. */
        epoll_ctl(state->epollFd, EPOLL_CTL_DEL, fd, &ee);
    }
}

#ifdef USE_IOURING
/* A forked child shares its parent's epoll set, and in it the ring: whenever
 * the parent has completions the child would not sleep, and for ever once the
 * parent is gone, as long as any process still has the ring open.  It cannot
 * take the ring out, since the parent may go on.  So it gets a set of its own,
 * under the same descriptor, with what the loop is registered for. */
static void loopyInternalOwnSet(loopyLoop *l) {
    loopyInternalState *state = l->state;
    const int own = epoll_create1(EPOLL_CLOEXEC);
    if (own < 0) {
        return;
    }

    if (dup3(own, state->epollFd, O_CLOEXEC) == state->epollFd) {
        for (int fd = 0; fd <= l->maxfd; fd++) {
            const loopyAction mask = l->events[fd].mask;
            if (mask != LOOPY_ACTION_NONE) {
                l->events[fd].mask = LOOPY_ACTION_NONE; /* so it is added */
                loopyInternalAddEvent(l, fd, mask);
                l->events[fd].mask = mask;
            }
        }
    }

    close(own);
}
#endif

/* Wait for events until `us` microseconds have passed; 0 looks and does not
 * wait, and -1 waits for ever.
 *
 * NEVER SHORTER THAN ASKED.  The time is the next timer's: a wait that ends
 * before it finds nothing to do and is asked for again, so one rounded down to
 * 0 ms keeps a processor busy until the timer is due. */
static int epollWaitUs(loopyInternalState *state, int most, int64_t us) {
#ifdef SYS_epoll_pwait2
    if (!state->wholeMs) {
        const epollWait wait = {.seconds = us / 1000000,
                                .nanoseconds = us % 1000000 * 1000};
        const int got =
            (int)syscall(SYS_epoll_pwait2, state->epollFd, state->events, most,
                         us < 0 ? NULL : &wait, NULL, (size_t)0);
        /* An older kernel does not know the call, and a sandbox may refuse
         * one it does not know. */
        if (got >= 0 || (errno != ENOSYS && errno != EPERM)) {
            return got;
        }

        state->wholeMs = true;
    }
#endif

    int64_t ms = us < 0 ? -1 : us / 1000 + (us % 1000 != 0);
    if (ms > INT_MAX) {
        ms = INT_MAX;
    }

    return epoll_wait(state->epollFd, state->events, most, (int)ms);
}

static int loopyInternalPoll(loopyLoop *l, const struct timeval *tvp) {
    loopyInternalState *state = l->state;
    int retval, numevents = 0;

    int64_t timeoutUs =
        tvp ? (int64_t)tvp->tv_sec * 1000000 + tvp->tv_usec : -1;

#ifdef USE_IOURING
    /* Callbacks of finished operations run here, before anything is known to be
     * ready, so they cannot make a readiness out of date. */
    const int most = l->ring ? loopyIoUringTurn(l) : -1;
    if (l->ring && loopyIoUringLetGo(l)) {
        loopyInternalOwnSet(l);
    }

    if (most >= 0 && (timeoutUs < 0 || timeoutUs > (int64_t)most * 1000)) {
        timeoutUs = (int64_t)most * 1000;
    }
#endif

    retval = epollWaitUs(state, l->setSize + 1, timeoutUs);
    if (retval > 0) {
        /* l->fired holds setSize events, while epoll may report setSize + 1:
         * the ring's marker, or a stale entry beside a full set (an fd closed
         * while a dup keeps its file open).  Every interest is level-
         * triggered, so an event skipped here is reported by the next poll. */
        for (int j = 0; j < retval && numevents < l->setSize; j++) {
            loopyAction mask = LOOPY_ACTION_NONE;
            struct epoll_event *e = state->events + j;
            if (e->data.fd == LOOPY_IOURING_MARKER) {
                continue; /* completions: the next poll begins with them */
            }

            if (e->events & EPOLLIN) {
                mask |= LOOPY_ACTION_READ;
            }

            if (e->events & EPOLLOUT) {
                mask |= LOOPY_ACTION_WRITE;
            }

            if (e->events & EPOLLERR) {
                mask |= LOOPY_ACTION_WRITE;
            }

            if (e->events & EPOLLHUP) {
                mask |= LOOPY_ACTION_WRITE;
            }

            /* The peer ended its input: RDHUP (its FIN), HUP (both
             * directions down) or ERR (a reset or a failed connection).
             * loopy.c delivers it only to a peer-closed interest. */
            if (e->events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
                mask |= LOOPY_ACTION_PEER_CLOSED;
            }

            l->fired[numevents].fd = e->data.fd;
            l->fired[numevents].mask = mask;
            numevents++;
        }
    }

    return numevents;
}

static char *loopyInternalName(void) {
    return "epoll";
}

bool loopyUsingIoUring(const loopyLoop *l) {
#ifdef USE_IOURING
    return loopyIoUringIsHere(l);
#else
    (void)l;
    return false;
#endif
}
