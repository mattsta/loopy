/* loopyStream - Unified duplex I/O abstraction for loopy event loop
 *
 * Copyright 2024 Matt Stancliff <matt@genges.com>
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

#include "../deps/datakit/src/datakit.h"
#include "loopyNet.h"
#include "loopyStream.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/un.h>
#include <unistd.h>

/* ====================================================================
 * Internal data structures
 * ==================================================================== */

/* Write request */
typedef struct loopyWriteReq {
    void *data;
    size_t len;
    size_t written;
    loopyStreamWriteCallback *cb;
    void *userData;
    struct loopyWriteReq *next;
    /* FD passing support */
    int fds[LOOPY_STREAM_MAX_FDS];
    int nfds;
    bool fdsSent;
} loopyWriteReq;

struct loopyStream {
    loopyLoop *loop;
    void *userData; /* User data for handle accessors */
    int fd;
    loopyStreamType type;

    /* State flags */
    bool readable;
    bool writable;
    bool reading;
    bool listening;
    bool connected;
    bool connecting;
    bool shutdownPending;
    bool closing;

    /* Read callbacks */
    loopyStreamAllocCallback *allocCb;
    loopyStreamReadCallback *readCb;
    loopyStreamReadFdCallback *readFdCb; /* For FD passing */
    void *readUserData;

    /* Write queue */
    loopyWriteReq *writeHead;
    loopyWriteReq *writeTail;
    size_t writeQueueSize;
    size_t writeQueueCount;
    /* Apply SO_REUSEPORT at bind (opt-in, loopyStreamSetReusePort). */
    bool reusePort;
    /* Cumulative bytes this stream has actually handed to write().
     * Monotonic, never reset.  This is the DELIVERY witness that
     * writeQueueSize cannot be: a depth sampled periodically cannot
     * distinguish a queue that drains and refills between samples from
     * one that has never drained, and under a steady load the two look
     * identical.  A counter that only advances on real progress makes
     * "did anything leave this socket in the last N ms" answerable. */
    uint64_t bytesWritten;

    /* Listen callback */
    loopyStreamConnectionCallback *listenCb;
    void *listenUserData;

    /* Connect callback */
    loopyStreamWriteCallback *connectCb;
    void *connectUserData;

    /* Shutdown callback */
    loopyStreamShutdownCallback *shutdownCb;
    void *shutdownUserData;

    /* Close callback */
    loopyStreamCloseCallback *closeCb;
    void *closeUserData;

    /* Per-stream IO interposition (loopyStreamSetIo).  NULL = raw
     * syscalls, byte-identical historical behavior.  See the header
     * contract; used by TLS to encrypt/decrypt at the syscall
     * boundary while the queue/pump machinery stays plaintext. */
    loopyStreamIoReadFn *ioReadFn;
    loopyStreamIoWriteFn *ioWriteFn;
    loopyStreamIoBufferedFn *ioBufferedFn;
    void *ioUserData;

    /* One-shot writable-interest continuation
     * (loopyStreamSetWritableInterest). */
    loopyStreamWriteCallback *writableInterestCb;
    void *writableInterestUserData;

    /* Error tracking */
    char errorString[128];

    /* ============ DEFERRED CLOSE — the callback re-entrancy rule =======
     *
     * A stream is never
     * closed (and therefore never freed) from inside a callback this
     * loop is delivering ON that stream.  The callback REQUESTS the
     * close; the loop performs it after the callback returns.
     *
     * WHY THIS HAS TO BE A FACILITY AND NOT A CALLER'S DISCIPLINE.
     * Every callback site here keeps touching `stream` after the
     * callback returns — streamWriteCallback re-reads `stream->writeHead`
     * to continue draining, then reads `shutdownPending` and
     * `writableInterestCb`; streamReadCallback re-enters its pump;
     * streamDrainWriteQueue walks to the next request.  A consumer that
     * closes inside its own write-completion callback therefore frees
     * the object the loop is standing on, and the read that follows is
     * a use-after-free with no diagnostic short of ASAN.  Asking every
     * consumer to know that is asking each of them to re-derive an
     * invariant of THIS file.
     *
     * `callbackDepth` is nonzero while a callback is being delivered on
     * this stream (nesting counts, because a callback may legitimately
     * drive another that also delivers here).  A close arriving then is
     * recorded and taken at depth zero. */
    uint32_t callbackDepth;
    bool closeRequested;
    loopyStreamCloseCallback *deferredCloseCb;
    void *deferredCloseUserData;
};

/* ====================================================================
 * Internal helpers
 * ==================================================================== */

/* THE ONE RAW SEND of a stream's bytes: a socket's send passes
 * MSG_NOSIGNAL, so a gone peer answers EPIPE and raises no SIGPIPE
 * (with loopySocketNoSigPipe on every socket the stream creates or
 * accepts); a pipe's is a plain write. */
static ssize_t streamRawWrite(const loopyStream *stream, const void *data,
                              size_t len) {
#ifdef MSG_NOSIGNAL
    if (stream->type == LOOPY_STREAM_TCP) {
        return send(stream->fd, data, len, MSG_NOSIGNAL);
    }
#endif
    return write(stream->fd, data, len);
}

static void streamSetError(loopyStream *stream, const char *field) {
    snprintf(stream->errorString, sizeof(stream->errorString), "%s: %s", field,
             strerror(errno));
}

/* Is this write() errno TERMINAL for the send direction — will the
 * socket never accept another byte — or merely transient?
 *
 * The distinction is load-bearing, and being wrong is expensive in both
 * directions but NOT symmetrically.  Treating a terminal error as
 * transient leaves a stream that accepts frames forever and delivers
 * none, which upstream is indistinguishable from a one-way partition;
 * the owner's liveness probe still catches that, just later.  Treating
 * a TRANSIENT error as terminal kills a working connection outright and
 * hands the problem to a recovery path far less exercised than the
 * steady-state path it just destroyed — a strictly worse trade.
 *
 * So the terminal set is enumerated explicitly and everything else is
 * transient: the failure mode of an incomplete list is delayed
 * detection, not a severed link.
 *
 * Specifically NOT terminal, and each of these really occurs here:
 *   EINTR          — not an error at all, an interrupted syscall.
 *                    Routine under sanitizer builds and profiling
 *                    timers.
 *   ENOBUFS/ENOMEM — kernel socket-buffer exhaustion under load. This
 *                    is backpressure wearing an errno; it clears by
 *                    itself and the connection is perfectly healthy.
 *   EAGAIN/EWOULDBLOCK — handled by the caller before reaching here. */
static bool streamWriteErrnoIsTerminal(int err) {
    switch (err) {
    case EPIPE:      /* peer closed its read side */
    case ECONNRESET: /* peer reset the connection */
    case ECONNABORTED:
    case ENOTCONN: /* never connected, or already torn down */
    case ESHUTDOWN:
    case ETIMEDOUT: /* TCP gave up retransmitting */
    case EHOSTUNREACH:
    case EHOSTDOWN:
    case ENETUNREACH:
    case ENETDOWN:
    case ENETRESET:
    case EBADF: /* fd is gone, or was never a socket */
    case ENOTSOCK:
    case EINVAL:
        return true;
    default:
        return false;
    }
}

static void streamReadCallback(loopyLoop *l, int fd, void *clientData,
                               loopyAction mask);
static void streamWriteCallback(loopyLoop *l, int fd, void *clientData,
                                loopyAction mask);
static void streamListenCallback(loopyLoop *l, int fd, void *clientData,
                                 loopyAction mask);
static void streamConnectCallback(loopyLoop *l, int fd, void *clientData,
                                  loopyAction mask);

/* The stream currently mid-dispatch in THIS thread's read pump.
 * loopyStreamClose clears it when the closing stream is the one being
 * dispatched, which is how the pump's drain loop learns — WITHOUT
 * dereferencing a possibly-freed pointer — that its consumer closed
 * the stream from inside the read callback (Close frees inline, so
 * any post-callback member access would be use-after-free, e.g. a
 * TLS transform that rejects a handshake closes synchronously from
 * the callback).  Thread-local is exact: loopy's contract runs each
 * loop's callbacks and closes on one thread. */
static _Thread_local loopyStream *tlReadPumpStream = NULL;

static bool streamSetNonBlock(int fd) {
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0) {
        return false;
    }
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK) >= 0;
}

static void streamUpdateWriteWatcher(loopyStream *stream) {
    if (stream->writeHead || stream->shutdownPending || stream->connecting ||
        stream->writableInterestCb) {
        loopyRegisterWrite(stream->loop, stream->fd, streamWriteCallback,
                           stream);
    } else {
        loopyUnregisterWrite(stream->loop, stream->fd);
    }
}

/* ============ THE CALLBACK GUARD (see the struct's deferred-close block)
 *
 * Bracket EVERY delivery of a consumer callback that is made on a
 * stream this loop will keep touching afterwards.  Enter marks the
 * stream as being called into; Leave takes any close the callback
 * requested and answers whether the stream is now GONE.
 *
 * A true from Leave means the object has been freed: the caller must
 * return at once and read nothing further from it — including its own
 * loop condition, which is the exact read that produced the
 * use-after-free this facility exists to make impossible. */
static void streamCallbackEnter(loopyStream *stream) {
    stream->callbackDepth++;
}

static bool streamCallbackLeave(loopyStream *stream) {
    if (stream->callbackDepth > 0) {
        stream->callbackDepth--;
    }
    if (stream->callbackDepth > 0 || !stream->closeRequested) {
        return false;
    }
    /* Take the deferred close NOW, at depth zero, on the same thread
     * and the same turn of the loop the request was made on. */
    stream->closeRequested = false;
    loopyStreamCloseCallback *const cb = stream->deferredCloseCb;
    void *const ud = stream->deferredCloseUserData;
    stream->deferredCloseCb = NULL;
    stream->deferredCloseUserData = NULL;
    loopyStreamClose(stream, cb, ud);
    return true;
}

/* Deliver `call_` on `stream_` and RETURN from the enclosing function
 * if the callback closed it.  The enclosing function must be void —
 * every callback site in this file is. */
#define LOOPY_STREAM_DELIVER(stream_, call_)                                   \
    do {                                                                       \
        streamCallbackEnter(stream_);                                          \
        call_;                                                                 \
        if (streamCallbackLeave(stream_)) {                                    \
            return;                                                            \
        }                                                                      \
    } while (0)

static void streamDrainWriteQueue(loopyStream *stream, int status) {
    /* THE WHOLE DRAIN IS ONE CALLBACK SCOPE.  Each failed request's
     * callback may close the stream, and the loop must still free every
     * remaining request and reset the queue fields afterwards — so the
     * depth is held across the entire walk rather than per request, and
     * any close lands once at the end with nothing left to leak.
     *
     * Reached from loopyStreamClose too, where `closing` is already set
     * and a nested close returns early; the guard is harmless there and
     * load-bearing on the write-error path, which has a live stream. */
    streamCallbackEnter(stream);
    loopyWriteReq *req = stream->writeHead;
    while (req) {
        loopyWriteReq *next = req->next;
        if (req->cb) {
            req->cb(stream, status, req->userData);
        }
        zfree(req->data);
        zfree(req);
        req = next;
    }
    stream->writeHead = NULL;
    stream->writeTail = NULL;
    stream->writeQueueSize = 0;
    stream->writeQueueCount = 0;
    (void)streamCallbackLeave(stream);
}

/* ====================================================================
 * Lifecycle
 * ==================================================================== */

static loopyStream *streamNew(loopyLoop *loop, loopyStreamType type) {
    if (!loop) {
        return NULL;
    }

    loopyStream *stream = zcalloc(1, sizeof(*stream));
    if (!stream) {
        return NULL;
    }

    stream->loop = loop;
    stream->fd = -1;
    stream->type = type;
    stream->readable = true;
    stream->writable = true;

    return stream;
}

loopyStream *loopyStreamNewTcp(loopyLoop *loop) {
    loopyStream *stream = streamNew(loop, LOOPY_STREAM_TCP);
    if (!stream) {
        return NULL;
    }

    stream->fd = socket(AF_INET, SOCK_STREAM, 0);
    if (stream->fd < 0) {
        zfree(stream);
        return NULL;
    }

    if (!streamSetNonBlock(stream->fd) || !loopySocketNoSigPipe(stream->fd)) {
        close(stream->fd);
        zfree(stream);
        return NULL;
    }

    return stream;
}

loopyStream *loopyStreamNewPipe(loopyLoop *loop) {
    return streamNew(loop, LOOPY_STREAM_PIPE);
}

loopyStream *loopyStreamFromFd(loopyLoop *loop, int fd, loopyStreamType type) {
    if (fd < 0) {
        return NULL;
    }

    loopyStream *stream = streamNew(loop, type);
    if (!stream) {
        return NULL;
    }

    stream->fd = fd;
    stream->connected = true;

    if (!streamSetNonBlock(fd)) {
        streamSetError(stream, "fcntl");
    }
    /* An accepted or adopted socket raises no SIGPIPE either; a pipe has
     * no socket option and refuses it harmlessly. */
    if (type == LOOPY_STREAM_TCP) {
        (void)loopySocketNoSigPipe(fd);
    }

    return stream;
}

void loopyStreamClose(loopyStream *stream, loopyStreamCloseCallback *cb,
                      void *userData) {
    if (!stream) {
        return;
    }

    if (stream->closing) {
        return;
    }
    /* THE DEFERRAL.  A close requested while this loop is delivering a
     * callback on this stream is RECORDED, not taken: every callback
     * site below keeps reading `stream` after the callback returns, so
     * freeing here would pull the object out from under the loop.  The
     * request is honoured by streamCallbackLeave the moment the last
     * callback on this stream returns — same thread, same turn of the
     * loop, no queue and no latency.
     *
     * The FIRST request wins: a second close arriving in the same
     * window is the same intent, and swapping the callback would tell
     * the wrong consumer that its close completed. */
    if (stream->callbackDepth > 0) {
        if (!stream->closeRequested) {
            stream->closeRequested = true;
            stream->deferredCloseCb = cb;
            stream->deferredCloseUserData = userData;
        }
        return;
    }
    /* Read-pump reentrancy: if this close was issued from inside the
     * pump's dispatch of THIS stream, clear the thread-local token so
     * the pump exits without touching the freed object. */
    if (tlReadPumpStream == stream) {
        tlReadPumpStream = NULL;
    }
    stream->closing = true;
    stream->closeCb = cb;
    stream->closeUserData = userData;

    /* Stop reading */
    if (stream->reading) {
        loopyStreamReadStop(stream);
    }

    /* Unregister from event loop */
    if (stream->fd >= 0) {
        loopyUnregisterReadWrite(stream->loop, stream->fd);
    }

    /* Drain write queue with error */
    streamDrainWriteQueue(stream, -1);

    /* Close fd */
    if (stream->fd >= 0) {
        close(stream->fd);
        stream->fd = -1;
    }

    /* Call close callback */
    if (cb) {
        cb(stream, userData);
    }

    zfree(stream);
}

/* ====================================================================
 * TCP Server Operations
 * ==================================================================== */

bool loopyStreamSetReusePort(loopyStream *stream, bool enable) {
    if (!stream || stream->type != LOOPY_STREAM_TCP) {
        return false;
    }
#ifndef SO_REUSEPORT
    if (enable) {
        errno = ENOTSUP;
        streamSetError(stream, "reuseport");
        return false;
    }
#endif
    stream->reusePort = enable;
    return true;
}

/* Set SO_REUSEPORT on the about-to-be-bound socket when the caller opted
 * in.  A refused option fails the bind rather than silently binding
 * without the sharing semantics the caller asked for. */
static bool streamApplyReusePort(loopyStream *stream) {
#ifdef SO_REUSEPORT
    if (stream->reusePort) {
        int yes = 1;
        if (setsockopt(stream->fd, SOL_SOCKET, SO_REUSEPORT, &yes,
                       sizeof(yes)) < 0) {
            streamSetError(stream, "reuseport");
            return false;
        }
    }
#else
    (void)stream;
#endif
    return true;
}

bool loopyStreamBind(loopyStream *stream, const char *addr, int port) {
    if (!stream || stream->type != LOOPY_STREAM_TCP || stream->fd < 0) {
        return false;
    }

    struct sockaddr_in sa;
    memset(&sa, 0, sizeof(sa));
    sa.sin_family = AF_INET;
    sa.sin_port = htons(port);

    if (!addr || addr[0] == '\0') {
        sa.sin_addr.s_addr = INADDR_ANY;
    } else {
        if (inet_pton(AF_INET, addr, &sa.sin_addr) != 1) {
            streamSetError(stream, "inet_pton");
            return false;
        }
    }

    int yes = 1;
    setsockopt(stream->fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    if (!streamApplyReusePort(stream)) {
        return false;
    }

    if (bind(stream->fd, (struct sockaddr *)&sa, sizeof(sa)) < 0) {
        streamSetError(stream, "bind");
        return false;
    }

    return true;
}

bool loopyStreamBind6(loopyStream *stream, const char *addr, int port,
                      bool ipv6Only) {
    if (!stream || stream->type != LOOPY_STREAM_TCP) {
        return false;
    }

    /* Need to recreate socket as IPv6 */
    if (stream->fd >= 0) {
        close(stream->fd);
    }

    stream->fd = socket(AF_INET6, SOCK_STREAM, 0);
    if (stream->fd < 0) {
        streamSetError(stream, "socket");
        return false;
    }

    if (!streamSetNonBlock(stream->fd) || !loopySocketNoSigPipe(stream->fd)) {
        streamSetError(stream, "fcntl");
        return false;
    }

    int yes = 1;
    setsockopt(stream->fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    if (!streamApplyReusePort(stream)) {
        return false;
    }

    if (ipv6Only) {
        setsockopt(stream->fd, IPPROTO_IPV6, IPV6_V6ONLY, &yes, sizeof(yes));
    }

    struct sockaddr_in6 sa;
    memset(&sa, 0, sizeof(sa));
    sa.sin6_family = AF_INET6;
    sa.sin6_port = htons(port);

    if (!addr || addr[0] == '\0') {
        sa.sin6_addr = in6addr_any;
    } else {
        if (inet_pton(AF_INET6, addr, &sa.sin6_addr) != 1) {
            streamSetError(stream, "inet_pton");
            return false;
        }
    }

    if (bind(stream->fd, (struct sockaddr *)&sa, sizeof(sa)) < 0) {
        streamSetError(stream, "bind");
        return false;
    }

    return true;
}

bool loopyStreamListen(loopyStream *stream, int backlog,
                       loopyStreamConnectionCallback *cb, void *userData) {
    if (!stream || stream->type != LOOPY_STREAM_TCP || stream->fd < 0 || !cb) {
        return false;
    }

    if (listen(stream->fd, backlog) < 0) {
        streamSetError(stream, "listen");
        return false;
    }

    stream->listening = true;
    stream->listenCb = cb;
    stream->listenUserData = userData;

    loopyRegisterRead(stream->loop, stream->fd, streamListenCallback, stream);

    return true;
}

/* io_uring Integration Point: ACCEPT operations
 *
 * Current: Epoll-based level-triggered notifications. When readable, user's
 *          listenCb is invoked, which calls loopyStreamAccept() to actually
 *          accept the connection via accept4() syscall.
 */
/* ONE CALLBACK SCOPE FOR THE WHOLE PASS — see
 * the deferred-close block on the stream
 * struct.  A listen callback that closes the LISTENER frees the object
 * this pass keeps reading. */
static void streamListenCallbackBody(loopyLoop *l, int fd, void *clientData,
                                     loopyAction mask);

static void streamListenCallback(loopyLoop *l, int fd, void *clientData,
                                 loopyAction mask) {
    loopyStream *stream = clientData;
    if (!stream) {
        return;
    }
    streamCallbackEnter(stream);
    streamListenCallbackBody(l, fd, clientData, mask);
    (void)streamCallbackLeave(stream);
}

static void streamListenCallbackBody(loopyLoop *l, int fd, void *clientData,
                                     loopyAction mask) {
    (void)l;
    (void)fd;
    (void)mask;

    loopyStream *stream = clientData;

    if (stream->listenCb) {
        stream->listenCb(stream, 0, stream->listenUserData);
    }
}

loopyStream *loopyStreamAccept(loopyStream *server) {
    if (!server || !server->listening || server->fd < 0) {
        return NULL;
    }

    struct sockaddr_storage addr;
    socklen_t addrLen = sizeof(addr);

    int clientFd = accept(server->fd, (struct sockaddr *)&addr, &addrLen);
    if (clientFd < 0) {
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            streamSetError(server, "accept");
        }
        return NULL;
    }

    loopyStream *client =
        loopyStreamFromFd(server->loop, clientFd, LOOPY_STREAM_TCP);
    if (!client) {
        close(clientFd);
        return NULL;
    }

    return client;
}

/* ====================================================================
 * TCP Client Operations
 * ==================================================================== */

bool loopyStreamConnect(loopyStream *stream, const char *addr, int port,
                        loopyStreamWriteCallback *cb, void *userData) {
    if (!stream || stream->type != LOOPY_STREAM_TCP || stream->fd < 0) {
        return false;
    }

    /* Determine address family */
    struct sockaddr_storage ss;
    socklen_t ssLen;
    memset(&ss, 0, sizeof(ss));

    /* Try IPv4 first */
    struct sockaddr_in *sa4 = (struct sockaddr_in *)&ss;
    if (inet_pton(AF_INET, addr, &sa4->sin_addr) == 1) {
        sa4->sin_family = AF_INET;
        sa4->sin_port = htons(port);
        ssLen = sizeof(*sa4);
    } else {
        /* Try IPv6 */
        struct sockaddr_in6 *sa6 = (struct sockaddr_in6 *)&ss;
        if (inet_pton(AF_INET6, addr, &sa6->sin6_addr) == 1) {
            /* Need IPv6 socket */
            close(stream->fd);
            stream->fd = socket(AF_INET6, SOCK_STREAM, 0);
            if (stream->fd < 0) {
                streamSetError(stream, "socket");
                return false;
            }
            if (!streamSetNonBlock(stream->fd) ||
                !loopySocketNoSigPipe(stream->fd)) {
                streamSetError(stream, "fcntl");
                return false;
            }
            sa6->sin6_family = AF_INET6;
            sa6->sin6_port = htons(port);
            ssLen = sizeof(*sa6);
        } else {
            streamSetError(stream, "inet_pton");
            return false;
        }
    }

    int ret = connect(stream->fd, (struct sockaddr *)&ss, ssLen);
    if (ret < 0 && errno != EINPROGRESS) {
        streamSetError(stream, "connect");
        return false;
    }

    if (ret == 0) {
        /* Connected immediately */
        stream->connected = true;
        if (cb) {
            cb(stream, 0, userData);
        }
    } else {
        /* Connect in progress */
        stream->connecting = true;
        stream->connectCb = cb;
        stream->connectUserData = userData;
        loopyRegisterWrite(stream->loop, stream->fd, streamConnectCallback,
                           stream);
    }

    return true;
}

/* ONE CALLBACK SCOPE FOR THE WHOLE PASS — see
 * the deferred-close block on the stream
 * struct.  The connect callback commonly closes on failure, and the caller
 * reads the stream after it. */
static void streamConnectCallbackBody(loopyLoop *l, int fd, void *clientData,
                                      loopyAction mask);

static void streamConnectCallback(loopyLoop *l, int fd, void *clientData,
                                  loopyAction mask) {
    loopyStream *stream = clientData;
    if (!stream) {
        return;
    }
    streamCallbackEnter(stream);
    streamConnectCallbackBody(l, fd, clientData, mask);
    (void)streamCallbackLeave(stream);
}

static void streamConnectCallbackBody(loopyLoop *l, int fd, void *clientData,
                                      loopyAction mask) {
    (void)l;
    (void)fd;
    (void)mask;

    loopyStream *stream = clientData;

    /* Check if connect succeeded */
    int error = 0;
    socklen_t errLen = sizeof(error);
    if (getsockopt(stream->fd, SOL_SOCKET, SO_ERROR, &error, &errLen) < 0) {
        error = errno;
    }

    stream->connecting = false;

    if (error == 0) {
        stream->connected = true;
        loopyUnregisterWrite(stream->loop, stream->fd);
        streamUpdateWriteWatcher(stream);

        if (stream->connectCb) {
            stream->connectCb(stream, 0, stream->connectUserData);
        }
    } else {
        errno = error;
        streamSetError(stream, "connect");
        loopyUnregisterWrite(stream->loop, stream->fd);

        if (stream->connectCb) {
            stream->connectCb(stream, -1, stream->connectUserData);
        }
    }
}

/* ====================================================================
 * Reading
 * ==================================================================== */

bool loopyStreamReadStart(loopyStream *stream, loopyStreamAllocCallback *alloc,
                          loopyStreamReadCallback *read, void *userData) {
    if (!stream || !alloc || !read) {
        return false;
    }

    if (stream->fd < 0 || !stream->readable) {
        return false;
    }

    stream->allocCb = alloc;
    stream->readCb = read;
    stream->readUserData = userData;
    stream->reading = true;

    loopyRegisterRead(stream->loop, stream->fd, streamReadCallback, stream);

    return true;
}

void loopyStreamReadStop(loopyStream *stream) {
    if (!stream || !stream->reading) {
        return;
    }

    stream->reading = false;
    if (!stream->listening) {
        loopyUnregisterRead(stream->loop, stream->fd);
    }
}

bool loopyStreamIsReading(const loopyStream *stream) {
    return stream ? stream->reading : false;
}

/* io_uring Integration Point: RECV/RECVMSG operations
 *
 * Current: Epoll-based level-triggered reads. When readable:
 *          1. Call allocCb to get buffer
 *          2. Call read() or recvmsg() (for FD passing)
 *          3. Invoke readCb/readFdCb with data
 *          4. Repeat until EAGAIN (epoll continues notifying while readable)
 */
/* ONE CALLBACK SCOPE FOR THE WHOLE PASS — see
 * the deferred-close block on the stream
 * struct.  The read pump re-enters itself and reads the stream after every
 * alloc/read delivery. */
static void streamReadCallbackBody(loopyLoop *l, int fd, void *clientData,
                                   loopyAction mask);

static void streamReadCallback(loopyLoop *l, int fd, void *clientData,
                               loopyAction mask) {
    loopyStream *stream = clientData;
    if (!stream) {
        return;
    }
    streamCallbackEnter(stream);
    streamReadCallbackBody(l, fd, clientData, mask);
    (void)streamCallbackLeave(stream);
}

static void streamReadCallbackBody(loopyLoop *l, int fd, void *clientData,
                                   loopyAction mask) {
    (void)l;
    (void)fd;
    (void)mask;

    loopyStream *stream = clientData;

    /* IO-hook drain loop: with a buffered-surplus probe installed, one
     * kernel readable event must drain BOTH the socket and the
     * transform's internal plaintext, because a transform (TLS) that
     * consumed the whole socket buffer will never receive another
     * readable event for the plaintext it still holds.  Without hooks
     * the loop body runs exactly once (probe is constant-false) —
     * byte-identical historical behavior. */
    loopyStream *const pump_prev = tlReadPumpStream;
    tlReadPumpStream = stream;
    for (;;) {
        if (!stream->reading || !stream->allocCb ||
            (!stream->readCb && !stream->readFdCb)) {
            break;
        }

        void *buf = NULL;
        size_t bufLen = 0;

        stream->allocCb(stream, 65536, &buf, &bufLen, stream->readUserData);

        if (!buf || bufLen == 0) {
            if (stream->readCb) {
                stream->readCb(stream, -1, NULL, stream->readUserData);
            } else {
                stream->readFdCb(stream, -1, NULL, NULL, 0,
                                 stream->readUserData);
            }
            break;
        }

        ssize_t nread;
        int receivedFds[LOOPY_STREAM_MAX_FDS];
        int nfds = 0;

        /* Use recvmsg for FD-capable reads on pipes */
        if (stream->readFdCb && stream->type == LOOPY_STREAM_PIPE) {
            struct iovec iov;
            iov.iov_base = buf;
            iov.iov_len = bufLen;

            /* Control message buffer for SCM_RIGHTS */
            char cmsgbuf[CMSG_SPACE(sizeof(int) * LOOPY_STREAM_MAX_FDS)];

            struct msghdr msg = {0};
            msg.msg_iov = &iov;
            msg.msg_iovlen = 1;
            msg.msg_control = cmsgbuf;
            msg.msg_controllen = sizeof(cmsgbuf);

            nread = recvmsg(stream->fd, &msg, 0);

            if (nread > 0) {
                /* Extract any received file descriptors */
                struct cmsghdr *cmsg;
                for (cmsg = CMSG_FIRSTHDR(&msg); cmsg != NULL;
                     cmsg = CMSG_NXTHDR(&msg, cmsg)) {
                    if (cmsg->cmsg_level == SOL_SOCKET &&
                        cmsg->cmsg_type == SCM_RIGHTS) {
                        int fdCount =
                            (cmsg->cmsg_len - CMSG_LEN(0)) / sizeof(int);
                        if (fdCount > LOOPY_STREAM_MAX_FDS) {
                            fdCount = LOOPY_STREAM_MAX_FDS;
                        }
                        memcpy(receivedFds, CMSG_DATA(cmsg),
                               fdCount * sizeof(int));
                        nfds = fdCount;
                        break;
                    }
                }
            }
        } else if (stream->ioReadFn) {
            /* Interposed read (TLS decrypt etc.) — plaintext into buf. */
            nread = stream->ioReadFn(stream, buf, bufLen, stream->ioUserData);
        } else {
            /* Standard read */
            nread = read(stream->fd, buf, bufLen);
        }

        if (nread > 0) {
            if (stream->readFdCb) {
                stream->readFdCb(stream, nread, buf, receivedFds, nfds,
                                 stream->readUserData);
            } else {
                stream->readCb(stream, nread, buf, stream->readUserData);
            }
        } else if (nread == 0) {
            /* EOF */
            stream->readable = false;
            if (stream->readFdCb) {
                stream->readFdCb(stream, 0, NULL, NULL, 0,
                                 stream->readUserData);
            } else {
                stream->readCb(stream, 0, NULL, stream->readUserData);
            }
        } else {
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                streamSetError(stream, "read");
                if (stream->readFdCb) {
                    stream->readFdCb(stream, -1, NULL, NULL, 0,
                                     stream->readUserData);
                } else {
                    stream->readCb(stream, -1, NULL, stream->readUserData);
                }
            }
        }

        /* CLOSE-FROM-CALLBACK GUARD, checked before ANY further
         * stream access: a consumer that closed the stream from
         * inside its read callback freed it (Close frees inline);
         * the thread-local token cleared by loopyStreamClose is the
         * only signal that involves no dereference. */
        if (tlReadPumpStream != stream) {
            tlReadPumpStream = pump_prev;
            return;
        }
        /* Loop only for a transform holding decrypted surplus after a
         * SUCCESSFUL delivery; every EOF/error/EAGAIN path exits.  The
         * reading/callback re-check at the loop head covers a consumer
         * that stopped reading from inside its own callback. */
        if (nread <= 0 || !stream->ioBufferedFn ||
            !stream->ioBufferedFn(stream, stream->ioUserData)) {
            break;
        }
    }
    tlReadPumpStream = pump_prev;
}

/* ====================================================================
 * Writing
 * ==================================================================== */

bool loopyStreamWrite(loopyStream *stream, const void *data, size_t len,
                      loopyStreamWriteCallback *cb, void *userData) {
    if (!stream || !data || len == 0) {
        return false;
    }

    if (stream->fd < 0 || !stream->writable || stream->closing) {
        return false;
    }

    loopyWriteReq *req = zcalloc(1, sizeof(*req));
    if (!req) {
        return false;
    }

    req->data = zmalloc(len);
    if (!req->data) {
        zfree(req);
        return false;
    }

    memcpy(req->data, data, len);
    req->len = len;
    req->cb = cb;
    req->userData = userData;

    /* Add to queue */
    if (stream->writeTail) {
        stream->writeTail->next = req;
        stream->writeTail = req;
    } else {
        stream->writeHead = stream->writeTail = req;
    }
    stream->writeQueueSize += len;
    stream->writeQueueCount++;

    streamUpdateWriteWatcher(stream);

    return true;
}

ssize_t loopyStreamTryWrite(loopyStream *stream, const void *data, size_t len) {
    if (!stream || !data || len == 0) {
        return -1;
    }

    if (stream->fd < 0 || !stream->writable || !stream->connected) {
        return -1;
    }

    /* Only try-write if queue is empty */
    if (stream->writeHead) {
        errno = EAGAIN;
        return -1;
    }

    ssize_t written = stream->ioWriteFn ? stream->ioWriteFn(stream, data, len,
                                                            stream->ioUserData)
                                        : streamRawWrite(stream, data, len);
    if (written < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
        const int writeErrno = errno;
        streamSetError(stream, "write");
        /* Same terminal-vs-transient split as the queued write path:
         * only an errno the socket cannot come back from latches the
         * send direction closed.  EINTR and ENOBUFS are retryable and
         * must NOT kill a healthy stream. */
        if (streamWriteErrnoIsTerminal(writeErrno)) {
            stream->writable = false;
        }
        errno = writeErrno; /* preserve for the caller */
    } else if (written > 0) {
        stream->bytesWritten += (uint64_t)written;
    }

    return written;
}

size_t loopyStreamGetWriteQueueSize(const loopyStream *stream) {
    return stream ? stream->writeQueueSize : 0;
}

size_t loopyStreamGetWriteQueueCount(const loopyStream *stream) {
    return stream ? stream->writeQueueCount : 0;
}

uint64_t loopyStreamGetBytesWritten(const loopyStream *stream) {
    return stream ? stream->bytesWritten : 0;
}

/* io_uring Integration Point: SEND/SENDMSG operations
 *
 * Current: Epoll-based level-triggered writes. When writable:
 *          1. Process write queue (writeHead)
 *          2. Call write() or sendmsg() (for FD passing)
 *          3. Update req->written, advance queue
 *          4. Invoke write callback when request completes
 *          5. Repeat until queue empty or EAGAIN
 */
/* ONE CALLBACK SCOPE FOR THE WHOLE PASS.
 *
 * The body below delivers consumer callbacks at four points and keeps
 * reading `stream` after every one of them — the drain loop's own
 * condition, the error path's watcher update, the shutdown latch, the
 * writable-interest continuation.  Holding the scope out here means no
 * inner delivery can free the object mid-pass however deeply it nests;
 * the single Leave at the end takes any close that was requested, once,
 * with nothing left standing on it. */
static void streamWriteCallbackBody(loopyLoop *l, int fd, void *clientData,
                                    loopyAction mask);

static void streamWriteCallback(loopyLoop *l, int fd, void *clientData,
                                loopyAction mask) {
    loopyStream *stream = clientData;
    if (!stream) {
        return;
    }
    streamCallbackEnter(stream);
    streamWriteCallbackBody(l, fd, clientData, mask);
    (void)streamCallbackLeave(stream);
}

static void streamWriteCallbackBody(loopyLoop *l, int fd, void *clientData,
                                    loopyAction mask) {
    (void)l;
    (void)fd;
    (void)mask;

    loopyStream *stream = clientData;

    /* Handle connect completion */
    if (stream->connecting) {
        streamConnectCallback(l, fd, clientData, mask);
        return;
    }

    /* Process write queue */
    while (stream->writeHead) {
        loopyWriteReq *req = stream->writeHead;
        const char *ptr = (const char *)req->data + req->written;
        size_t remaining = req->len - req->written;

        ssize_t written;

        /* Use sendmsg if we have FDs to pass and haven't sent them yet */
        if (req->nfds > 0 && !req->fdsSent &&
            stream->type == LOOPY_STREAM_PIPE) {
            struct iovec iov;
            iov.iov_base = (void *)ptr;
            iov.iov_len = remaining;

            /* Prepare control message for SCM_RIGHTS */
            char cmsgbuf[CMSG_SPACE(sizeof(int) * LOOPY_STREAM_MAX_FDS)];
            struct msghdr msg = {0};
            msg.msg_iov = &iov;
            msg.msg_iovlen = 1;
            msg.msg_control = cmsgbuf;
            msg.msg_controllen = CMSG_SPACE(sizeof(int) * req->nfds);

            struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg);
            cmsg->cmsg_level = SOL_SOCKET;
            cmsg->cmsg_type = SCM_RIGHTS;
            cmsg->cmsg_len = CMSG_LEN(sizeof(int) * req->nfds);
            memcpy(CMSG_DATA(cmsg), req->fds, sizeof(int) * req->nfds);

#ifdef MSG_NOSIGNAL
            written = sendmsg(stream->fd, &msg, MSG_NOSIGNAL);
#else
            written = sendmsg(stream->fd, &msg, 0);
#endif
            if (written > 0) {
                req->fdsSent = true; /* FDs sent with first data chunk */
            }
        } else if (stream->ioWriteFn) {
            /* Interposed write (TLS encrypt etc.).  The queue-head
             * resume re-offers the unconsumed tail on retry — the
             * same-buffer discipline the hook contract requires. */
            written =
                stream->ioWriteFn(stream, ptr, remaining, stream->ioUserData);
        } else {
            written = streamRawWrite(stream, ptr, remaining);
        }

        if (written < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return; /* Try again later */
            }
            const int writeErrno = errno;
            streamSetError(stream, "write");

            if (!streamWriteErrnoIsTerminal(writeErrno)) {
                /* TRANSIENT (EINTR, ENOBUFS, ENOMEM, ...).  The socket
                 * is fine; this attempt simply did not happen.  Keep
                 * the queue intact and retry on the next writable
                 * event, exactly as for EAGAIN.
                 *
                 * The queue must NOT be drained here.  Draining it
                 * would destroy frames the peer never received and
                 * report failure for a link that is perfectly healthy
                 * — and those frames may be protocol messages the
                 * peer is waiting on. */
                streamUpdateWriteWatcher(stream);
                return;
            }

            /* A terminal write() error is TERMINAL for the send
             * direction of this fd: EPIPE/ECONNRESET/ETIMEDOUT/
             * ENOTCONN never recover on a socket that already
             * returned them.  Latch it so the condition is
             * OBSERVABLE by the owner instead of being swallowed
             * here.
             *
             * Without this latch the stream stays fully writable in
             * its own bookkeeping, so every later loopyStreamWrite()
             * is accepted, queued, retried, and drained with an error
             * status that a caller passing a NULL completion callback
             * never sees.  The read direction is a separate concern
             * and is deliberately left alone — the fd keeps
             * delivering inbound bytes.  The result is a stream that
             * reads forever and delivers nothing, which to the
             * layer above is indistinguishable from a one-way
             * network partition.
             *
             * Clearing `writable` routes the condition through the
             * guard loopyStreamWrite() already performs, so the very
             * next write returns false and the owner can tear the
             * connection down and redial.  Nothing is freed and no
             * callback fires from here: lifetime stays exactly as it
             * was, only the truth value changes.  loopyStreamShutdown
             * (SHUT_WR on an already-broken sender) and
             * loopyStreamTryWrite are gated on the same flag and
             * likewise correctly begin refusing. */
            stream->writable = false;

            /* Error - drain queue with error status */
            streamDrainWriteQueue(stream, -1);
            streamUpdateWriteWatcher(stream);

            /* A SHUTDOWN WAITING ON THIS QUEUE completes now, and reports
             * the write's failure: the error travels to its callback,
             * never a status 0 for a stream that lost its frames. */
            if (stream->shutdownPending) {
                stream->shutdownPending = false;
                if (stream->shutdownCb) {
                    LOOPY_STREAM_DELIVER(
                        stream, stream->shutdownCb(stream, -1,
                                                   stream->shutdownUserData));
                }
            }
            return;
        }

        req->written += written;
        stream->writeQueueSize -= written;
        /* Cumulative DELIVERY witness — see the field declaration. */
        stream->bytesWritten += (uint64_t)written;

        if (req->written >= req->len) {
            /* Request complete */
            stream->writeHead = req->next;
            if (!stream->writeHead) {
                stream->writeTail = NULL;
            }
            stream->writeQueueCount--;

            if (req->cb) {
                /* The completion callback may close this stream — a
                 * consumer whose last act on a connection is one frame
                 * legitimately writes it and closes.  The loop keeps
                 * reading `stream` after this (the while condition
                 * below, then shutdownPending and writableInterestCb),
                 * so the close is deferred and taken here. */
                streamCallbackEnter(stream);
                req->cb(stream, 0, req->userData);
                const bool gone = streamCallbackLeave(stream);
                zfree(req->data);
                zfree(req);
                if (gone) {
                    return;
                }
                continue;
            }
            zfree(req->data);
            zfree(req);
        }
    }

    /* Handle pending shutdown */
    if (stream->shutdownPending && !stream->writeHead) {
        shutdown(stream->fd, SHUT_WR);
        stream->writable = false;
        stream->shutdownPending = false;

        if (stream->shutdownCb) {
            LOOPY_STREAM_DELIVER(
                stream,
                stream->shutdownCb(stream, 0, stream->shutdownUserData));
        }
    }

    /* One-shot writable-interest continuation: fires AFTER queued
     * data drained (the queue drain loop above returns early only on
     * EAGAIN/error), then clears itself — the consumer re-arms if
     * still blocked.  Cleared BEFORE the call so a callback that
     * re-arms is not immediately wiped. */
    if (!stream->writeHead && stream->writableInterestCb) {
        loopyStreamWriteCallback *wcb = stream->writableInterestCb;
        void *wud = stream->writableInterestUserData;
        stream->writableInterestCb = NULL;
        stream->writableInterestUserData = NULL;
        LOOPY_STREAM_DELIVER(stream, wcb(stream, 0, wud));
    }

    streamUpdateWriteWatcher(stream);
}

/* ====================================================================
 * IO interposition + writable interest (header contract)
 * ==================================================================== */

int loopyStreamSetIo(loopyStream *stream, loopyStreamIoReadFn *readFn,
                     loopyStreamIoWriteFn *writeFn,
                     loopyStreamIoBufferedFn *bufferedFn, void *ioUserData) {
    if (!stream) {
        return -1;
    }
    /* Install both or neither: a half-interposed stream would mix
     * plaintext and transformed bytes on one socket. */
    if ((readFn == NULL) != (writeFn == NULL)) {
        return -1;
    }
    stream->ioReadFn = readFn;
    stream->ioWriteFn = writeFn;
    stream->ioBufferedFn = bufferedFn;
    stream->ioUserData = ioUserData;
    return 0;
}

int loopyStreamSetWritableInterest(loopyStream *stream,
                                   loopyStreamWriteCallback *cb,
                                   void *userData) {
    if (!stream || stream->fd < 0 || stream->closing) {
        return -1;
    }
    stream->writableInterestCb = cb;
    stream->writableInterestUserData = cb ? userData : NULL;
    streamUpdateWriteWatcher(stream);
    return 0;
}

/* ====================================================================
 * Shutdown
 * ==================================================================== */

bool loopyStreamShutdown(loopyStream *stream, loopyStreamShutdownCallback *cb,
                         void *userData) {
    if (!stream || stream->fd < 0 || !stream->writable) {
        return false;
    }

    stream->shutdownCb = cb;
    stream->shutdownUserData = userData;

    if (stream->writeHead) {
        /* Wait for writes to complete */
        stream->shutdownPending = true;
        return true;
    }

    /* Shutdown immediately */
    if (shutdown(stream->fd, SHUT_WR) < 0) {
        streamSetError(stream, "shutdown");
        return false;
    }

    stream->writable = false;

    if (cb) {
        cb(stream, 0, userData);
    }

    return true;
}

/* ====================================================================
 * Properties
 * ==================================================================== */

bool loopyStreamIsReadable(const loopyStream *stream) {
    return stream ? stream->readable : false;
}

bool loopyStreamIsWritable(const loopyStream *stream) {
    return stream ? stream->writable : false;
}

loopyStreamType loopyStreamGetType(const loopyStream *stream) {
    return stream ? stream->type : LOOPY_STREAM_UNKNOWN;
}

int loopyStreamGetFd(const loopyStream *stream) {
    return stream ? stream->fd : -1;
}

loopyLoop *loopyStreamGetLoop(const loopyStream *stream) {
    return stream ? stream->loop : NULL;
}

bool loopyStreamGetSockName(loopyStream *stream, char *addr, size_t addrLen,
                            int *port) {
    if (!stream || stream->fd < 0) {
        return false;
    }

    struct sockaddr_storage ss;
    socklen_t ssLen = sizeof(ss);

    if (getsockname(stream->fd, (struct sockaddr *)&ss, &ssLen) < 0) {
        streamSetError(stream, "getsockname");
        return false;
    }

    if (ss.ss_family == AF_INET) {
        struct sockaddr_in *sa = (struct sockaddr_in *)&ss;
        if (addr && addrLen > 0) {
            inet_ntop(AF_INET, &sa->sin_addr, addr, addrLen);
        }
        if (port) {
            *port = ntohs(sa->sin_port);
        }
    } else if (ss.ss_family == AF_INET6) {
        struct sockaddr_in6 *sa = (struct sockaddr_in6 *)&ss;
        if (addr && addrLen > 0) {
            inet_ntop(AF_INET6, &sa->sin6_addr, addr, addrLen);
        }
        if (port) {
            *port = ntohs(sa->sin6_port);
        }
    } else {
        return false;
    }

    return true;
}

bool loopyStreamGetPeerName(loopyStream *stream, char *addr, size_t addrLen,
                            int *port) {
    if (!stream || stream->fd < 0) {
        return false;
    }

    struct sockaddr_storage ss;
    socklen_t ssLen = sizeof(ss);

    if (getpeername(stream->fd, (struct sockaddr *)&ss, &ssLen) < 0) {
        streamSetError(stream, "getpeername");
        return false;
    }

    if (ss.ss_family == AF_INET) {
        struct sockaddr_in *sa = (struct sockaddr_in *)&ss;
        if (addr && addrLen > 0) {
            inet_ntop(AF_INET, &sa->sin_addr, addr, addrLen);
        }
        if (port) {
            *port = ntohs(sa->sin_port);
        }
    } else if (ss.ss_family == AF_INET6) {
        struct sockaddr_in6 *sa = (struct sockaddr_in6 *)&ss;
        if (addr && addrLen > 0) {
            inet_ntop(AF_INET6, &sa->sin6_addr, addr, addrLen);
        }
        if (port) {
            *port = ntohs(sa->sin6_port);
        }
    } else {
        return false;
    }

    return true;
}

const char *loopyStreamGetError(const loopyStream *stream) {
    return stream ? stream->errorString : "";
}

/* ====================================================================
 * File Descriptor Passing (IPC)
 * ==================================================================== */

bool loopyStreamCanPassFd(const loopyStream *stream) {
    return stream && stream->type == LOOPY_STREAM_PIPE && stream->fd >= 0;
}

bool loopyStreamReadStartWithFd(loopyStream *stream,
                                loopyStreamAllocCallback *alloc,
                                loopyStreamReadFdCallback *read,
                                void *userData) {
    if (!stream || !alloc || !read) {
        return false;
    }

    /* FD passing only works on Unix domain sockets (pipes) */
    if (stream->type != LOOPY_STREAM_PIPE) {
        return false;
    }

    if (stream->fd < 0 || !stream->readable || stream->reading) {
        return false;
    }

    stream->allocCb = alloc;
    stream->readCb = NULL;
    stream->readFdCb = read;
    stream->readUserData = userData;

    if (!loopyRegisterRead(stream->loop, stream->fd, streamReadCallback,
                           stream)) {
        return false;
    }

    stream->reading = true;
    return true;
}

bool loopyStreamWriteWithFd(loopyStream *stream, const void *data, size_t len,
                            const int *fds, int nfds,
                            loopyStreamWriteCallback *cb, void *userData) {
    if (!stream || !data || len == 0 || !fds || nfds <= 0) {
        return false;
    }

    /* FD passing only works on Unix domain sockets (pipes) */
    if (stream->type != LOOPY_STREAM_PIPE) {
        return false;
    }

    if (nfds > LOOPY_STREAM_MAX_FDS) {
        return false;
    }

    if (stream->fd < 0 || !stream->writable || stream->closing) {
        return false;
    }

    loopyWriteReq *req = zcalloc(1, sizeof(*req));
    if (!req) {
        return false;
    }

    req->data = zmalloc(len);
    if (!req->data) {
        zfree(req);
        return false;
    }

    memcpy(req->data, data, len);
    req->len = len;
    req->cb = cb;
    req->userData = userData;

    /* Copy file descriptors to pass */
    memcpy(req->fds, fds, sizeof(int) * nfds);
    req->nfds = nfds;
    req->fdsSent = false;

    /* Add to queue */
    if (stream->writeTail) {
        stream->writeTail->next = req;
        stream->writeTail = req;
    } else {
        stream->writeHead = stream->writeTail = req;
    }
    stream->writeQueueSize += len;
    stream->writeQueueCount++;

    streamUpdateWriteWatcher(stream);

    return true;
}

/* ====================================================================
 * Handle Accessors
 * ==================================================================== */

void *loopyStreamGetData(const loopyStream *stream) {
    return stream ? stream->userData : NULL;
}

void loopyStreamSetData(loopyStream *stream, void *data) {
    if (stream) {
        stream->userData = data;
    }
}

/* ============ SELF-TEST: the deferred-close facility =====================
 *
 * Pins the deferred-close rule directly, at the
 * seam the loop uses: Enter, deliver, Leave.  Driving a real socket
 * through loopyMain would test the same three calls with a scheduler in
 * front of them and could not observe the ordering any more precisely —
 * what has to be true is that the close a callback requests does not
 * take effect until that callback has returned, and that it then takes
 * effect exactly once.
 *
 * The ordering is observed through the CLOSE CALLBACK, which is the
 * only event that can distinguish the two behaviours: under the bug it
 * fires INSIDE the consumer callback (and the object is freed under the
 * loop); under the facility it fires after Leave. */
typedef struct loopyStreamDeferredCloseProbe {
    int steps;
    int closed_at_step;
    int returned_at_step;
    bool closed;
} loopyStreamDeferredCloseProbe;

static void loopyStreamDeferredCloseProbeCb(loopyStream *stream,
                                            void *userData) {
    (void)stream;
    loopyStreamDeferredCloseProbe *p = userData;
    p->closed = true;
    p->closed_at_step = ++p->steps;
}

/* THE SHUTDOWN STATUS SELF-TEST.  A shutdown requested while a write is
 * queued waits for the queue; when the write fails on a gone peer, the
 * shutdown's callback runs once and reports the failure, never 0.  The
 * signal a write to a gone peer may raise is the no-signal test's; this test
 * ignores SIGPIPE for its own duration so it checks the status alone. */
typedef struct loopyStreamShutdownProbe {
    int calls;
    int status;
} loopyStreamShutdownProbe;

static void loopyStreamShutdownProbeCb(loopyStream *stream, int status,
                                       void *userData) {
    (void)stream;
    loopyStreamShutdownProbe *p = userData;
    p->calls++;
    p->status = status;
}

int loopyStreamShutdownCarriesTheWriteErrorSelfTest(void) {
    int sv[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0) {
        return 1;
    }
    struct sigaction ignore = {.sa_handler = SIG_IGN};
    struct sigaction saved;
    sigemptyset(&ignore.sa_mask);
    sigaction(SIGPIPE, &ignore, &saved);
    loopyLoop *loop = loopyNew(64);
    loopyStream *s =
        loop ? loopyStreamFromFd(loop, sv[0], LOOPY_STREAM_TCP) : NULL;
    int fails = 0;
    loopyStreamShutdownProbe p = {.status = 0};
    if (!s) {
        fails++;
        close(sv[0]);
    } else {
        close(sv[1]);
        sv[1] = -1;
        static const char frame[] = "x";
        if (!loopyStreamWrite(s, frame, sizeof(frame), NULL, NULL) ||
            !loopyStreamShutdown(s, loopyStreamShutdownProbeCb, &p)) {
            fails++;
        } else {
            /* THE WRITE TURN, as the loop runs it for a writable fd. */
            streamWriteCallback(loop, s->fd, s, LOOPY_ACTION_WRITE);
            if (p.calls != 1) {
                fails++; /* the shutdown never completed, or twice */
            }
            if (p.status == 0) {
                fails++; /* the failed write reported as a clean shutdown */
            }
        }
        loopyStreamClose(s, NULL, NULL);
    }
    fprintf(stderr,
            "loopyStreamShutdownCarriesTheWriteErrorSelfTest: %s (calls %d, "
            "status %d)\n",
            fails == 0 ? "PASS" : "FAIL", p.calls, p.status);
    if (sv[1] >= 0) {
        close(sv[1]);
    }
    loopyDelete(loop);
    sigaction(SIGPIPE, &saved, NULL);
    return fails;
}

/* THE NO-SIGNAL SELF-TEST.  A stream's write to a gone peer answers the
 * error and raises no SIGPIPE: the test runs with SIGPIPE at its default
 * disposition, so a raised signal ends the process, which is the failure. */
int loopyStreamNoSignalOnAGonePeerSelfTest(void) {
    int sv[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0) {
        return 1;
    }
    struct sigaction deflt = {.sa_handler = SIG_DFL};
    struct sigaction saved;
    sigemptyset(&deflt.sa_mask);
    sigaction(SIGPIPE, &deflt, &saved);
    loopyLoop *loop = loopyNew(64);
    loopyStream *s =
        loop ? loopyStreamFromFd(loop, sv[0], LOOPY_STREAM_TCP) : NULL;
    int fails = 0;
    ssize_t direct = 0;
    int directErrno = 0;
    if (!s) {
        fails++;
        close(sv[0]);
    } else {
        close(sv[1]);
        sv[1] = -1;
        static const char frame[] = "x";
        direct = loopyStreamTryWrite(s, frame, sizeof(frame));
        directErrno = errno;
        if (direct != -1 || directErrno != EPIPE) {
            fails++; /* the gone peer's write did not answer EPIPE */
        }
        loopyStreamClose(s, NULL, NULL);
    }
    fprintf(stderr,
            "loopyStreamNoSignalOnAGonePeerSelfTest: %s (answer %zd, errno "
            "%d)\n",
            fails == 0 ? "PASS" : "FAIL", direct, directErrno);
    if (sv[1] >= 0) {
        close(sv[1]);
    }
    loopyDelete(loop);
    sigaction(SIGPIPE, &saved, NULL);
    return fails;
}

int loopyStreamDeferredCloseSelfTest(void) {
    int fails = 0;
    int sv[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0) {
        return 1;
    }
    loopyLoop *loop = loopyNew(64);
    if (!loop) {
        close(sv[0]);
        close(sv[1]);
        return 1;
    }
    loopyStream *s = loopyStreamFromFd(loop, sv[0], LOOPY_STREAM_TCP);
    if (!s) {
        close(sv[0]);
        close(sv[1]);
        loopyDelete(loop);
        return 1;
    }

    loopyStreamDeferredCloseProbe p = {0};

    /* THE CALLBACK SCOPE, exactly as every loop callback site holds it. */
    streamCallbackEnter(s);
    /* A consumer closing from inside its own callback. */
    loopyStreamClose(s, loopyStreamDeferredCloseProbeCb, &p);
    /* THE PROPERTY: the close has NOT happened yet.  Reading `s` here
     * is the read that used to be a use-after-free — under the bug the
     * line above freed it. */
    if (p.closed) {
        fails++; /* closed inside the callback — the defect */
    }
    if (!s->closeRequested) {
        fails++; /* the request was not recorded at all */
    }
    if (s->closing) {
        fails++; /* the close ran despite the depth */
    }
    p.returned_at_step = ++p.steps;
    const bool gone = streamCallbackLeave(s);

    /* THE COMPLETION: the close happened at Leave, exactly once, and
     * strictly after the callback returned. */
    if (!gone) {
        fails++;
    }
    if (!p.closed) {
        fails++;
    }
    if (p.closed_at_step <= p.returned_at_step) {
        fails++; /* ordering inverted */
    }

    /* A second Leave on a freed stream is never made by the loop (the
     * true return is its instruction to stop), so nothing further is
     * exercised here.  The peer fd is ours to close. */
    close(sv[1]);
    loopyDelete(loop);
    return fails;
}
