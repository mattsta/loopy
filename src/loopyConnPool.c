/* loopyConnPool - Connection Pooling Implementation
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

#include "loopy.h"
#include "loopyConnPool.h"
#include "loopyTimer.h"

#include <errno.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "../deps/datakit/src/datakit.h"
#include "../deps/datakit/src/timeUtil.h"

/* ====================================================================
 * Internal Structures
 * ==================================================================== */

/**
 * Pending async acquisition request.
 */
typedef struct WaitRequest {
    loopyConnPoolAcquireAsyncCallback *cb;
    void *userData;
    uint64_t deadlineUs; /* Monotonic; 0: it waits without a limit */
    struct WaitRequest *next;
} WaitRequest;

/**
 * Pool connection internal structure.
 */
struct loopyConnPoolConn {
    void *userConn;                 /* User connection from create callback */
    loopyConnPool *pool;            /* Parent pool */
    uint64_t createTime;            /* Creation timestamp (microseconds) */
    uint64_t lastUseTime;           /* Last use timestamp (microseconds) */
    bool inUse;                     /* Is connection currently in use? */
    struct loopyConnPoolConn *next; /* Next in idle list */
};

/**
 * Pool internal structure.
 */
struct loopyConnPool {
    loopyLoop *loop;
    loopyConnPoolConfig config;

    /* Lifecycle callbacks */
    loopyConnPoolCreateCallback *createCb;
    loopyConnPoolFreeCallback *destroyCb;
    loopyConnPoolValidateCallback *validateCb;
    loopyConnPoolAcquireCallback *acquireCb;
    loopyConnPoolReleaseCallback *releaseCb;
    void *userData;

    /* Connection tracking */
    loopyConnPoolConn *idleConns; /* Linked list of idle connections */
    uint32_t totalConns;          /* Total connections (idle + active) */
    uint32_t idleCount;           /* Number of idle connections */
    uint32_t activeCount;         /* Number of active connections */

    /* Wait queue for async acquisition.  All wait equally long, so the head is
     * the first to run out of time, and one timer for it is enough. */
    WaitRequest *waitQueueHead;
    WaitRequest *waitQueueTail;
    loopyTimer *waitTimer;
    bool serving; /* serveWaiters() is running, maybe further up the stack */

    /* Timers for maintenance */
    loopyTimer *healthCheckTimer;
    loopyTimer *idleCleanupTimer;

    /* Statistics */
    uint64_t totalAcquires;
    uint64_t totalReleases;
    uint64_t totalCreates;
    uint64_t totalDestroys;
    uint64_t totalTimeouts;
    uint64_t totalValidationFailures;

    /* State.  A freed pool lives on until its last connection is back and no
     * call into it, of which a callback may have freed it, is running. */
    bool destroyed;
    uint32_t inside;
};

/* Thread-local error storage */
static __thread char lastError[256] = {0};

/* ====================================================================
 * Error Handling
 * ==================================================================== */

static void setError(const char *msg) {
    strncpy(lastError, msg, sizeof(lastError) - 1);
    lastError[sizeof(lastError) - 1] = '\0';
}

const char *loopyConnPoolGetError(void) {
    return lastError[0] ? lastError : NULL;
}

/* ====================================================================
 * Time Utilities
 * ==================================================================== */

static uint64_t getMicroSeconds(void) {
    return timeUtilMonotonicUs();
}

/* ====================================================================
 * Configuration
 * ==================================================================== */

loopyConnPoolConfig loopyConnPoolConfigDefault(void) {
    loopyConnPoolConfig cfg;
    cfg.minIdle = 0;
    cfg.maxTotal = 10;
    cfg.idleTimeoutUs = 30000000;         /* 30 seconds */
    cfg.maxLifetimeUs = 3600000000;       /* 1 hour */
    cfg.healthCheckIntervalUs = 60000000; /* 60 seconds */
    cfg.acquireTimeoutUs = 5000000;       /* 5 seconds */
    return cfg;
}

/* ====================================================================
 * Connection Management
 * ==================================================================== */

static loopyConnPoolConn *createConnection(loopyConnPool *pool) {
    if (pool->totalConns >= pool->config.maxTotal) {
        setError("Pool at maximum capacity");
        return NULL;
    }

    /* Call user creation callback */
    void *userConn = pool->createCb(pool->userData);
    if (!userConn) {
        setError("Connection creation callback failed");
        return NULL;
    }

    /* Allocate pool connection wrapper */
    loopyConnPoolConn *conn = zcalloc(1, sizeof(loopyConnPoolConn));
    if (!conn) {
        setError("Memory allocation failed");
        pool->destroyCb(userConn, pool->userData);
        return NULL;
    }

    uint64_t now = getMicroSeconds();
    conn->userConn = userConn;
    conn->pool = pool;
    conn->createTime = now;
    conn->lastUseTime = now;
    conn->inUse = false;
    conn->next = NULL;

    pool->totalConns++;
    pool->totalCreates++;

    lastError[0] = '\0';
    return conn;
}

static void destroyConnection(loopyConnPool *pool, loopyConnPoolConn *conn) {
    if (!conn) {
        return;
    }

    /* Call user destruction callback */
    if (conn->userConn && pool->destroyCb) {
        pool->destroyCb(conn->userConn, pool->userData);
    }

    pool->totalConns--;
    pool->totalDestroys++;

    zfree(conn);
}

static bool validateConnection(loopyConnPool *pool, loopyConnPoolConn *conn) {
    if (!conn || !conn->userConn) {
        return false;
    }

    /* If no validation callback, assume healthy */
    if (!pool->validateCb) {
        return true;
    }

    return pool->validateCb(conn->userConn, pool->userData);
}

static bool isConnectionExpired(loopyConnPool *pool, loopyConnPoolConn *conn) {
    if (pool->config.maxLifetimeUs == 0) {
        return false;
    }

    uint64_t now = getMicroSeconds();
    uint64_t age = now - conn->createTime;
    return age >= pool->config.maxLifetimeUs;
}

static bool isConnectionIdleTooLong(loopyConnPool *pool,
                                    loopyConnPoolConn *conn) {
    if (pool->config.idleTimeoutUs == 0) {
        return false;
    }

    uint64_t now = getMicroSeconds();
    uint64_t idleTime = now - conn->lastUseTime;
    return idleTime >= pool->config.idleTimeoutUs;
}

/* ====================================================================
 * Idle Connection List Management
 * ==================================================================== */

static void addToIdleList(loopyConnPool *pool, loopyConnPoolConn *conn) {
    conn->next = pool->idleConns;
    pool->idleConns = conn;
    pool->idleCount++;
}

static loopyConnPoolConn *removeFromIdleList(loopyConnPool *pool) {
    if (!pool->idleConns) {
        return NULL;
    }

    loopyConnPoolConn *conn = pool->idleConns;
    pool->idleConns = conn->next;
    conn->next = NULL;
    pool->idleCount--;

    return conn;
}

/* ====================================================================
 * Wait Queue Management
 * ==================================================================== */

static WaitRequest *enqueueWaitRequest(loopyConnPool *pool,
                                       loopyConnPoolAcquireAsyncCallback *cb,
                                       void *userData) {
    WaitRequest *req = zcalloc(1, sizeof(WaitRequest));
    if (!req) {
        return NULL;
    }

    req->cb = cb;
    req->userData = userData;
    if (pool->config.acquireTimeoutUs) {
        req->deadlineUs = getMicroSeconds() + pool->config.acquireTimeoutUs;
    }

    if (!pool->waitQueueHead) {
        pool->waitQueueHead = req;
        pool->waitQueueTail = req;
    } else {
        pool->waitQueueTail->next = req;
        pool->waitQueueTail = req;
    }

    return req;
}

static WaitRequest *dequeueWaitRequest(loopyConnPool *pool) {
    if (!pool->waitQueueHead) {
        return NULL;
    }

    WaitRequest *req = pool->waitQueueHead;
    pool->waitQueueHead = req->next;

    if (!pool->waitQueueHead) {
        pool->waitQueueTail = NULL;
    }

    return req;
}

/* A request that waited is answered once: it is off the queue, and gone before
 * its callback, which may do anything with the pool. */
static void answerWaiter(WaitRequest *req, loopyConnPoolConn *conn) {
    loopyConnPoolAcquireAsyncCallback *cb = req->cb;
    void *userData = req->userData;
    zfree(req);
    cb(conn, userData);
}

/* The end of every call that ran a callback.  The callback may have freed the
 * pool: then the last one out takes it down. */
static void leavePool(loopyConnPool *pool) {
    if (--pool->inside == 0 && pool->destroyed && pool->activeCount == 0) {
        zfree(pool);
    }
}

/* ====================================================================
 * Acquisition
 * ==================================================================== */

static bool hasRoom(const loopyConnPool *pool) {
    return pool->idleConns || pool->totalConns < pool->config.maxTotal;
}

/* A connection fit for use, idle or new, marked as in use; NULL if there is
 * none and none can be made. */
static loopyConnPoolConn *acquireConnection(loopyConnPool *pool) {
    loopyConnPoolConn *conn = NULL;

    /* Try to get idle connection */
    while (!conn && pool->idleConns) {
        conn = removeFromIdleList(pool);
        const bool valid = validateConnection(pool, conn);
        pool->totalValidationFailures += !valid;
        if (!valid || isConnectionExpired(pool, conn)) {
            destroyConnection(pool, conn);
            conn = NULL;
        }
    }

    /* If no idle connection, create a new one */
    if (!conn) {
        conn = createConnection(pool);
        if (!conn) {
            return NULL;
        }
    }

    pool->activeCount++;
    pool->totalAcquires++;
    conn->lastUseTime = getMicroSeconds();
    conn->inUse = true;

    /* Call acquire callback */
    if (pool->acquireCb && conn->userConn) {
        pool->acquireCb(conn->userConn, pool->userData);
    }

    lastError[0] = '\0';
    return conn;
}

/* Give the waiting requests connections, oldest first, as long as there is
 * room.  One for whom none could be made is told so.  A callback may release,
 * acquire or free: what it changes is for the loop already running here, so
 * requests that release at once do not pile up on the stack. */
static void serveWaiters(loopyConnPool *pool) {
    if (pool->serving) {
        return;
    }

    pool->serving = true;
    while (!pool->destroyed && pool->waitQueueHead && hasRoom(pool)) {
        WaitRequest *req = dequeueWaitRequest(pool);
        answerWaiter(req, acquireConnection(pool));
    }
    pool->serving = false;
}

static void waitTimeoutCallback(loopyLoop *l, loopyTimer *timer,
                                void *userData);

/* Have the oldest request's time looked at when it is over.  True if a timer
 * stands for it or none is needed. */
static bool armWaitTimer(loopyConnPool *pool) {
    const WaitRequest *head = pool->waitQueueHead;
    if (pool->waitTimer || !head || !head->deadlineUs) {
        return true;
    }

    const uint64_t now = getMicroSeconds();
    pool->waitTimer = loopyTimerOneShot(
        pool->loop, head->deadlineUs > now ? head->deadlineUs - now : 1,
        waitTimeoutCallback, pool);
    return pool->waitTimer != NULL;
}

/* The oldest request was served meanwhile, or its time is over.  One off the
 * queue is not looked at again, so no request is answered twice. */
static void waitTimeoutCallback(loopyLoop *l, loopyTimer *timer,
                                void *userData) {
    (void)l;
    (void)timer;

    loopyConnPool *pool = (loopyConnPool *)userData;
    pool->inside++;
    pool->waitTimer = NULL; /* it fires once, and frees itself */

    const uint64_t now = getMicroSeconds();
    while (pool->waitQueueHead && pool->waitQueueHead->deadlineUs <= now) {
        pool->totalTimeouts++;
        setError("Timed out waiting for a connection");
        answerWaiter(dequeueWaitRequest(pool), NULL);
    }

    if (!pool->destroyed) {
        (void)armWaitTimer(pool);
    }
    leavePool(pool);
}

/* ====================================================================
 * Maintenance Callbacks
 * ==================================================================== */

static void healthCheckCallback(loopyLoop *l, loopyTimer *timer,
                                void *userData) {
    (void)l;
    (void)timer;

    loopyConnPool *pool = (loopyConnPool *)userData;
    loopyConnPoolHealthCheck(pool);
}

static void idleCleanupCallback(loopyLoop *l, loopyTimer *timer,
                                void *userData) {
    (void)l;
    (void)timer;

    loopyConnPool *pool = (loopyConnPool *)userData;
    loopyConnPoolCleanupIdle(pool);
}

/* ====================================================================
 * Pool Creation and Destruction
 * ==================================================================== */

loopyConnPool *loopyConnPoolNew(loopyLoop *loop,
                                const loopyConnPoolConfig *config,
                                loopyConnPoolCreateCallback *createCb,
                                loopyConnPoolFreeCallback *destroyCb,
                                loopyConnPoolValidateCallback *validateCb,
                                void *userData) {
    if (!loop) {
        setError("NULL event loop");
        return NULL;
    }

    if (!config) {
        setError("NULL configuration");
        return NULL;
    }

    if (!createCb || !destroyCb) {
        setError("NULL required callback");
        return NULL;
    }

    /* Allocate pool structure */
    loopyConnPool *pool = zcalloc(1, sizeof(loopyConnPool));
    if (!pool) {
        setError("Memory allocation failed");
        return NULL;
    }

    /* Initialize pool */
    pool->loop = loop;
    pool->config = *config;
    pool->createCb = createCb;
    pool->destroyCb = destroyCb;
    pool->validateCb = validateCb;
    pool->acquireCb = NULL;
    pool->releaseCb = NULL;
    pool->userData = userData;
    pool->idleConns = NULL;
    pool->totalConns = 0;
    pool->idleCount = 0;
    pool->activeCount = 0;
    pool->waitQueueHead = NULL;
    pool->waitQueueTail = NULL;
    pool->healthCheckTimer = NULL;
    pool->idleCleanupTimer = NULL;
    pool->destroyed = false;

    /* Create periodic health check timer if configured */
    if (config->healthCheckIntervalUs > 0) {
        pool->healthCheckTimer = loopyTimerPeriodic(
            loop, config->healthCheckIntervalUs, healthCheckCallback, pool);
        if (!pool->healthCheckTimer) {
            zfree(pool);
            setError("Failed to create health check timer");
            return NULL;
        }
    }

    /* Create periodic idle cleanup timer */
    if (config->idleTimeoutUs > 0) {
        /* Run cleanup every half of idle timeout */
        uint64_t cleanupInterval = config->idleTimeoutUs / 2;
        if (cleanupInterval < 1000000) {
            cleanupInterval = 1000000; /* Min 1 second */
        }

        pool->idleCleanupTimer = loopyTimerPeriodic(loop, cleanupInterval,
                                                    idleCleanupCallback, pool);
        if (!pool->idleCleanupTimer) {
            if (pool->healthCheckTimer) {
                loopyTimerCancel(pool->healthCheckTimer);
            }
            zfree(pool);
            setError("Failed to create idle cleanup timer");
            return NULL;
        }
    }

    /* Prewarm pool with minIdle connections */
    if (config->minIdle > 0) {
        uint32_t created = loopyConnPoolPrewarm(pool, config->minIdle);
        if (created < config->minIdle) {
            /* Failed to create minimum connections - destroy pool */
            loopyConnPoolFree(pool);
            setError("Failed to create minimum idle connections");
            return NULL;
        }
    }

    lastError[0] = '\0';
    return pool;
}

void loopyConnPoolFree(loopyConnPool *pool) {
    if (!pool) {
        return;
    }

    pool->destroyed = true;
    pool->inside++;

    /* Cancel timers: the loop may go right after this returns */
    loopyTimerCancel(pool->healthCheckTimer);
    pool->healthCheckTimer = NULL;
    loopyTimerCancel(pool->idleCleanupTimer);
    pool->idleCleanupTimer = NULL;
    loopyTimerCancel(pool->waitTimer);
    pool->waitTimer = NULL;

    /* Destroy all idle connections */
    while (pool->idleConns) {
        destroyConnection(pool, removeFromIdleList(pool));
    }

    /* Clean up wait queue */
    while (pool->waitQueueHead) {
        answerWaiter(dequeueWaitRequest(pool), NULL);
    }

    /* Active connections are destroyed when released, and the last one takes
     * the pool with it. */
    leavePool(pool);
}

void loopyConnPoolSetAcquireCallback(loopyConnPool *pool,
                                     loopyConnPoolAcquireCallback *acquireCb) {
    if (pool) {
        pool->acquireCb = acquireCb;
    }
}

void loopyConnPoolSetReleaseCallback(loopyConnPool *pool,
                                     loopyConnPoolReleaseCallback *releaseCb) {
    if (pool) {
        pool->releaseCb = releaseCb;
    }
}

/* ====================================================================
 * Connection Acquisition and Release
 * ==================================================================== */

loopyConnPoolConn *loopyConnPoolAcquire(loopyConnPool *pool) {
    if (!pool || pool->destroyed) {
        setError("Invalid or destroyed pool");
        return NULL;
    }

    pool->inside++;
    loopyConnPoolConn *conn = acquireConnection(pool);
    if (!conn) {
        pool->totalTimeouts++;
    }

    leavePool(pool);
    return conn;
}

bool loopyConnPoolAcquireAsync(loopyConnPool *pool,
                               loopyConnPoolAcquireAsyncCallback *cb,
                               void *userData) {
    if (!pool || !cb) {
        setError("NULL pool or callback");
        return false;
    }

    if (pool->destroyed) {
        setError("Pool is destroyed");
        return false;
    }

    /* Try immediate acquisition, unless others came first */
    if (!pool->waitQueueHead && hasRoom(pool)) {
        cb(loopyConnPoolAcquire(pool), userData);
        return true;
    }

    /* No connection available - enqueue request */
    WaitRequest *req = enqueueWaitRequest(pool, cb, userData);
    if (!req) {
        setError("Memory allocation failed");
        return false;
    }

    if (!armWaitTimer(pool) && pool->waitQueueHead == req) {
        /* Nobody would ever tell it that its time is over */
        zfree(dequeueWaitRequest(pool));
        setError("Failed to create the timer of the waiting requests");
        return false;
    }

    lastError[0] = '\0';
    return true;
}

void loopyConnPoolRelease(loopyConnPoolConn *conn, bool healthy) {
    if (!conn || !conn->pool) {
        return;
    }

    loopyConnPool *pool = conn->pool;
    pool->inside++;
    conn->inUse = false;

    /* Call release callback */
    if (pool->releaseCb && conn->userConn) {
        pool->releaseCb(conn->userConn, pool->userData);
    }

    pool->totalReleases++;
    pool->activeCount--;

    if (!pool->destroyed && healthy && !isConnectionExpired(pool, conn)) {
        /* Return to idle pool */
        conn->lastUseTime = getMicroSeconds();
        addToIdleList(pool, conn);
    } else {
        destroyConnection(pool, conn);
    }

    /* Either way there is room for a request that waits */
    serveWaiters(pool);

    /* Try to create replacement if below minIdle */
    if (!pool->destroyed && pool->totalConns < pool->config.minIdle) {
        loopyConnPoolConn *newConn = createConnection(pool);
        if (newConn) {
            addToIdleList(pool, newConn);
        }
    }

    leavePool(pool);
}

void *loopyConnPoolGetUserConn(const loopyConnPoolConn *conn) {
    return conn ? conn->userConn : NULL;
}

/* ====================================================================
 * Pool Statistics
 * ==================================================================== */

bool loopyConnPoolGetStats(const loopyConnPool *pool,
                           loopyConnPoolStats *stats) {
    if (!pool || !stats) {
        return false;
    }

    stats->totalConns = pool->totalConns;
    stats->idleConns = pool->idleCount;
    stats->activeConns = pool->activeCount;
    stats->totalAcquires = pool->totalAcquires;
    stats->totalReleases = pool->totalReleases;
    stats->totalCreates = pool->totalCreates;
    stats->totalDestroys = pool->totalDestroys;
    stats->totalTimeouts = pool->totalTimeouts;
    stats->totalValidationFailures = pool->totalValidationFailures;

    return true;
}

uint32_t loopyConnPoolGetIdleCount(const loopyConnPool *pool) {
    return pool ? pool->idleCount : 0;
}

uint32_t loopyConnPoolGetActiveCount(const loopyConnPool *pool) {
    return pool ? pool->activeCount : 0;
}

uint32_t loopyConnPoolGetTotalCount(const loopyConnPool *pool) {
    return pool ? pool->totalConns : 0;
}

/* ====================================================================
 * Pool Maintenance
 * ==================================================================== */

uint32_t loopyConnPoolHealthCheck(loopyConnPool *pool) {
    if (!pool || pool->destroyed) {
        return 0;
    }

    /* A validate or destroy callback may free the pool: Free() then destroys
     * every idle connection, so nothing of the list is touched after it. */
    pool->inside++;
    uint32_t destroyed = 0;
    loopyConnPoolConn *prev = NULL;
    loopyConnPoolConn *curr = pool->idleConns;

    while (curr) {
        loopyConnPoolConn *next = curr->next;

        const bool valid = validateConnection(pool, curr);
        if (pool->destroyed) {
            break;
        }

        if (!valid) {
            /* Remove from list */
            if (prev) {
                prev->next = next;
            } else {
                pool->idleConns = next;
            }

            pool->idleCount--;
            pool->totalValidationFailures++;
            destroyConnection(pool, curr);
            destroyed++;
            if (pool->destroyed) {
                break;
            }
        } else {
            prev = curr;
        }

        curr = next;
    }

    leavePool(pool);
    return destroyed;
}

uint32_t loopyConnPoolCleanupIdle(loopyConnPool *pool) {
    if (!pool || pool->destroyed) {
        return 0;
    }

    /* A destroy callback may free the pool: Free() then destroys every idle
     * connection, so nothing of the list is touched after it. */
    pool->inside++;
    uint32_t closed = 0;
    loopyConnPoolConn *prev = NULL;
    loopyConnPoolConn *curr = pool->idleConns;

    while (curr) {
        loopyConnPoolConn *next = curr->next;

        if (isConnectionIdleTooLong(pool, curr) &&
            pool->totalConns > pool->config.minIdle) {
            /* Remove from list */
            if (prev) {
                prev->next = next;
            } else {
                pool->idleConns = next;
            }

            pool->idleCount--;
            destroyConnection(pool, curr);
            closed++;
            if (pool->destroyed) {
                break;
            }
        } else {
            prev = curr;
        }

        curr = next;
    }

    leavePool(pool);
    return closed;
}

uint32_t loopyConnPoolPrewarm(loopyConnPool *pool, uint32_t count) {
    if (!pool || pool->destroyed) {
        return 0;
    }

    if (count == 0) {
        count = pool->config.minIdle;
    }

    /* A create callback may free the pool: what it made then is destroyed. */
    pool->inside++;
    uint32_t created = 0;

    for (uint32_t i = 0; i < count && pool->totalConns < pool->config.maxTotal;
         i++) {
        loopyConnPoolConn *conn = createConnection(pool);
        if (!conn) {
            break;
        }

        if (pool->destroyed) {
            destroyConnection(pool, conn);
            break;
        }

        addToIdleList(pool, conn);
        created++;
    }

    leavePool(pool);
    return created;
}
