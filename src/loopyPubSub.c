/* loopyPubSub - Topic-based publish/subscribe with stem routing
 *
 * Copyright 2024 Matt Stancliff <matt@genges.com>
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 */

#include "loopyPlatform.h"

#include "loopyAsync.h"
#include "loopyPubSub.h"

#include "../deps/datakit/src/datakit.h"
#include "../deps/stem/src/stem_topic.h"

#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <string.h>
#include <time.h>

/* ====================================================================
 * Internal Structures
 * ==================================================================== */

/* Message queue entry */
typedef struct loopyMessageEntry {
    struct loopyMessageEntry *next;
    char *topic;
    void *data;
    size_t len;
    uint64_t timestamp;
    uint64_t sequence;
    void *publisherData;
} loopyMessageEntry;

/* Subscription structure.
 *
 * No callback runs under a lock, so a callback may do anything, subscribing and
 * unsubscribing included.  What keeps the structure alive meanwhile is 'refs':
 * one is the hub's, until the subscription is cancelled, and one is held by
 * whoever is delivering to it. */
struct loopySubscription {
    loopyPubSub *ps;
    char *pattern;
    loopyMessageCallback *callback;
    void *userData;

    loopyDeliveryMode deliveryMode;
    loopyAckMode ackMode;
    size_t queueSize;
    bool dropOnFull;

    atomic_size_t refs;

    pthread_mutex_t queueMutex; /* of all that follows, to 'nextReady' */
    pthread_cond_t idle;        /* a callback returned after 'gone' */
    size_t delivering;          /* callbacks running now, in any thread */
    bool gone;                  /* cancelled: no callback may start */
    loopySubscriptionEventCallback *eventCallback;
    void *eventUserData;

    /* Messages for LOOPY_DELIVER_QUEUE and LOOPY_DELIVER_ASYNC */
    loopyMessageEntry *queueHead;
    loopyMessageEntry *queueTail;
    size_t queueLen;
    loopyMessageEntry *received; /* handed out last; the caller reads it */

    /* The hub's list of those with messages for the loop: its own mutex */
    struct loopySubscription *nextReady;
    bool ready;

    /* Linked list of subscriptions for same pattern: the hub's lock */
    struct loopySubscription *nextSamePattern;
};

/* Pattern entry in the topic matcher - holds list of subscriptions */
typedef struct loopyPatternEntry {
    char *pattern;
    loopySubscription *subscriptions;
    size_t count;
} loopyPatternEntry;

/* A loopyPublishAsync() the loop has yet to run, with copies of its own */
typedef struct publishRequest {
    char *topic;
    void *data;
    size_t len;
    loopyPublishCallback *cb;
    void *userData;
    struct publishRequest *next;
} publishRequest;

/* Pub/sub hub structure */
struct loopyPubSub {
    loopyLoop *loop;
    stemTopic *topics;

    /* Configuration */
    loopyPubSubConfig config;

    /* Thread safety */
    pthread_rwlock_t lock;

    /* Global sequence counter */
    atomic_uint_least64_t sequence;

    /* What waits for the loop: publishes, and the subscriptions with messages
     * of LOOPY_DELIVER_ASYNC.  'async' is made with the first need of it, under
     * the hub's lock (hubAsync). */
    pthread_mutex_t readyMutex;
    loopySubscription *readyHead;
    loopySubscription *readyTail;
    publishRequest *publishHead;
    publishRequest *publishTail;
    loopyAsync *async;

    /* Statistics */
    atomic_uint_least64_t messagesPublished;
    atomic_uint_least64_t messagesDelivered;
    atomic_uint_least64_t messagesDropped;
    atomic_uint_least64_t bytesPublished;
    atomic_uint_least64_t bytesDelivered;
    atomic_size_t subscriptionCount;
    atomic_size_t patternCount;
};

/* ====================================================================
 * Utilities
 * ==================================================================== */

static uint64_t getMonotonicNs(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static char *pubsubStrdup(const char *s) {
    if (!s) {
        return NULL;
    }
    size_t len = strlen(s) + 1;
    char *copy = zmalloc(len);
    if (copy) {
        memcpy(copy, s, len);
    }
    return copy;
}

static loopyPatternEntry *patternEntryNew(const char *pattern) {
    loopyPatternEntry *entry = zcalloc(1, sizeof(loopyPatternEntry));
    if (!entry) {
        return NULL;
    }

    entry->pattern = pubsubStrdup(pattern);
    if (!entry->pattern) {
        zfree(entry);
        return NULL;
    }

    return entry;
}

static void patternEntryFree(loopyPatternEntry *entry) {
    if (!entry) {
        return;
    }
    zfree(entry->pattern);
    zfree(entry);
}

static void messageEntryFree(loopyMessageEntry *entry) {
    if (!entry) {
        return;
    }
    zfree(entry->topic);
    zfree(entry->data);
    zfree(entry);
}

/* ====================================================================
 * Configuration
 * ==================================================================== */

void loopyPubSubConfigInit(loopyPubSubConfig *config) {
    if (!config) {
        return;
    }

    memset(config, 0, sizeof(*config));
    config->separator = '.';
    config->starWildcard = '*';
    config->hashWildcard = '#';
    config->maxSubscriptions = 0; /* Unlimited */
    config->enableStats = true;
}

void loopySubscriptionConfigInit(loopySubscriptionConfig *config) {
    if (!config) {
        return;
    }

    memset(config, 0, sizeof(*config));
    config->deliveryMode = LOOPY_DELIVER_SYNC;
    config->ackMode = LOOPY_ACK_AUTO;
    config->queueSize = 1024;
    config->dropOnFull = true;
    config->userData = NULL;
}

/* ====================================================================
 * Hub Lifecycle
 * ==================================================================== */

loopyPubSub *loopyPubSubNew(loopyLoop *loop, const loopyPubSubConfig *config) {
    loopyPubSub *ps = zcalloc(1, sizeof(loopyPubSub));
    if (!ps) {
        return NULL;
    }

    ps->loop = loop;

    /* Set configuration */
    if (config) {
        ps->config = *config;
    } else {
        loopyPubSubConfigInit(&ps->config);
    }

    /* The matcher takes a character that is 0 as the default, so the
     * validators, which read it from here, must too. */
    loopyPubSubConfig *c = &ps->config;
    c->separator = c->separator ? c->separator : '.';
    c->starWildcard = c->starWildcard ? c->starWildcard : '*';
    c->hashWildcard = c->hashWildcard ? c->hashWildcard : '#';

    /* Create topic matcher with custom config */
    const stemTopicConfig topicConfig = {
        .separator = c->separator,
        .starWildcard = c->starWildcard,
        .hashWildcard = c->hashWildcard,
    };
    ps->topics = stemTopicNew(&topicConfig);
    if (!ps->topics) {
        zfree(ps);
        return NULL;
    }

    /* Initialize locks */
    if (pthread_rwlock_init(&ps->lock, NULL) != 0) {
        stemTopicFree(ps->topics, NULL);
        zfree(ps);
        return NULL;
    }

    if (pthread_mutex_init(&ps->readyMutex, NULL) != 0) {
        pthread_rwlock_destroy(&ps->lock);
        stemTopicFree(ps->topics, NULL);
        zfree(ps);
        return NULL;
    }

    atomic_init(&ps->sequence, 0);
    atomic_init(&ps->messagesPublished, 0);
    atomic_init(&ps->messagesDelivered, 0);
    atomic_init(&ps->messagesDropped, 0);
    atomic_init(&ps->bytesPublished, 0);
    atomic_init(&ps->bytesDelivered, 0);
    atomic_init(&ps->subscriptionCount, 0);
    atomic_init(&ps->patternCount, 0);

    return ps;
}

/* ====================================================================
 * Subscriptions held while callbacks run
 * ==================================================================== */

static void messagesFree(loopyMessageEntry *msg) {
    while (msg) {
        loopyMessageEntry *next = msg->next;
        messageEntryFree(msg);
        msg = next;
    }
}

static void subscriptionHold(loopySubscription *sub) {
    atomic_fetch_add_explicit(&sub->refs, 1, memory_order_relaxed);
}

static void subscriptionRelease(loopySubscription *sub) {
    if (atomic_fetch_sub_explicit(&sub->refs, 1, memory_order_acq_rel) != 1) {
        return;
    }

    messagesFree(sub->queueHead);
    messagesFree(sub->received);
    pthread_cond_destroy(&sub->idle);
    pthread_mutex_destroy(&sub->queueMutex);
    zfree(sub->pattern);
    zfree(sub);
}

/* Subscriptions held for a while.  Most lists are short and stay on the stack.
 */
enum { SUBSCRIPTIONS_FEW = 16 };
typedef struct subscriptionList {
    loopySubscription **subs;
    size_t count;
    size_t room;
    bool oom;
    loopySubscription *few[SUBSCRIPTIONS_FEW];
} subscriptionList;

static void listStart(subscriptionList *list) {
    list->subs = list->few;
    list->count = 0;
    list->room = SUBSCRIPTIONS_FEW;
    list->oom = false;
}

static void listEnd(subscriptionList *list) {
    for (size_t i = 0; i < list->count; i++) {
        subscriptionRelease(list->subs[i]);
    }

    if (list->subs != list->few) {
        zfree(list->subs);
    }
}

/* Hold all subscriptions of a pattern.  Runs under the hub's lock, and for each
 * pattern that matches.  False, which ends the matching, on out of memory. */
static bool holdPattern(const char *pattern, void *value, void *arg) {
    (void)pattern;
    const loopyPatternEntry *entry = value;
    subscriptionList *list = arg;
    for (loopySubscription *sub = entry->subscriptions; sub;
         sub = sub->nextSamePattern) {
        if (list->count == list->room) {
            const bool few = list->subs == list->few;
            loopySubscription **more = zrealloc(few ? NULL : list->subs,
                                                2 * list->room * sizeof(*more));
            if (!more) {
                list->oom = true;
                return false;
            }

            if (few) {
                memcpy(more, list->few, sizeof(list->few));
            }

            list->subs = more;
            list->room *= 2;
        }

        subscriptionHold(sub);
        list->subs[list->count++] = sub;
    }

    return true;
}

static void fireEvent(loopySubscription *sub, loopySubscriptionEvent event) {
    pthread_mutex_lock(&sub->queueMutex);
    loopySubscriptionEventCallback *cb = sub->eventCallback;
    void *userData = sub->eventUserData;
    pthread_mutex_unlock(&sub->queueMutex);
    if (cb) {
        cb(sub, event, userData);
    }
}

/* The callbacks this thread is inside of, innermost first. */
typedef struct deliveryFrame {
    const loopySubscription *sub;
    const struct deliveryFrame *outer;
} deliveryFrame;
static _Thread_local const deliveryFrame *deliveryNow = NULL;

/* Call the subscriber, unless it cancelled.  Returns whether it was called, and
 * what it answered in '*answer'. */
static bool callSubscriber(loopySubscription *sub, const loopyMessage *msg,
                           bool *answer) {
    pthread_mutex_lock(&sub->queueMutex);
    const bool gone = sub->gone;
    sub->delivering += !gone;
    pthread_mutex_unlock(&sub->queueMutex);
    if (gone) {
        return false;
    }

    const deliveryFrame frame = {.sub = sub, .outer = deliveryNow};
    deliveryNow = &frame;
    *answer = sub->callback(sub, msg, sub->userData);
    deliveryNow = frame.outer;

    pthread_mutex_lock(&sub->queueMutex);
    sub->delivering--;
    if (sub->gone) {
        pthread_cond_broadcast(&sub->idle);
    }
    pthread_mutex_unlock(&sub->queueMutex);
    return true;
}

/* Let no callback start any more, and wait for those that run in other threads.
 * Those this thread is inside of would never end if it waited for them. */
static void silence(loopySubscription *sub) {
    size_t mine = 0;
    for (const deliveryFrame *f = deliveryNow; f; f = f->outer) {
        mine += f->sub == sub;
    }

    pthread_mutex_lock(&sub->queueMutex);
    sub->gone = true;
    while (sub->delivering > mine) {
        pthread_cond_wait(&sub->idle, &sub->queueMutex);
    }
    pthread_mutex_unlock(&sub->queueMutex);
}

/* ====================================================================
 * Delivery by the loop
 * ==================================================================== */

/* Take the oldest message, or NULL.  Under the queue's mutex. */
static loopyMessageEntry *takeMessage(loopySubscription *sub) {
    loopyMessageEntry *entry = sub->queueHead;
    if (entry) {
        sub->queueHead = entry->next;
        if (!sub->queueHead) {
            sub->queueTail = NULL;
        }
        sub->queueLen--;
        entry->next = NULL;
    }
    return entry;
}

/* Put a message back in front of the others. */
static void putBack(loopySubscription *sub, loopyMessageEntry *entry) {
    pthread_mutex_lock(&sub->queueMutex);
    entry->next = sub->queueHead;
    sub->queueHead = entry;
    if (!sub->queueTail) {
        sub->queueTail = entry;
    }
    sub->queueLen++;
    pthread_mutex_unlock(&sub->queueMutex);
}

static void toMessage(const loopyMessageEntry *entry, loopyMessage *msg) {
    *msg = (loopyMessage){
        .topic = entry->topic,
        .data = entry->data,
        .len = entry->len,
        .timestamp = entry->timestamp,
        .sequence = entry->sequence,
        .publisherData = entry->publisherData,
    };
}

static void makeReady(loopySubscription *sub);

static void publishRequestFree(publishRequest *req) {
    if (req) {
        zfree(req->topic);
        zfree(req->data);
        zfree(req);
    }
}

/* Take the oldest publish off the list, or NULL. */
static publishRequest *takePublish(loopyPubSub *ps) {
    pthread_mutex_lock(&ps->readyMutex);
    publishRequest *req = ps->publishHead;
    if (req) {
        ps->publishHead = req->next;
        if (!ps->publishHead) {
            ps->publishTail = NULL;
        }
    }
    pthread_mutex_unlock(&ps->readyMutex);
    return req;
}

/* Runs in the loop.  Those that were there when it began: one that a callback
 * adds has the loop's next turn. */
static void publishWaiting(loopyPubSub *ps) {
    pthread_mutex_lock(&ps->readyMutex);
    const publishRequest *last = ps->publishTail;
    pthread_mutex_unlock(&ps->readyMutex);

    for (bool more = last != NULL; more;) {
        publishRequest *req = takePublish(ps);
        more = req != last;
        const size_t delivered =
            loopyPublish(ps, req->topic, req->data, req->len);
        if (req->cb) {
            req->cb(delivered, req->userData);
        }
        publishRequestFree(req);
    }
}

/* Runs in the loop.  Each subscription gets the messages it had when its turn
 * came: one that comes meanwhile puts it on the list again, behind the others.
 */
static void deliverReady(loopyLoop *l, loopyAsync *async, void *userData) {
    (void)l;
    (void)async;
    loopyPubSub *ps = userData;
    publishWaiting(ps);

    pthread_mutex_lock(&ps->readyMutex);
    loopySubscription *last = ps->readyTail;
    pthread_mutex_unlock(&ps->readyMutex);

    for (bool more = last != NULL; more;) {
        pthread_mutex_lock(&ps->readyMutex);
        loopySubscription *sub = ps->readyHead;
        ps->readyHead = sub->nextReady;
        if (!ps->readyHead) {
            ps->readyTail = NULL;
        }
        sub->ready = false;
        pthread_mutex_unlock(&ps->readyMutex);

        more = sub != last;
        for (size_t left = loopySubscriptionPending(sub); left; left--) {
            pthread_mutex_lock(&sub->queueMutex);
            loopyMessageEntry *entry = takeMessage(sub);
            pthread_mutex_unlock(&sub->queueMutex);
            if (!entry) {
                break;
            }

            loopyMessage msg;
            bool answer = true;
            toMessage(entry, &msg);
            if (callSubscriber(sub, &msg, &answer) && !answer &&
                sub->ackMode == LOOPY_ACK_MANUAL) {
                /* Refused: it comes again in the loop's next turn, before those
                 * behind it.  Whatever else is ready has its turn between. */
                putBack(sub, entry);
                makeReady(sub);
                break;
            }

            messageEntryFree(entry);
        }

        subscriptionRelease(sub);
    }
}

/* The subscription has messages for the loop.  The list holds it. */
static void makeReady(loopySubscription *sub) {
    loopyPubSub *ps = sub->ps;
    pthread_mutex_lock(&ps->readyMutex);
    if (!sub->ready) {
        sub->ready = true;
        sub->nextReady = NULL;
        subscriptionHold(sub);
        if (ps->readyTail) {
            ps->readyTail->nextReady = sub;
        } else {
            ps->readyHead = sub;
        }
        ps->readyTail = sub;
    }
    pthread_mutex_unlock(&ps->readyMutex);
    loopyAsyncSend(ps->async);
}

/* What wakes the loop for this hub, made when first needed.  Under the hub's
 * lock, for writing.  False with errno if there is none. */
static bool hubAsync(loopyPubSub *ps) {
    if (!ps->async) {
        if (ps->loop) {
            ps->async = loopyAsyncNew(ps->loop, deliverReady, ps);
        } else {
            errno = EINVAL; /* there is no loop to deliver by */
        }
    }
    return ps->async != NULL;
}

static void freePatternEntry(void *ptr) {
    loopyPatternEntry *entry = ptr;
    if (!entry) {
        return;
    }

    loopySubscription *sub = entry->subscriptions;
    while (sub) {
        loopySubscription *next = sub->nextSamePattern;
        subscriptionRelease(sub);
        sub = next;
    }

    patternEntryFree(entry);
}

void loopyPubSubFree(loopyPubSub *ps) {
    if (!ps) {
        return;
    }

    loopyAsyncFree(ps->async);
    for (publishRequest *req; (req = takePublish(ps));) {
        if (req->cb) {
            req->cb(0,
                    req->userData); /* nobody got it, and it may have to go */
        }
        publishRequestFree(req);
    }
    while (ps->readyHead) {
        loopySubscription *sub = ps->readyHead;
        ps->readyHead = sub->nextReady;
        subscriptionRelease(sub);
    }

    /* Free all pattern entries and their subscriptions */
    stemTopicFree(ps->topics, freePatternEntry);

    pthread_mutex_destroy(&ps->readyMutex);
    pthread_rwlock_destroy(&ps->lock);

    zfree(ps);
}

/* ====================================================================
 * Subscription Management
 * ==================================================================== */

loopySubscription *loopySubscribe(loopyPubSub *ps, const char *pattern,
                                  loopyMessageCallback *cb,
                                  const loopySubscriptionConfig *config) {
    if (!ps || !pattern || !cb) {
        return NULL;
    }

    /* Check subscription limit */
    if (ps->config.maxSubscriptions > 0 &&
        atomic_load(&ps->subscriptionCount) >= ps->config.maxSubscriptions) {
        errno = EAGAIN;
        return NULL;
    }

    /* Create subscription */
    loopySubscription *sub = zcalloc(1, sizeof(loopySubscription));
    if (!sub) {
        return NULL;
    }

    sub->ps = ps;
    sub->pattern = pubsubStrdup(pattern);
    if (!sub->pattern) {
        zfree(sub);
        return NULL;
    }

    sub->callback = cb;

    if (config) {
        sub->deliveryMode = config->deliveryMode;
        sub->ackMode = config->ackMode;
        sub->queueSize = config->queueSize;
        sub->dropOnFull = config->dropOnFull;
        sub->userData = config->userData;
    } else {
        sub->deliveryMode = LOOPY_DELIVER_SYNC;
        sub->ackMode = LOOPY_ACK_AUTO;
        sub->queueSize = 1024;
        sub->dropOnFull = true;
    }

    if (pthread_mutex_init(&sub->queueMutex, NULL) != 0) {
        zfree(sub->pattern);
        zfree(sub);
        return NULL;
    }

    pthread_cond_init(&sub->idle, NULL);
    atomic_init(&sub->refs, 1);

    /* Add to the pattern's entry in the topic matcher */
    pthread_rwlock_wrlock(&ps->lock);

    if (sub->deliveryMode == LOOPY_DELIVER_ASYNC && !hubAsync(ps)) {
        pthread_rwlock_unlock(&ps->lock);
        subscriptionRelease(sub);
        return NULL;
    }

    loopyPatternEntry *entry = stemTopicGet(ps->topics, pattern);
    if (!entry) {
        /* New pattern - create entry */
        entry = patternEntryNew(pattern);
        if (!entry || stemTopicBind(ps->topics, pattern, entry, NULL) < 0) {
            pthread_rwlock_unlock(&ps->lock);
            patternEntryFree(entry);
            subscriptionRelease(sub);
            return NULL;
        }

        atomic_fetch_add(&ps->patternCount, 1);
    }

    /* Add subscription to front of list */
    sub->nextSamePattern = entry->subscriptions;
    entry->subscriptions = sub;
    entry->count++;

    atomic_fetch_add(&ps->subscriptionCount, 1);

    pthread_rwlock_unlock(&ps->lock);

    return sub;
}

bool loopyUnsubscribe(loopySubscription *sub) {
    if (!sub || !sub->ps) {
        return false;
    }

    loopyPubSub *ps = sub->ps;

    pthread_rwlock_wrlock(&ps->lock);

    loopyPatternEntry *entry = stemTopicGet(ps->topics, sub->pattern);
    if (!entry) {
        pthread_rwlock_unlock(&ps->lock);
        return false;
    }

    /* Remove from subscription list */
    loopySubscription **pp = &entry->subscriptions;
    while (*pp && *pp != sub) {
        pp = &(*pp)->nextSamePattern;
    }

    if (!*pp) {
        pthread_rwlock_unlock(&ps->lock);
        return false; /* another thread is cancelling it */
    }

    *pp = sub->nextSamePattern;
    entry->count--;

    /* If pattern has no more subscriptions, remove it */
    if (entry->count == 0) {
        stemTopicUnbind(ps->topics, sub->pattern, NULL);
        patternEntryFree(entry);
        atomic_fetch_sub(&ps->patternCount, 1);
    }

    atomic_fetch_sub(&ps->subscriptionCount, 1);

    pthread_rwlock_unlock(&ps->lock);

    silence(sub);
    fireEvent(sub, LOOPY_SUB_UNSUBSCRIBED);
    subscriptionRelease(sub);
    return true;
}

const char *loopySubscriptionPattern(const loopySubscription *sub) {
    return sub ? sub->pattern : NULL;
}

size_t loopySubscriptionPending(const loopySubscription *sub) {
    if (!sub) {
        return 0;
    }

    pthread_mutex_lock((pthread_mutex_t *)&sub->queueMutex);
    size_t count = sub->queueLen;
    pthread_mutex_unlock((pthread_mutex_t *)&sub->queueMutex);

    return count;
}

bool loopySubscriptionReceive(loopySubscription *sub, loopyMessage *msg) {
    if (!sub || !msg || sub->deliveryMode != LOOPY_DELIVER_QUEUE) {
        return false;
    }

    /* One that needs no acknowledgment leaves the queue now, and stays for the
     * caller to read until it asks for the next. */
    pthread_mutex_lock(&sub->queueMutex);
    loopyMessageEntry *done = sub->received;
    const loopyMessageEntry *entry = sub->queueHead;
    sub->received = sub->ackMode == LOOPY_ACK_MANUAL ? NULL : takeMessage(sub);
    if (entry) {
        toMessage(entry, msg);
    }
    const bool drained = sub->received && !sub->queueHead;
    pthread_mutex_unlock(&sub->queueMutex);

    messagesFree(done);
    if (drained) {
        fireEvent(sub, LOOPY_SUB_QUEUE_EMPTY);
    }

    return entry != NULL;
}

bool loopySubscriptionAck(loopySubscription *sub, uint64_t sequence) {
    if (!sub || sub->ackMode != LOOPY_ACK_MANUAL) {
        return false;
    }

    pthread_mutex_lock(&sub->queueMutex);

    /* Find and remove the message with this sequence */
    loopyMessageEntry *before = NULL;
    loopyMessageEntry *entry = sub->queueHead;
    while (entry && entry->sequence != sequence) {
        before = entry;
        entry = entry->next;
    }

    if (entry) {
        *(before ? &before->next : &sub->queueHead) = entry->next;
        if (sub->queueTail == entry) {
            sub->queueTail = before;
        }
        sub->queueLen--;
    }

    pthread_mutex_unlock(&sub->queueMutex);
    messageEntryFree(entry);
    return entry != NULL;
}

bool loopySubscriptionNack(loopySubscription *sub, uint64_t sequence) {
    /* For now, nack just keeps the message in queue for redelivery */
    (void)sub;
    (void)sequence;
    return true;
}

void loopySubscriptionOnEvent(loopySubscription *sub,
                              loopySubscriptionEventCallback *cb,
                              void *userData) {
    if (!sub) {
        return;
    }

    pthread_mutex_lock(&sub->queueMutex);
    sub->eventCallback = cb;
    sub->eventUserData = userData;
    pthread_mutex_unlock(&sub->queueMutex);
}

/* ====================================================================
 * Publishing
 * ==================================================================== */

/* Put a copy of the message on the subscription's queue.  Returns whether it is
 * there. */
static bool enqueue(loopySubscription *sub, const loopyMessage *msg) {
    loopyMessageEntry *entry = zcalloc(1, sizeof(loopyMessageEntry));
    if (!entry) {
        return false;
    }

    entry->topic = pubsubStrdup(msg->topic);
    entry->data = zmalloc(msg->len ? msg->len : 1);
    if (!entry->topic || !entry->data) {
        messageEntryFree(entry);
        return false;
    }

    if (msg->len) {
        memcpy(entry->data, msg->data, msg->len);
    }
    entry->len = msg->len;
    entry->timestamp = msg->timestamp;
    entry->sequence = msg->sequence;
    entry->publisherData = msg->publisherData;

    pthread_mutex_lock(&sub->queueMutex);
    const bool full = sub->dropOnFull && sub->queueSize > 0 &&
                      sub->queueLen >= sub->queueSize;
    const bool taken = !full && !sub->gone;
    if (taken) {
        if (sub->queueTail) {
            sub->queueTail->next = entry;
        } else {
            sub->queueHead = entry;
        }
        sub->queueTail = entry;
        sub->queueLen++;
    }
    pthread_mutex_unlock(&sub->queueMutex);

    if (!taken) {
        messageEntryFree(entry);
        if (full) {
            fireEvent(sub, LOOPY_SUB_QUEUE_FULL);
        }
    }

    return taken;
}

static bool deliver(loopySubscription *sub, const loopyMessage *msg) {
    switch (sub->deliveryMode) {
    case LOOPY_DELIVER_QUEUE:
        return enqueue(sub, msg);
    case LOOPY_DELIVER_ASYNC:
        if (!enqueue(sub, msg)) {
            return false;
        }
        makeReady(sub);
        return true;
    case LOOPY_DELIVER_SYNC:
    default:
        return callSubscriber(sub, msg, &(bool){false});
    }
}

size_t loopyPublish(loopyPubSub *ps, const char *topic, const void *data,
                    size_t len) {
    return loopyPublishEx(ps, topic, data, len, NULL);
}

size_t loopyPublishEx(loopyPubSub *ps, const char *topic, const void *data,
                      size_t len, void *publisherData) {
    if (!ps || !topic) {
        return 0;
    }

    const loopyMessage msg = {
        .topic = topic,
        .data = data,
        .len = len,
        .timestamp = getMonotonicNs(),
        .sequence = atomic_fetch_add(&ps->sequence, 1) + 1,
        .publisherData = publisherData,
    };

    /* Whom it is for is settled under the lock, and told outside it. */
    subscriptionList list;
    listStart(&list);
    errno = 0;
    pthread_rwlock_rdlock(&ps->lock);
    stemTopicMatch(ps->topics, topic, holdPattern, &list);
    pthread_rwlock_unlock(&ps->lock);
    if (list.oom || errno == ENOMEM) {
        listEnd(&list);
        errno = ENOMEM;
        return 0; /* nobody was told: not some and not others */
    }

    size_t delivered = 0;
    for (size_t i = 0; i < list.count; i++) {
        delivered += deliver(list.subs[i], &msg);
    }

    const size_t dropped = list.count - delivered;
    listEnd(&list);

    /* Update stats */
    if (ps->config.enableStats) {
        atomic_fetch_add(&ps->messagesPublished, 1);
        atomic_fetch_add(&ps->messagesDelivered, delivered);
        atomic_fetch_add(&ps->messagesDropped, dropped);
        atomic_fetch_add(&ps->bytesPublished, len);
        atomic_fetch_add(&ps->bytesDelivered, len * delivered);
    }

    return delivered;
}

bool loopyPublishAsync(loopyPubSub *ps, const char *topic, const void *data,
                       size_t len, loopyPublishCallback *cb, void *userData) {
    if (!ps || !topic) {
        errno = EINVAL;
        return false;
    }

    pthread_rwlock_wrlock(&ps->lock);
    const bool reached = hubAsync(ps);
    pthread_rwlock_unlock(&ps->lock);
    if (!reached) {
        return false;
    }

    publishRequest *req = zcalloc(1, sizeof(*req));
    if (req) {
        req->topic = pubsubStrdup(topic);
        req->data = zmalloc(len ? len : 1);
    }
    if (!req || !req->topic || !req->data) {
        publishRequestFree(req);
        errno = ENOMEM;
        return false;
    }

    if (len) {
        memcpy(req->data, data, len);
    }
    req->len = len;
    req->cb = cb;
    req->userData = userData;

    pthread_mutex_lock(&ps->readyMutex);
    if (ps->publishTail) {
        ps->publishTail->next = req;
    } else {
        ps->publishHead = req;
    }
    ps->publishTail = req;
    pthread_mutex_unlock(&ps->readyMutex);
    loopyAsyncSend(ps->async);
    return true;
}

/* ====================================================================
 * Querying
 * ==================================================================== */

bool loopyHasSubscribers(const loopyPubSub *ps, const char *pattern) {
    if (!ps || !pattern) {
        return false;
    }

    pthread_rwlock_rdlock((pthread_rwlock_t *)&ps->lock);
    bool exists = stemTopicExists(ps->topics, pattern);
    pthread_rwlock_unlock((pthread_rwlock_t *)&ps->lock);

    return exists;
}

size_t loopyCountSubscribers(const loopyPubSub *ps, const char *pattern) {
    if (!ps || !pattern) {
        return 0;
    }

    pthread_rwlock_rdlock((pthread_rwlock_t *)&ps->lock);
    loopyPatternEntry *entry = stemTopicGet(ps->topics, pattern);
    size_t count = entry ? entry->count : 0;
    pthread_rwlock_unlock((pthread_rwlock_t *)&ps->lock);

    return count;
}

/* Context for match count */
typedef struct matchCountContext {
    size_t total;
} matchCountContext;

static bool countMatches(const char *pattern, void *value, void *arg) {
    (void)pattern;
    matchCountContext *ctx = arg;
    loopyPatternEntry *entry = value;
    ctx->total += entry->count;
    return true;
}

size_t loopyMatchCount(const loopyPubSub *ps, const char *topic) {
    if (!ps || !topic) {
        return 0;
    }

    matchCountContext ctx = {.total = 0};

    pthread_rwlock_rdlock((pthread_rwlock_t *)&ps->lock);
    stemTopicMatch(ps->topics, topic, countMatches, &ctx);
    pthread_rwlock_unlock((pthread_rwlock_t *)&ps->lock);

    return ctx.total;
}

size_t loopyIterateSubscriptions(const loopyPubSub *ps,
                                 loopySubscriptionIterFn fn, void *arg) {
    if (!ps || !fn) {
        return 0;
    }

    subscriptionList list;
    listStart(&list);
    pthread_rwlock_rdlock((pthread_rwlock_t *)&ps->lock);
    stemTopicIterate(ps->topics, holdPattern, &list);
    pthread_rwlock_unlock((pthread_rwlock_t *)&ps->lock);

    size_t count = 0;
    while (count < list.count) {
        loopySubscription *sub = list.subs[count++];
        if (fn(sub->pattern, sub, arg) != 0) {
            break; /* Stop iteration */
        }
    }

    listEnd(&list);
    return count;
}

/* ====================================================================
 * Statistics
 * ==================================================================== */

void loopyPubSubGetStats(const loopyPubSub *ps, loopyPubSubStats *stats) {
    if (!ps || !stats) {
        return;
    }

    memset(stats, 0, sizeof(*stats));
    stats->messagesPublished = atomic_load(&ps->messagesPublished);
    stats->messagesDelivered = atomic_load(&ps->messagesDelivered);
    stats->messagesDropped = atomic_load(&ps->messagesDropped);
    stats->bytesPublished = atomic_load(&ps->bytesPublished);
    stats->bytesDelivered = atomic_load(&ps->bytesDelivered);
    stats->subscriptionCount = atomic_load(&ps->subscriptionCount);
    stats->patternCount = atomic_load(&ps->patternCount);
}

void loopyPubSubResetStats(loopyPubSub *ps) {
    if (!ps) {
        return;
    }

    atomic_store(&ps->messagesPublished, 0);
    atomic_store(&ps->messagesDelivered, 0);
    atomic_store(&ps->messagesDropped, 0);
    atomic_store(&ps->bytesPublished, 0);
    atomic_store(&ps->bytesDelivered, 0);
}

/* ====================================================================
 * Utility
 * ==================================================================== */

bool loopyValidateTopic(const loopyPubSub *ps, const char *topic) {
    if (!ps || !topic || *topic == '\0') {
        return false;
    }

    /* Topics cannot contain wildcards */
    for (const char *p = topic; *p; p++) {
        if (*p == ps->config.starWildcard || *p == ps->config.hashWildcard) {
            return false;
        }
    }

    return true;
}

bool loopyValidatePattern(const loopyPubSub *ps, const char *pattern) {
    if (!ps || !pattern || *pattern == '\0') {
        return false;
    }

    /* Basic validation - could be more thorough */
    /* # must be at end of a segment or the pattern */
    const char *hash = strchr(pattern, ps->config.hashWildcard);
    if (hash) {
        /* # must be followed by nothing or separator */
        if (hash[1] != '\0' && hash[1] != ps->config.separator) {
            return false;
        }
    }

    return true;
}

const char *loopySubscriptionEventName(loopySubscriptionEvent event) {
    switch (event) {
    case LOOPY_SUB_SUBSCRIBED:
        return "SUBSCRIBED";
    case LOOPY_SUB_UNSUBSCRIBED:
        return "UNSUBSCRIBED";
    case LOOPY_SUB_QUEUE_FULL:
        return "QUEUE_FULL";
    case LOOPY_SUB_QUEUE_EMPTY:
        return "QUEUE_EMPTY";
    case LOOPY_SUB_ERROR:
        return "ERROR";
    default:
        return "UNKNOWN";
    }
}

const char *loopyDeliveryModeName(loopyDeliveryMode mode) {
    switch (mode) {
    case LOOPY_DELIVER_SYNC:
        return "SYNC";
    case LOOPY_DELIVER_ASYNC:
        return "ASYNC";
    case LOOPY_DELIVER_QUEUE:
        return "QUEUE";
    default:
        return "UNKNOWN";
    }
}

const char *loopyAckModeName(loopyAckMode mode) {
    switch (mode) {
    case LOOPY_ACK_NONE:
        return "NONE";
    case LOOPY_ACK_AUTO:
        return "AUTO";
    case LOOPY_ACK_MANUAL:
        return "MANUAL";
    default:
        return "UNKNOWN";
    }
}
