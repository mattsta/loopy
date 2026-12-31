/* loopyClusterRegistry - Implementation
 *
 * Copyright 2024 Matt Stancliff <matt@genges.com>
 * Licensed under Apache License 2.0
 */

#include "loopyPlatform.h"

#include "loopyClusterRegistry.h"

#include "../deps/datakit/src/datakit.h"
#include "../deps/stem/src/stem.h"

#include <pthread.h>
#include <string.h>
#include <sys/time.h>

/* ====================================================================
 * Internal Structures
 * ==================================================================== */

/* Configuration entry stored in the config tree */
typedef struct configEntry {
    void *value;
    size_t valueLen;
    uint64_t version;
    uint64_t expireAt; /* 0 = no expiration */
} configEntry;

/* Node structure */
struct loopyClusterNode {
    loopyClusterRegistry *registry;
    char *nodeId;
    char *address;
    loopyNodeState state;
    uint32_t roles;
    uint64_t joinTime;
    uint64_t lastSeen;
    void *userData;
};

/* Registry structure */
struct loopyClusterRegistry {
    char *localNodeId;
    loopyClusterConfig config;
    stem *nodes;      /* nodeId -> loopyClusterNode* */
    stem *configData; /* key -> configEntry* */
    uint64_t configVersion;
    pthread_rwlock_t lock;
};

/* ====================================================================
 * Helpers
 * ==================================================================== */

static char *registryStrdup(const char *s) {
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

static uint64_t currentTimeMs(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (uint64_t)tv.tv_sec * 1000 + (uint64_t)tv.tv_usec / 1000;
}

static void freeNode(void *ptr) {
    loopyClusterNode *node = ptr;
    if (!node) {
        return;
    }
    zfree(node->nodeId);
    zfree(node->address);
    zfree(node);
}

static void freeConfigEntry(void *ptr) {
    configEntry *entry = ptr;
    if (!entry) {
        return;
    }
    zfree(entry->value);
    zfree(entry);
}

static void nodeToInfo(const loopyClusterNode *node, loopyNodeInfo *info) {
    info->nodeId = node->nodeId;
    info->address = node->address;
    info->state = node->state;
    info->roles = node->roles;
    info->joinTime = node->joinTime;
    info->lastSeen = node->lastSeen;
    info->userData = node->userData;
}

/* ====================================================================
 * Events
 *
 * An event is noted under the lock, with a copy of all it tells, and the
 * callback called after the lock is given back.  So the callback may use the
 * registry, and nothing it reads can go while it reads.
 * ==================================================================== */

typedef struct registryEvent {
    struct registryEvent *next;
    loopyClusterEventType type;
    loopyNodeInfo node;      /* if node.nodeId */
    loopyConfigValue config; /* if config.key */
    char copies[];           /* what those two point at */
} registryEvent;

typedef struct eventList {
    registryEvent *head;
    registryEvent *tail;
    size_t count;
} eventList;

/* Copy 'len' bytes to '*to' and move it on.  Returns where they are. */
static const void *copyTo(char **to, const void *from, size_t len) {
    char *at = *to;
    memcpy(at, from, len);
    *to += len;
    return at;
}

static void noteEvent(const loopyClusterRegistry *registry, eventList *list,
                      loopyClusterEventType type, const loopyClusterNode *node,
                      const loopyConfigValue *config) {
    list->count++;
    if (!registry->config.eventCallback) {
        return;
    }

    const size_t idLen = node ? strlen(node->nodeId) + 1 : 0;
    const size_t addressLen =
        node && node->address ? strlen(node->address) + 1 : 0;
    const size_t keyLen = config ? strlen(config->key) + 1 : 0;
    const size_t valueLen = config ? config->valueLen : 0;
    registryEvent *event =
        zcalloc(1, sizeof(*event) + idLen + addressLen + keyLen + valueLen);
    if (!event) {
        return;
    }

    char *to = event->copies;
    event->type = type;
    if (config) {
        event->config = *config;
        event->config.key = copyTo(&to, config->key, keyLen);
        event->config.value = copyTo(&to, config->value, valueLen);
    }

    if (node) {
        nodeToInfo(node, &event->node);
        event->node.nodeId = copyTo(&to, node->nodeId, idLen);
        if (addressLen) {
            event->node.address = copyTo(&to, node->address, addressLen);
        }
    }

    *(list->tail ? &list->tail->next : &list->head) = event;
    list->tail = event;
}

/* Give back the lock, and then tell. */
static void unlockAndTell(loopyClusterRegistry *registry, eventList *list) {
    pthread_rwlock_unlock(&registry->lock);
    while (list->head) {
        registryEvent *event = list->head;
        list->head = event->next;
        registry->config.eventCallback(
            registry, event->type, event->node.nodeId ? &event->node : NULL,
            event->config.key ? &event->config : NULL,
            registry->config.eventUserData);
        zfree(event);
    }
}

static loopyConfigValue entryValue(const char *key, const configEntry *entry) {
    return (loopyConfigValue){
        .key = key,
        .value = entry->value,
        .valueLen = entry->valueLen,
        .version = entry->version,
        .expireAt = entry->expireAt,
    };
}

/* ====================================================================
 * Configuration
 * ==================================================================== */

void loopyClusterConfigInit(loopyClusterConfig *config) {
    if (!config) {
        return;
    }

    memset(config, 0, sizeof(*config));
    config->heartbeatIntervalMs = 1000;
    config->failureTimeoutMs = 5000;
    config->autoHeartbeat = false;
}

/* ====================================================================
 * Registry Lifecycle
 * ==================================================================== */

loopyClusterRegistry *
loopyClusterRegistryNew(const loopyClusterConfig *config) {
    if (!config || !config->localNodeId) {
        return NULL;
    }

    loopyClusterRegistry *registry = zcalloc(1, sizeof(loopyClusterRegistry));
    if (!registry) {
        return NULL;
    }

    registry->localNodeId = registryStrdup(config->localNodeId);
    if (!registry->localNodeId) {
        zfree(registry);
        return NULL;
    }

    registry->nodes = stemNew();
    if (!registry->nodes) {
        zfree(registry->localNodeId);
        zfree(registry);
        return NULL;
    }

    registry->configData = stemNew();
    if (!registry->configData) {
        stemFree(registry->nodes);
        zfree(registry->localNodeId);
        zfree(registry);
        return NULL;
    }

    if (pthread_rwlock_init(&registry->lock, NULL) != 0) {
        stemFree(registry->configData);
        stemFree(registry->nodes);
        zfree(registry->localNodeId);
        zfree(registry);
        return NULL;
    }

    registry->config = *config;
    registry->config.localNodeId = registry->localNodeId;
    registry->configVersion = 0;

    /* Register local node */
    loopyClusterRegisterNode(registry, config->localNodeId,
                             config->localAddress, config->localRoles);

    return registry;
}

void loopyClusterRegistryFree(loopyClusterRegistry *registry) {
    if (!registry) {
        return;
    }

    pthread_rwlock_wrlock(&registry->lock);

    stemFreeWithCallback(registry->nodes, freeNode);
    stemFreeWithCallback(registry->configData, freeConfigEntry);

    pthread_rwlock_unlock(&registry->lock);
    pthread_rwlock_destroy(&registry->lock);

    zfree(registry->localNodeId);
    zfree(registry);
}

const char *loopyClusterLocalNodeId(const loopyClusterRegistry *registry) {
    return registry ? registry->localNodeId : NULL;
}

/* ====================================================================
 * Node Management
 * ==================================================================== */

loopyClusterNode *loopyClusterRegisterNode(loopyClusterRegistry *registry,
                                           const char *nodeId,
                                           const char *address,
                                           uint32_t roles) {
    if (!registry || !nodeId) {
        return NULL;
    }

    pthread_rwlock_wrlock(&registry->lock);

    /* Check if node already exists */
    loopyClusterNode *existing =
        stemFind(registry->nodes, (unsigned char *)nodeId, strlen(nodeId));
    if (existing != STEM_NOT_FOUND) {
        /* Update existing node */
        existing->lastSeen = currentTimeMs();
        if (address && !existing->address) {
            existing->address = registryStrdup(address);
        }
        existing->roles = roles;
        pthread_rwlock_unlock(&registry->lock);
        return existing;
    }

    /* Create new node */
    loopyClusterNode *node = zcalloc(1, sizeof(loopyClusterNode));
    if (!node) {
        pthread_rwlock_unlock(&registry->lock);
        return NULL;
    }

    node->registry = registry;
    node->nodeId = registryStrdup(nodeId);
    node->address = registryStrdup(address);
    node->state = LOOPY_NODE_JOINING;
    node->roles = roles;
    node->joinTime = currentTimeMs();
    node->lastSeen = node->joinTime;

    if (!node->nodeId) {
        freeNode(node);
        pthread_rwlock_unlock(&registry->lock);
        return NULL;
    }

    /* Insert into nodes */
    if (!stemTryInsert(registry->nodes, (unsigned char *)nodeId, strlen(nodeId),
                       node, NULL)) {
        /* It was not there a moment ago, under this lock: out of memory */
        freeNode(node);
        pthread_rwlock_unlock(&registry->lock);
        return NULL;
    }

    /* Move to active state immediately for local node */
    if (strcmp(nodeId, registry->localNodeId) == 0) {
        node->state = LOOPY_NODE_ACTIVE;
    }

    eventList events = {0};
    noteEvent(registry, &events, LOOPY_CLUSTER_NODE_JOINED, node, NULL);
    unlockAndTell(registry, &events);
    return node;
}

bool loopyClusterUnregisterNode(loopyClusterRegistry *registry,
                                const char *nodeId) {
    if (!registry || !nodeId) {
        return false;
    }

    /* Don't allow unregistering local node */
    if (strcmp(nodeId, registry->localNodeId) == 0) {
        return false;
    }

    pthread_rwlock_wrlock(&registry->lock);

    loopyClusterNode *node =
        stemFind(registry->nodes, (unsigned char *)nodeId, strlen(nodeId));
    if (node == STEM_NOT_FOUND) {
        pthread_rwlock_unlock(&registry->lock);
        return false;
    }

    eventList events = {0};
    noteEvent(registry, &events, LOOPY_CLUSTER_NODE_LEFT, node, NULL);
    stemRemove(registry->nodes, (unsigned char *)nodeId, strlen(nodeId), NULL);
    freeNode(node); /* 'nodeId' may be this node's own */
    unlockAndTell(registry, &events);
    return true;
}

loopyClusterNode *loopyClusterGetNode(loopyClusterRegistry *registry,
                                      const char *nodeId) {
    if (!registry || !nodeId) {
        return NULL;
    }

    pthread_rwlock_rdlock(&registry->lock);

    loopyClusterNode *node =
        stemFind(registry->nodes, (unsigned char *)nodeId, strlen(nodeId));
    if (node == STEM_NOT_FOUND) {
        node = NULL;
    }

    pthread_rwlock_unlock(&registry->lock);

    return node;
}

/* Under the registry's lock. */
static void setNodeState(loopyClusterNode *node, loopyNodeState state,
                         eventList *events) {
    const loopyNodeState oldState = node->state;
    node->state = state;
    node->lastSeen = currentTimeMs();
    if (oldState != state) {
        noteEvent(node->registry, events, LOOPY_CLUSTER_NODE_STATE, node, NULL);
    }
}

bool loopyClusterNodeSetState(loopyClusterNode *node, loopyNodeState state) {
    if (!node) {
        return false;
    }

    loopyClusterRegistry *registry = node->registry;
    eventList events = {0};
    pthread_rwlock_wrlock(&registry->lock);
    setNodeState(node, state, &events);
    unlockAndTell(registry, &events);
    return true;
}

bool loopyClusterNodeSetRoles(loopyClusterNode *node, uint32_t roles) {
    if (!node) {
        return false;
    }

    loopyClusterRegistry *registry = node->registry;
    eventList events = {0};
    pthread_rwlock_wrlock(&registry->lock);
    const uint32_t oldRoles = node->roles;
    node->roles = roles;
    if ((oldRoles ^ roles) & LOOPY_ROLE_LEADER) {
        noteEvent(registry, &events, LOOPY_CLUSTER_LEADER_CHANGE, node, NULL);
    }
    unlockAndTell(registry, &events);
    return true;
}

bool loopyClusterNodeHeartbeat(loopyClusterNode *node) {
    if (!node) {
        return false;
    }

    loopyClusterRegistry *registry = node->registry;
    eventList events = {0};
    pthread_rwlock_wrlock(&registry->lock);
    /* Joining nodes become active with their first */
    setNodeState(node,
                 node->state == LOOPY_NODE_JOINING ? LOOPY_NODE_ACTIVE
                                                   : node->state,
                 &events);
    unlockAndTell(registry, &events);
    return true;
}

void loopyClusterNodeGetInfo(const loopyClusterNode *node,
                             loopyNodeInfo *info) {
    if (!node || !info) {
        return;
    }

    pthread_rwlock_rdlock(&node->registry->lock);
    nodeToInfo(node, info);
    pthread_rwlock_unlock(&node->registry->lock);
}

void loopyClusterNodeSetUserData(loopyClusterNode *node, void *userData) {
    if (node) {
        node->userData = userData;
    }
}

void *loopyClusterNodeGetUserData(const loopyClusterNode *node) {
    return node ? node->userData : NULL;
}

/* ====================================================================
 * Node Querying
 * ==================================================================== */

size_t loopyClusterNodeCount(const loopyClusterRegistry *registry) {
    if (!registry) {
        return 0;
    }
    return stemSize(registry->nodes);
}

size_t loopyClusterActiveNodeCount(const loopyClusterRegistry *registry) {
    if (!registry) {
        return 0;
    }

    size_t count = 0;
    pthread_rwlock_rdlock((pthread_rwlock_t *)&registry->lock);

    stemIterator iter;
    stemStart(&iter, registry->nodes);
    while (stemNext(&iter)) {
        loopyClusterNode *node = iter.value.data;
        if (node->state == LOOPY_NODE_ACTIVE) {
            count++;
        }
    }
    stemStop(&iter);

    pthread_rwlock_unlock((pthread_rwlock_t *)&registry->lock);

    return count;
}

loopyClusterNode *loopyClusterGetLeader(loopyClusterRegistry *registry) {
    if (!registry) {
        return NULL;
    }

    loopyClusterNode *leader = NULL;

    pthread_rwlock_rdlock(&registry->lock);

    stemIterator iter;
    stemStart(&iter, registry->nodes);
    while (stemNext(&iter)) {
        loopyClusterNode *node = iter.value.data;
        if (node->roles & LOOPY_ROLE_LEADER) {
            leader = node;
            break;
        }
    }
    stemStop(&iter);

    pthread_rwlock_unlock(&registry->lock);

    return leader;
}

size_t loopyClusterIterateNodes(loopyClusterRegistry *registry,
                                loopyClusterNodeIterFn *fn, void *userData) {
    if (!registry || !fn) {
        return 0;
    }

    size_t count = 0;

    pthread_rwlock_rdlock(&registry->lock);

    stemIterator iter;
    stemStart(&iter, registry->nodes);
    while (stemNext(&iter)) {
        loopyClusterNode *node = iter.value.data;
        loopyNodeInfo info;
        nodeToInfo(node, &info);

        count++;
        if (fn(node, &info, userData) != 0) {
            break;
        }
    }
    stemStop(&iter);

    pthread_rwlock_unlock(&registry->lock);

    return count;
}

size_t loopyClusterIterateNodesByRole(loopyClusterRegistry *registry,
                                      loopyNodeRole role,
                                      loopyClusterNodeIterFn *fn,
                                      void *userData) {
    if (!registry || !fn) {
        return 0;
    }

    size_t count = 0;

    pthread_rwlock_rdlock(&registry->lock);

    stemIterator iter;
    stemStart(&iter, registry->nodes);
    while (stemNext(&iter)) {
        loopyClusterNode *node = iter.value.data;
        if (node->roles & role) {
            loopyNodeInfo info;
            nodeToInfo(node, &info);

            count++;
            if (fn(node, &info, userData) != 0) {
                break;
            }
        }
    }
    stemStop(&iter);

    pthread_rwlock_unlock(&registry->lock);

    return count;
}

/* ====================================================================
 * Configuration Management
 * ==================================================================== */

uint64_t loopyClusterConfigSet(loopyClusterRegistry *registry, const char *key,
                               const void *value, size_t valueLen,
                               uint64_t ttlMs) {
    if (!registry || !key || !value || valueLen == 0) {
        return 0;
    }

    pthread_rwlock_wrlock(&registry->lock);

    /* Check for existing entry */
    configEntry *existing =
        stemFind(registry->configData, (unsigned char *)key, strlen(key));
    if (existing != STEM_NOT_FOUND) {
        /* Update existing */
        void *newValue = zmalloc(valueLen);
        if (!newValue) {
            pthread_rwlock_unlock(&registry->lock);
            return 0;
        }
        memcpy(newValue, value, valueLen);

        zfree(existing->value);
        existing->value = newValue;
        existing->valueLen = valueLen;
        existing->version = ++registry->configVersion;
        existing->expireAt = ttlMs > 0 ? currentTimeMs() + ttlMs : 0;

        const uint64_t version = existing->version;
        const loopyConfigValue cv = entryValue(key, existing);
        eventList events = {0};
        noteEvent(registry, &events, LOOPY_CLUSTER_CONFIG_CHANGE, NULL, &cv);
        unlockAndTell(registry, &events);
        return version;
    }

    /* Create new entry */
    configEntry *entry = zcalloc(1, sizeof(configEntry));
    if (!entry) {
        pthread_rwlock_unlock(&registry->lock);
        return 0;
    }

    entry->value = zmalloc(valueLen);
    if (!entry->value) {
        zfree(entry);
        pthread_rwlock_unlock(&registry->lock);
        return 0;
    }
    memcpy(entry->value, value, valueLen);
    entry->valueLen = valueLen;
    entry->version = ++registry->configVersion;
    entry->expireAt = ttlMs > 0 ? currentTimeMs() + ttlMs : 0;

    const bool inserted = stemInsert(registry->configData, (unsigned char *)key,
                                     strlen(key), entry, NULL);
    if (!inserted) {
        freeConfigEntry(entry);
        pthread_rwlock_unlock(&registry->lock);
        return 0;
    }

    const uint64_t version = entry->version;
    const loopyConfigValue cv = entryValue(key, entry);
    eventList events = {0};
    noteEvent(registry, &events, LOOPY_CLUSTER_CONFIG_CHANGE, NULL, &cv);
    unlockAndTell(registry, &events);
    return version;
}

uint64_t loopyClusterConfigSetString(loopyClusterRegistry *registry,
                                     const char *key, const char *value,
                                     uint64_t ttlMs) {
    if (!value) {
        return 0;
    }
    return loopyClusterConfigSet(registry, key, value, strlen(value) + 1,
                                 ttlMs);
}

/* The entry of a key that has not expired, or NULL.  Under the lock. */
static const configEntry *findEntry(const loopyClusterRegistry *registry,
                                    const char *key) {
    const configEntry *entry = stemFind(registry->configData, key, strlen(key));
    return entry == STEM_NOT_FOUND ||
                   (entry->expireAt > 0 && currentTimeMs() >= entry->expireAt)
               ? NULL
               : entry;
}

const void *loopyClusterConfigGet(loopyClusterRegistry *registry,
                                  const char *key, size_t *valueLen) {
    if (!registry || !key) {
        return NULL;
    }

    const void *value = NULL;
    pthread_rwlock_rdlock(&registry->lock);
    const configEntry *entry = findEntry(registry, key);
    if (entry) {
        value = entry->value;
        if (valueLen) {
            *valueLen = entry->valueLen;
        }
    }
    pthread_rwlock_unlock(&registry->lock);
    return value;
}

void *loopyClusterConfigCopy(loopyClusterRegistry *registry, const char *key,
                             size_t *valueLen) {
    if (!registry || !key) {
        return NULL;
    }

    void *copy = NULL;
    pthread_rwlock_rdlock(&registry->lock);
    const configEntry *entry = findEntry(registry, key);
    if (entry && (copy = zmalloc(entry->valueLen))) {
        memcpy(copy, entry->value, entry->valueLen);
        if (valueLen) {
            *valueLen = entry->valueLen;
        }
    }
    pthread_rwlock_unlock(&registry->lock);
    return copy;
}

const char *loopyClusterConfigGetString(loopyClusterRegistry *registry,
                                        const char *key) {
    size_t len;
    const void *value = loopyClusterConfigGet(registry, key, &len);
    return (const char *)value;
}

bool loopyClusterConfigDelete(loopyClusterRegistry *registry, const char *key) {
    if (!registry || !key) {
        return false;
    }

    pthread_rwlock_wrlock(&registry->lock);

    void *old = NULL;
    eventList events = {0};
    const bool removed = stemRemove(registry->configData, (unsigned char *)key,
                                    strlen(key), &old);
    if (removed) {
        configEntry *entry = old;
        entry->expireAt = 0;
        const loopyConfigValue cv = entryValue(key, entry);
        noteEvent(registry, &events, LOOPY_CLUSTER_CONFIG_CHANGE, NULL, &cv);
        freeConfigEntry(entry);
    }

    unlockAndTell(registry, &events);
    return removed;
}

bool loopyClusterConfigExists(loopyClusterRegistry *registry, const char *key) {
    if (!registry || !key) {
        return false;
    }

    pthread_rwlock_rdlock(&registry->lock);
    const bool exists = findEntry(registry, key) != NULL;
    pthread_rwlock_unlock(&registry->lock);

    return exists;
}

uint64_t loopyClusterConfigVersion(loopyClusterRegistry *registry,
                                   const char *key) {
    if (!registry || !key) {
        return 0;
    }

    pthread_rwlock_rdlock(&registry->lock);

    configEntry *entry =
        stemFind(registry->configData, (unsigned char *)key, strlen(key));
    if (entry == STEM_NOT_FOUND) {
        pthread_rwlock_unlock(&registry->lock);
        return 0;
    }

    uint64_t version = entry->version;

    pthread_rwlock_unlock(&registry->lock);

    return version;
}

size_t loopyClusterConfigIterate(loopyClusterRegistry *registry,
                                 loopyClusterConfigIterFn *fn, void *userData) {
    return loopyClusterConfigIteratePrefix(registry, "", fn, userData);
}

size_t loopyClusterConfigIteratePrefix(loopyClusterRegistry *registry,
                                       const char *prefix,
                                       loopyClusterConfigIterFn *fn,
                                       void *userData) {
    if (!registry || !prefix || !fn) {
        return 0;
    }

    size_t count = 0;
    const uint64_t now = currentTimeMs();

    /* The tree's keys do not end in a zero and the callback's do. */
    char *key = NULL;
    size_t room = 0;

    pthread_rwlock_rdlock(&registry->lock);

    stemIterator iter;
    stemStart(&iter, registry->configData);
    stemSeekPrefix(&iter, prefix, strlen(prefix));
    while (stemNext(&iter)) {
        const configEntry *entry = iter.value.data;

        /* Skip expired entries */
        if (entry->expireAt > 0 && now >= entry->expireAt) {
            continue;
        }

        if (iter.keyLen >= room) {
            const size_t more = 2 * iter.keyLen + 64;
            char *grown = zrealloc(key, more);
            if (!grown) {
                break;
            }
            key = grown;
            room = more;
        }
        memcpy(key, iter.key, iter.keyLen);
        key[iter.keyLen] = '\0';

        const loopyConfigValue cv = entryValue(key, entry);
        count++;
        if (fn(key, &cv, userData) != 0) {
            break;
        }
    }
    stemStop(&iter);

    pthread_rwlock_unlock(&registry->lock);
    zfree(key);

    return count;
}

/* ====================================================================
 * Cluster Operations
 * ==================================================================== */

size_t loopyClusterProcess(loopyClusterRegistry *registry) {
    if (!registry) {
        return 0;
    }

    eventList events = {0};
    const uint64_t now = currentTimeMs();
    const uint64_t failureTimeout = registry->config.failureTimeoutMs;

    pthread_rwlock_wrlock(&registry->lock);

    /* Remove expired config entries.  An event tells the key as a string. */
    stemIterator iter;
    stemStart(&iter, registry->configData);
    while (stemNext(&iter)) {
        configEntry *entry = iter.value.data;
        if (entry->expireAt == 0 || now < entry->expireAt) {
            continue;
        }

        char *key = zmalloc(iter.keyLen + 1);
        if (!key) {
            break; /* the next call goes on with it */
        }
        memcpy(key, iter.key, iter.keyLen);
        key[iter.keyLen] = '\0';
        const loopyConfigValue cv = entryValue(key, entry);
        noteEvent(registry, &events, LOOPY_CLUSTER_CONFIG_CHANGE, NULL, &cv);
        stemRemove(registry->configData, iter.key, iter.keyLen, NULL);
        freeConfigEntry(entry);
        zfree(key);
    }
    stemStop(&iter);

    /* Mark the nodes that were not heard of for too long.  This is the clock of
     * the wall, which may be set back: then nobody is late. */
    stemStart(&iter, registry->nodes);
    while (stemNext(&iter)) {
        loopyClusterNode *node = iter.value.data;
        if (strcmp(node->nodeId, registry->localNodeId) != 0 &&
            node->state != LOOPY_NODE_FAILED && now > node->lastSeen &&
            now - node->lastSeen > failureTimeout) {
            node->state = LOOPY_NODE_FAILED;
            noteEvent(registry, &events, LOOPY_CLUSTER_NODE_FAILED, node, NULL);
        }
    }
    stemStop(&iter);

    const size_t count = events.count;
    unlockAndTell(registry, &events);
    return count;
}

uint64_t loopyClusterNow(const loopyClusterRegistry *registry) {
    (void)registry;
    return currentTimeMs();
}

/* ====================================================================
 * Utility
 * ==================================================================== */

const char *loopyNodeStateName(loopyNodeState state) {
    switch (state) {
    case LOOPY_NODE_UNKNOWN:
        return "UNKNOWN";
    case LOOPY_NODE_JOINING:
        return "JOINING";
    case LOOPY_NODE_ACTIVE:
        return "ACTIVE";
    case LOOPY_NODE_DRAINING:
        return "DRAINING";
    case LOOPY_NODE_LEAVING:
        return "LEAVING";
    case LOOPY_NODE_FAILED:
        return "FAILED";
    default:
        return "INVALID";
    }
}

const char *loopyClusterEventName(loopyClusterEventType event) {
    switch (event) {
    case LOOPY_CLUSTER_NODE_JOINED:
        return "NODE_JOINED";
    case LOOPY_CLUSTER_NODE_LEFT:
        return "NODE_LEFT";
    case LOOPY_CLUSTER_NODE_FAILED:
        return "NODE_FAILED";
    case LOOPY_CLUSTER_NODE_STATE:
        return "NODE_STATE";
    case LOOPY_CLUSTER_CONFIG_CHANGE:
        return "CONFIG_CHANGE";
    case LOOPY_CLUSTER_LEADER_CHANGE:
        return "LEADER_CHANGE";
    default:
        return "INVALID";
    }
}
