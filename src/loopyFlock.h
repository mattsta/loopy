/* loopyFlock - File Locking API
 *
 * Cross-platform file locking supporting both flock() (BSD-style) and
 * fcntl() (POSIX-style) locks for coordinating access to shared files.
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

#pragma once

#include "loopyPlatform.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h> /* For off_t, pid_t */

#ifdef __cplusplus
extern "C" {
#endif

/* ====================================================================
 * Lock Types and Modes
 * ==================================================================== */

/**
 * File lock type (compatible with both flock and fcntl).
 *
 * SHARED:    Multiple processes can hold shared locks simultaneously.
 *            Used for read access. Conflicts with exclusive locks.
 *
 * EXCLUSIVE: Only one process can hold an exclusive lock.
 *            Used for write access. Conflicts with all other locks.
 */
typedef enum loopyFlockType {
    LOOPY_FLOCK_SHARED = 1,    /* Shared/read lock (F_RDLCK, LOCK_SH) */
    LOOPY_FLOCK_EXCLUSIVE = 2, /* Exclusive/write lock (F_WRLCK, LOCK_EX) */
} loopyFlockType;

/**
 * Lock operation mode.
 *
 * BLOCKING:    Wait until lock is acquired.
 * NONBLOCKING: Return immediately if lock cannot be acquired.
 */
typedef enum loopyFlockMode {
    LOOPY_FLOCK_BLOCKING = 0,    /* Block until lock acquired */
    LOOPY_FLOCK_NONBLOCKING = 1, /* Fail immediately if unavailable */
} loopyFlockMode;

/**
 * Lock mechanism (implementation strategy).
 *
 * AUTO:  Choose best mechanism for platform (default).
 * FLOCK: Use flock() - whole-file advisory locks (simple, BSD-style).
 * FCNTL: Use fcntl() - byte-range POSIX locks (more features).
 */
typedef enum loopyFlockMechanism {
    LOOPY_FLOCK_AUTO =
        0, /* Platform default (flock on BSD/Linux, fcntl elsewhere) */
    LOOPY_FLOCK_FLOCK = 1, /* Use flock() - whole file only */
    LOOPY_FLOCK_FCNTL = 2, /* Use fcntl() - supports byte ranges */
} loopyFlockMechanism;

/* ====================================================================
 * Capability Detection
 * ==================================================================== */

/**
 * Check if flock() is available on this platform.
 *
 * @return true on Linux, macOS and the BSDs, false elsewhere
 */
bool loopyFlockHasFlock(void);

/**
 * Check if fcntl() POSIX locks are available.
 *
 * @return true (they are part of POSIX)
 */
bool loopyFlockHasFcntl(void);

/* ====================================================================
 * BSD-Style Whole-File Locks (flock)
 * ==================================================================== */

/**
 * Acquire a whole-file lock using flock().
 *
 * Simple advisory locks that lock the entire file. A lock belongs to the open
 * file description, which is what one open() makes and dup() and fork() share.
 *
 * Features:
 *  - Whole file only (no byte ranges)
 *  - Advisory (processes must cooperate)
 *  - Released by an unlock, or when the last descriptor of that open() closes
 *  - Two open() calls of the same file conflict, also within one process
 *
 * @param fd   Open file descriptor
 * @param type SHARED or EXCLUSIVE
 * @param mode BLOCKING or NONBLOCKING
 * @return true on success, false on failure (check loopyFlockGetError())
 *
 * @note In NONBLOCKING mode, returns false with errno set to EAGAIN
 *       or EWOULDBLOCK if the lock cannot be acquired immediately.
 *
 * Example:
 * @code
 *   int fd = open("data.txt", O_RDWR);
 *   if (loopyFlockLock(fd, LOOPY_FLOCK_EXCLUSIVE, LOOPY_FLOCK_BLOCKING)) {
 *       // ... exclusive access ...
 *       loopyFlockUnlock(fd);
 *   }
 * @endcode
 */
bool loopyFlockLock(int fd, loopyFlockType type, loopyFlockMode mode);

/**
 * Release a flock() whole-file lock.
 *
 * @param fd File descriptor previously locked with loopyFlockLock()
 * @return true on success, false on failure (check loopyFlockGetError())
 *
 * @note This releases the lock for all duplicates of the descriptor, those in
 *       forked children included. Closing another descriptor of the same file
 *       does not release it.
 */
bool loopyFlockUnlock(int fd);

/**
 * Try to upgrade a shared lock to exclusive (flock only).
 *
 * @param fd   File descriptor with existing shared lock
 * @param mode BLOCKING or NONBLOCKING
 * @return true on success, false on failure (check loopyFlockGetError())
 *
 * @note NOT ATOMIC: the shared lock may be released before the exclusive one is
 *       acquired, and another process may lock and change the file in between.
 *       Read again what was read under the shared lock. For the same reason the
 *       shared lock may be lost if this fails.
 */
bool loopyFlockUpgrade(int fd, loopyFlockMode mode);

/**
 * Downgrade an exclusive lock to shared (flock only).
 *
 * After it, other processes can acquire shared locks on the same file.
 *
 * @param fd File descriptor with existing exclusive lock
 * @return true on success, false on failure (check loopyFlockGetError())
 *
 * @note NOT ATOMIC, and always BLOCKING: another process may acquire an
 *       exclusive lock in between, and this then waits for it.
 */
bool loopyFlockDowngrade(int fd);

/* ====================================================================
 * POSIX Byte-Range Locks (fcntl)
 * ==================================================================== */

/**
 * Acquire a byte-range POSIX lock using fcntl().
 *
 * Advanced advisory locks with byte-range granularity. A lock belongs to the
 * process and the file, not to a file descriptor.
 *
 * Features:
 *  - Byte-range locking (lock portions of file)
 *  - Released when the process closes ANY descriptor of the file
 *  - Never conflicts within one process, and not inherited by fork()
 *  - Deadlock detection on some systems
 *
 * @param fd     Open file descriptor, open for reading for SHARED and for
 *               writing for EXCLUSIVE
 * @param type   SHARED or EXCLUSIVE
 * @param mode   BLOCKING or NONBLOCKING
 * @param offset Byte offset to start lock (0 = beginning)
 * @param length Number of bytes to lock (0 = to EOF, grows with file)
 * @return true on success, false on failure (check loopyFlockGetError())
 *
 * @warning Closing any descriptor of the file, even one opened and closed by a
 *          library that only read it, releases all locks the process has on it.
 *          Use loopyFlockLock() where that cannot be ruled out.
 *
 * Example:
 * @code
 *   // Lock first 1KB
 *   int fd = open("data.bin", O_RDWR);
 *   loopyFlockLockRange(fd, LOOPY_FLOCK_EXCLUSIVE,
 *                       LOOPY_FLOCK_BLOCKING, 0, 1024);
 *
 *   // Lock entire file including future growth
 *   loopyFlockLockRange(fd, LOOPY_FLOCK_EXCLUSIVE,
 *                       LOOPY_FLOCK_BLOCKING, 0, 0);
 * @endcode
 */
bool loopyFlockLockRange(int fd, loopyFlockType type, loopyFlockMode mode,
                         off_t offset, off_t length);

/**
 * Release a byte-range POSIX lock.
 *
 * @param fd     File descriptor
 * @param offset Start of range to unlock
 * @param length Length of range (0 = to EOF)
 * @return true on success, false on failure (check loopyFlockGetError())
 *
 * @note Can unlock a SUBSET of a locked range, which splits the lock.
 *       Example: lock 1000 bytes at 0, then unlock 500 bytes at 250: two
 *       separate locks remain, of the bytes 0-249 and 750-999.
 */
bool loopyFlockUnlockRange(int fd, off_t offset, off_t length);

/**
 * Test if a byte range can be locked (without actually locking).
 *
 * Checks whether a lock could be placed on the specified range.
 * If the range is locked by another process, returns information
 * about the conflicting lock.
 *
 * @param fd     File descriptor
 * @param type   Lock type to test
 * @param offset Start of range
 * @param length Length of range (0 = to EOF)
 * @param holder Output - PID of process holding conflicting lock (or -1), not
 *               set if the test itself failed. May be NULL
 * @return true if range can be locked, false if blocked or on failure
 *
 * @note Returns the PID of ONE blocking process if multiple are involved.
 *       Testing does NOT acquire the lock, so the result can change
 *       immediately. Locks of the calling process are not seen.
 *
 * Example:
 * @code
 *   pid_t holder = -1;
 *   if (!loopyFlockTestRange(fd, LOOPY_FLOCK_EXCLUSIVE, 0, 0, &holder)) {
 *       printf("Range locked by process %d\n", (int)holder);
 *   }
 * @endcode
 */
bool loopyFlockTestRange(int fd, loopyFlockType type, off_t offset,
                         off_t length, pid_t *holder);

/* ====================================================================
 * Unified High-Level API
 * ==================================================================== */

/**
 * Opaque lock handle for high-level API.
 *
 * Tracks lock state and supports both flock and fcntl mechanisms.
 */
typedef struct loopyFlock loopyFlock;

/**
 * Lock configuration.
 */
typedef struct loopyFlockConfig {
    loopyFlockMechanism mechanism; /* AUTO, FLOCK, or FCNTL */
    loopyFlockType type;           /* SHARED or EXCLUSIVE */
    loopyFlockMode mode;           /* BLOCKING or NONBLOCKING */
    off_t offset;                  /* Byte offset (fcntl only, 0 = start) */
    off_t length;                  /* Byte length (fcntl only, 0 = EOF) */
} loopyFlockConfig;

/**
 * Default configuration (AUTO mechanism, BLOCKING mode).
 */
#define LOOPY_FLOCK_CONFIG_DEFAULT                                             \
    {                                                                          \
        .mechanism = LOOPY_FLOCK_AUTO,                                         \
        .type = LOOPY_FLOCK_EXCLUSIVE,                                         \
        .mode = LOOPY_FLOCK_BLOCKING,                                          \
        .offset = 0,                                                           \
        .length = 0,                                                           \
    }

/**
 * Initialize a flock config with default values.
 *
 * @param config Config struct to initialize (must not be NULL)
 */
void loopyFlockConfigInit(loopyFlockConfig *config);

/**
 * Create and acquire a file lock.
 *
 * High-level interface that manages lock lifecycle and mechanism selection.
 *
 * @param fd     Open file descriptor. It stays the caller's, to be closed after
 *               loopyFlockFree()
 * @param config Lock configuration (or NULL for defaults)
 * @return Lock handle on success, NULL on failure (check loopyFlockGetError())
 *
 * @note With FLOCK, and with AUTO where that means FLOCK, offset and length are
 *       ignored: the whole file is locked.
 *
 * Example:
 * @code
 *   // Exclusive whole-file lock
 *   int fd = open("data.txt", O_RDWR);
 *   loopyFlockConfig cfg = LOOPY_FLOCK_CONFIG_DEFAULT;
 *   loopyFlock *lock = loopyFlockNew(fd, &cfg);
 *   if (lock) {
 *       // ... critical section ...
 *       loopyFlockFree(lock);
 *   }
 *
 *   // Shared lock on first 4KB
 *   loopyFlockConfig range = {
 *       .mechanism = LOOPY_FLOCK_FCNTL,
 *       .type = LOOPY_FLOCK_SHARED,
 *       .mode = LOOPY_FLOCK_NONBLOCKING,
 *       .offset = 0,
 *       .length = 4096
 *   };
 *   loopyFlock *rangeLock = loopyFlockNew(fd, &range);
 * @endcode
 */
loopyFlock *loopyFlockNew(int fd, const loopyFlockConfig *config);

/**
 * Release and free a file lock.
 *
 * Automatically unlocks and deallocates the lock handle.
 *
 * @param lock Lock handle from loopyFlockNew() (NULL is ignored)
 */
void loopyFlockFree(loopyFlock *lock);

/**
 * Get the file descriptor associated with a lock.
 *
 * @param lock Lock handle
 * @return File descriptor, or -1 if lock is NULL
 */
int loopyFlockGetFd(const loopyFlock *lock);

/**
 * Get the lock type.
 *
 * @param lock Lock handle
 * @return SHARED or EXCLUSIVE (EXCLUSIVE if lock is NULL)
 */
loopyFlockType loopyFlockGetType(const loopyFlock *lock);

/**
 * Get the lock mechanism being used.
 *
 * @param lock Lock handle
 * @return FLOCK or FCNTL (AUTO only if lock is NULL)
 */
loopyFlockMechanism loopyFlockGetMechanism(const loopyFlock *lock);

/**
 * Get the locked byte range (fcntl locks only).
 *
 * @param lock   Lock handle
 * @param offset Output - start offset, or NULL
 * @param length Output - length (0 = to EOF), or NULL
 * @return true if lock uses fcntl with byte range, false for flock or if lock
 *         is NULL
 */
bool loopyFlockGetRange(const loopyFlock *lock, off_t *offset, off_t *length);

/**
 * Check if a handle holds a lock.
 *
 * This is what the handle knows. It does not notice a lock that was released
 * behind its back, by closing the descriptor or by loopyFlockUnlock().
 *
 * @param lock Lock handle
 * @return true if lock is active, false if lock is NULL
 */
bool loopyFlockIsLocked(const loopyFlock *lock);

/* ====================================================================
 * Lock File Pattern
 * ==================================================================== */

/**
 * Create and lock a lock file (common Unix pattern).
 *
 * Creates a lock file at the specified path and acquires an exclusive
 * lock. Typically used for single-instance enforcement.
 *
 * @param path Path to lock file (e.g., "/var/run/myapp.lock")
 * @param mode BLOCKING or NONBLOCKING
 * @return Lock handle on success, NULL if already locked or on error (check
 *         loopyFlockGetError())
 *
 * @note Free it with loopyFlockFreeLockfile(), which also removes the file.
 *
 * Example (single-instance enforcement):
 * @code
 *   loopyFlock *lock = loopyFlockNewLockfile("/var/run/myapp.lock",
 *                                            LOOPY_FLOCK_NONBLOCKING);
 *   if (!lock) {
 *       fprintf(stderr, "Another instance is running\n");
 *       exit(1);
 *   }
 *   // ... application runs ...
 *   loopyFlockFreeLockfile(lock);  // Removes lock file
 * @endcode
 */
loopyFlock *loopyFlockNewLockfile(const char *path, loopyFlockMode mode);

/**
 * Release and remove a lock file.
 *
 * Unlocks and deletes the lock file created by loopyFlockNewLockfile().
 *
 * @param lock Lock handle from loopyFlockNewLockfile() (NULL is ignored)
 */
void loopyFlockFreeLockfile(loopyFlock *lock);

/* ====================================================================
 * Error Handling
 * ==================================================================== */

/**
 * Get a human-readable error message for the last lock operation.
 *
 * @return Error message string, or NULL if no error
 *
 * @note Message is valid until next lock operation on same thread.
 */
const char *loopyFlockGetError(void);

#ifdef __cplusplus
}
#endif
