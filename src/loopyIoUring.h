/* loopyIoUring.h - operations carried by io_uring (Linux)
 *
 * Copyright 2024 Matt Stancliff <matt@genges.com>
 *
 * Licensed under the Apache License, Version 2.0
 *
 * A loop built with USE_IOURING hands operations to the kernel and calls back
 * when they are done.  Which descriptors are ready is asked of epoll as ever,
 * so everything else in loopy works the same with and without this.
 *
 * WHAT HOLDS FOR EVERY OPERATION
 *
 * - It returns an id, or 0 with errno set and NOTHING submitted: ENOSYS (this
 *   loop has no ring), EOPNOTSUPP (this kernel has no such operation), EAGAIN
 *   or ENOMEM (no room now), ECANCELED (the loop is being deleted), EINVAL.
 *   After an id was returned the operation is never reported as not submitted.
 *   One that the kernel has, but not in the form asked for, calls back with
 *   -EINVAL: where a later Linux is named below, that is for the form.
 * - The callback gets what the system call would return, or -errno.  It runs in
 *   the loop's thread, and may submit, cancel and delete the loop.  It may be
 *   NULL.
 * - What a pointer leads to must stay until the callback: data, paths, iovecs
 *   and message headers.  The exceptions are named: an address given to Bind,
 *   Connect and Sendto is copied, and so is the array of pieces given to
 *   SendBundle (but not the bytes the pieces lead to).
 * - An operation goes to the kernel with the loop's next turn.  Only the loop's
 *   thread may submit.
 * - Deleting a loop ends its operations and waits for them.  Their callbacks
 * run, with -ECANCELED unless they were done, and nothing is written to the
 *   caller's memory after that.  -EIO says that the kernel, out of memory, lost
 *   what became of one.  (Before Linux 6.0 such a loop cannot be deleted: it
 *   waits, since the kernel may still have the memory.)
 * - The operations are of the process that made the loop.  A forked child's
 * copy of the loop goes on without a ring: nothing can be submitted there, and
 * what its parent had submitted never calls back in the child, nor when the
 * child deletes the loop.  A process that goes on as its own child forks first.
 *
 * Operations with 'Multishot' in their name call back many times.  They go on
 * until loopyIoUringActive() is false in the callback; then submit again.
 */

#ifndef LOOPY_IOURING_H
#define LOOPY_IOURING_H

#include "loopy.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <sys/wait.h>

struct epoll_event;
struct statx;

/* The operations, with the kernel's numbers */
typedef enum loopyIoUringOperation {
    LOOPY_IOURING_READV = 1,
    LOOPY_IOURING_WRITEV = 2,
    LOOPY_IOURING_FSYNC = 3,
    LOOPY_IOURING_READ_FIXED = 4,
    LOOPY_IOURING_WRITE_FIXED = 5,
    LOOPY_IOURING_POLL_ADD = 6,
    LOOPY_IOURING_POLL_REMOVE = 7,
    LOOPY_IOURING_SYNC_FILE_RANGE = 8,
    LOOPY_IOURING_SENDMSG = 9,
    LOOPY_IOURING_RECVMSG = 10,
    LOOPY_IOURING_TIMEOUT = 11,
    LOOPY_IOURING_TIMEOUT_REMOVE = 12,
    LOOPY_IOURING_ACCEPT = 13,
    LOOPY_IOURING_ASYNC_CANCEL = 14,
    LOOPY_IOURING_LINK_TIMEOUT = 15,
    LOOPY_IOURING_CONNECT = 16,
    LOOPY_IOURING_FALLOCATE = 17,
    LOOPY_IOURING_OPENAT = 18,
    LOOPY_IOURING_CLOSE = 19,
    LOOPY_IOURING_STATX = 21,
    LOOPY_IOURING_READ = 22,
    LOOPY_IOURING_WRITE = 23,
    LOOPY_IOURING_FADVISE = 24,
    LOOPY_IOURING_MADVISE = 25,
    LOOPY_IOURING_SEND = 26,
    LOOPY_IOURING_RECV = 27,
    LOOPY_IOURING_EPOLL_CTL = 29,
    LOOPY_IOURING_SPLICE = 30,
    LOOPY_IOURING_TEE = 33,
    LOOPY_IOURING_SHUTDOWN = 34,
    LOOPY_IOURING_RENAMEAT = 35,
    LOOPY_IOURING_UNLINKAT = 36,
    LOOPY_IOURING_MKDIRAT = 37,
    LOOPY_IOURING_SYMLINKAT = 38,
    LOOPY_IOURING_LINKAT = 39,
    LOOPY_IOURING_FSETXATTR = 41,
    LOOPY_IOURING_SETXATTR = 42,
    LOOPY_IOURING_FGETXATTR = 43,
    LOOPY_IOURING_GETXATTR = 44,
    LOOPY_IOURING_SOCKET = 45,
    LOOPY_IOURING_SEND_ZC = 47,
    LOOPY_IOURING_SENDMSG_ZC = 48,
    LOOPY_IOURING_READ_MULTISHOT = 49,
    LOOPY_IOURING_WAITID = 50,
    LOOPY_IOURING_FUTEX_WAIT = 51,
    LOOPY_IOURING_FUTEX_WAKE = 52,
    LOOPY_IOURING_FUTEX_WAITV = 53,
    LOOPY_IOURING_FIXED_FD_INSTALL = 54,
    LOOPY_IOURING_FTRUNCATE = 55,
    LOOPY_IOURING_BIND = 56,
    LOOPY_IOURING_LISTEN = 57,
    LOOPY_IOURING_EPOLL_WAIT = 59,
    LOOPY_IOURING_PIPE = 62,
    LOOPY_IOURING_OPERATIONS /* one more than the last */
} loopyIoUringOperation;

/**
 * Called when an operation is done, or each time a multishot one has something.
 *
 * Runs in the loop's thread, and may submit, cancel and delete the loop.
 *
 * @param userData What was given with the operation
 * @param result What the system call would return, or -errno
 */
typedef void loopyIoUringCallback(void *userData, int32_t result);

/* ====================================================================
 * Asking, ending, changing
 * ==================================================================== */

/**
 * Whether this loop can do an operation.
 *
 * The kernel was asked which operations it has when the loop was made. Whether
 * it knows a later form of one, such as multishot, this does not say.
 *
 * @param l The event loop
 * @param op The operation
 * @return true if it can, false if not or if this loop has no ring
 */
bool loopyIoUringSupports(const loopyLoop *l, loopyIoUringOperation op);

/**
 * Whether an operation will call back again.
 *
 * In the callback of a multishot operation, false says that this was the last
 * call: submit again to go on.
 *
 * @param l The event loop
 * @param id The operation's id
 * @return true if it is under way, false if it is done or never was
 */
bool loopyIoUringActive(const loopyLoop *l, uint64_t id);

/**
 * Ask an operation to end.
 *
 * Its callback comes as always, with -ECANCELED or with what it had done.
 *
 * @param l The event loop
 * @param id The operation's id
 * @return true if it was asked, false if it is not under way or there is no
 *         room to ask now
 * @see loopyIoUringCancelFd()
 */
bool loopyIoUringCancel(loopyLoop *l, uint64_t id);

/**
 * Ask all operations on a descriptor to end: Linux 5.19.
 *
 * Do so before closing it, since they keep the file open. Their callbacks come
 * as always, with -ECANCELED or with what they had done.
 *
 * @param l The event loop
 * @param fd The descriptor
 * @return true if they were asked, also if there are none; false with errno
 *         EOPNOTSUPP if this kernel cannot, ENOSYS if this loop has no ring,
 *         or if there is no room to ask now
 * @see loopyIoUringCancel()
 */
bool loopyIoUringCancelFd(loopyLoop *l, int fd);

/**
 * Call back with -ETIME after some time, or at a time.
 *
 * @param l The event loop
 * @param nanoseconds How long from now, or if absolute, when
 * @param absolute Whether it is a time by CLOCK_MONOTONIC
 * @param cb Called when the time is over, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 * @see loopyIoUringTimeoutUpdate()
 */
uint64_t loopyIoUringTimeout(loopyLoop *l, uint64_t nanoseconds, bool absolute,
                             loopyIoUringCallback *cb, void *userData);

/**
 * Change when a timeout ends: Linux 5.11.
 *
 * @param l The event loop
 * @param id The id from loopyIoUringTimeout()
 * @param nanoseconds How long from now, or if absolute, when
 * @param absolute Whether it is a time by CLOCK_MONOTONIC
 * @return true if it was asked, false if the timeout is not under way, or with
 *         errno set: EOPNOTSUPP if this kernel cannot
 */
bool loopyIoUringTimeoutUpdate(loopyLoop *l, uint64_t id, uint64_t nanoseconds,
                               bool absolute);

/**
 * Call back each time a descriptor has events: Linux 5.13.
 *
 * The callback gets the events that came, as poll(2) names them.
 *
 * @param l The event loop
 * @param fd The descriptor
 * @param events What to wait for: POLLIN, POLLOUT, ...
 * @param cb Called each time some come, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 * @see loopyIoUringPollUpdate()
 */
uint64_t loopyIoUringPollMultishot(loopyLoop *l, int fd, uint32_t events,
                                   loopyIoUringCallback *cb, void *userData);

/**
 * Change the events that a poll waits for: Linux 5.13.
 *
 * @param l The event loop
 * @param id The id from loopyIoUringPollMultishot()
 * @param events What to wait for from now on, in place of what it was
 * @return true if it was asked, false if the poll is not under way or there is
 *         no room to ask now, or with errno EOPNOTSUPP if this kernel cannot
 */
bool loopyIoUringPollUpdate(loopyLoop *l, uint64_t id, uint32_t events);

/* ====================================================================
 * Files.  An offset of -1 is the file's own position.
 * ==================================================================== */

/**
 * Read from a file, as pread(2).
 *
 * The callback gets how many bytes were read, 0 at the end of the file.
 *
 * @param l The event loop
 * @param fd The file
 * @param buf Where to read to: must stay until the callback
 * @param len The most bytes to read; one operation moves 0x7ffff000 at most
 * @param offset Where in the file, or -1 for its own position
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringRead(loopyLoop *l, int fd, void *buf, size_t len,
                          off_t offset, loopyIoUringCallback *cb,
                          void *userData);

/**
 * Write to a file, as pwrite(2).
 *
 * The callback gets how many bytes were written, which may be fewer than asked.
 *
 * @param l The event loop
 * @param fd The file
 * @param buf What to write: must stay until the callback
 * @param len How many bytes; one operation moves 0x7ffff000 at most
 * @param offset Where in the file, or -1 for its own position
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringWrite(loopyLoop *l, int fd, const void *buf, size_t len,
                           off_t offset, loopyIoUringCallback *cb,
                           void *userData);

/**
 * Read from a file into several pieces of memory, as preadv(2).
 *
 * The callback gets how many bytes were read, 0 at the end of the file.
 *
 * @param l The event loop
 * @param fd The file
 * @param iov The pieces: they and this array must stay until the callback
 * @param count How many pieces
 * @param offset Where in the file, or -1 for its own position
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringReadv(loopyLoop *l, int fd, const struct iovec *iov,
                           uint32_t count, off_t offset,
                           loopyIoUringCallback *cb, void *userData);

/**
 * Write several pieces of memory to a file, as pwritev(2).
 *
 * The callback gets how many bytes were written, which may be fewer than all.
 *
 * @param l The event loop
 * @param fd The file
 * @param iov The pieces: they and this array must stay until the callback
 * @param count How many pieces
 * @param offset Where in the file, or -1 for its own position
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringWritev(loopyLoop *l, int fd, const struct iovec *iov,
                            uint32_t count, off_t offset,
                            loopyIoUringCallback *cb, void *userData);

/**
 * Open a file, as openat(2).
 *
 * The callback gets the new descriptor.
 *
 * @param l The event loop
 * @param dirfd The directory a relative path starts at, or AT_FDCWD
 * @param path The path: must stay until the callback
 * @param flags O_RDONLY, O_CREAT, ...
 * @param mode The permissions of a file that is created
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 * @see loopyIoUringOpenatDirect()
 */
uint64_t loopyIoUringOpenat(loopyLoop *l, int dirfd, const char *path,
                            int flags, mode_t mode, loopyIoUringCallback *cb,
                            void *userData);

/**
 * Close a descriptor, as close(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param fd The descriptor
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 * @note Operations under way on it keep the file open: end them first, with
 *       loopyIoUringCancelFd()
 */
uint64_t loopyIoUringClose(loopyLoop *l, int fd, loopyIoUringCallback *cb,
                           void *userData);

/**
 * Bring a file to the disk, as fsync(2) or fdatasync(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param fd The file
 * @param datasync Whether to leave out metadata that reading does not need
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 * @note Writes that are not done when this is submitted may be left out: call
 *       it from their callbacks, or use a chain
 */
uint64_t loopyIoUringFsync(loopyLoop *l, int fd, bool datasync,
                           loopyIoUringCallback *cb, void *userData);

/**
 * Bring a part of a file to the disk, as sync_file_range(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param fd The file
 * @param offset Where the part starts
 * @param len Its length; 0, or more than 32 bits hold, is to the end of the
 *            file
 * @param flags SYNC_FILE_RANGE_WRITE, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringSyncFileRange(loopyLoop *l, int fd, off_t offset,
                                   off_t len, uint32_t flags,
                                   loopyIoUringCallback *cb, void *userData);

/**
 * Allocate or free the space of a part of a file, as fallocate(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param fd The file
 * @param mode 0 to allocate, or FALLOC_FL_PUNCH_HOLE, ...
 * @param offset Where the part starts
 * @param len Its length
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringFallocate(loopyLoop *l, int fd, int mode, off_t offset,
                               off_t len, loopyIoUringCallback *cb,
                               void *userData);

/**
 * Set the length of a file, as ftruncate(2): Linux 6.9.
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param fd The file
 * @param length Its new length
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringFtruncate(loopyLoop *l, int fd, off_t length,
                               loopyIoUringCallback *cb, void *userData);

/**
 * Tell how a part of a file will be used, as posix_fadvise(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param fd The file
 * @param offset Where the part starts
 * @param len Its length, or 0 for all that follows
 * @param advice POSIX_FADV_SEQUENTIAL, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringFadvise(loopyLoop *l, int fd, off_t offset, off_t len,
                             int advice, loopyIoUringCallback *cb,
                             void *userData);

/**
 * Tell how memory will be used, as madvise(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param addr Where the memory starts: at a page
 * @param len Its length
 * @param advice MADV_WILLNEED, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringMadvise(loopyLoop *l, void *addr, size_t len, int advice,
                             loopyIoUringCallback *cb, void *userData);

/**
 * Get what the file system knows of a file, as statx(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param dirfd The directory a relative path starts at, or AT_FDCWD
 * @param path The path: must stay until the callback
 * @param flags AT_SYMLINK_NOFOLLOW, ...
 * @param mask What to get: STATX_SIZE, ...
 * @param out Where to put it: must stay until the callback
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringStatx(loopyLoop *l, int dirfd, const char *path, int flags,
                           uint32_t mask, struct statx *out,
                           loopyIoUringCallback *cb, void *userData);

/**
 * Rename a file, as renameat2(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param olddirfd The directory a relative oldpath starts at, or AT_FDCWD
 * @param oldpath Its path now: must stay until the callback
 * @param newdirfd The directory a relative newpath starts at, or AT_FDCWD
 * @param newpath Its new path: must stay until the callback
 * @param flags 0, or RENAME_NOREPLACE, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringRenameat(loopyLoop *l, int olddirfd, const char *oldpath,
                              int newdirfd, const char *newpath, uint32_t flags,
                              loopyIoUringCallback *cb, void *userData);

/**
 * Remove a file or a directory, as unlinkat(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param dirfd The directory a relative path starts at, or AT_FDCWD
 * @param path The path: must stay until the callback
 * @param flags 0, or AT_REMOVEDIR for a directory
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringUnlinkat(loopyLoop *l, int dirfd, const char *path,
                              int flags, loopyIoUringCallback *cb,
                              void *userData);

/**
 * Make a directory, as mkdirat(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param dirfd The directory a relative path starts at, or AT_FDCWD
 * @param path The path: must stay until the callback
 * @param mode The permissions of the new directory
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringMkdirat(loopyLoop *l, int dirfd, const char *path,
                             mode_t mode, loopyIoUringCallback *cb,
                             void *userData);

/**
 * Make a symbolic link, as symlinkat(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param target What the link says: must stay until the callback
 * @param newdirfd The directory a relative linkpath starts at, or AT_FDCWD
 * @param linkpath The path of the link: must stay until the callback
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringSymlinkat(loopyLoop *l, const char *target, int newdirfd,
                               const char *linkpath, loopyIoUringCallback *cb,
                               void *userData);

/**
 * Give a file one more name, as linkat(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param olddirfd The directory a relative oldpath starts at, or AT_FDCWD
 * @param oldpath A path it has: must stay until the callback
 * @param newdirfd The directory a relative newpath starts at, or AT_FDCWD
 * @param newpath The new path: must stay until the callback
 * @param flags 0, or AT_SYMLINK_FOLLOW, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringLinkat(loopyLoop *l, int olddirfd, const char *oldpath,
                            int newdirfd, const char *newpath, int flags,
                            loopyIoUringCallback *cb, void *userData);

/**
 * Set an extended attribute by path, as setxattr(2): Linux 5.19.
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param path The file: must stay until the callback
 * @param name The attribute, with its namespace: must stay until the callback
 * @param value Its value: must stay until the callback
 * @param size The size of the value
 * @param flags 0, or XATTR_CREATE or XATTR_REPLACE
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringSetxattr(loopyLoop *l, const char *path, const char *name,
                              const void *value, size_t size, int flags,
                              loopyIoUringCallback *cb, void *userData);

/**
 * Set an extended attribute by descriptor, as fsetxattr(2): Linux 5.19.
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param fd The file
 * @param name The attribute, with its namespace: must stay until the callback
 * @param value Its value: must stay until the callback
 * @param size The size of the value
 * @param flags 0, or XATTR_CREATE or XATTR_REPLACE
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringFsetxattr(loopyLoop *l, int fd, const char *name,
                               const void *value, size_t size, int flags,
                               loopyIoUringCallback *cb, void *userData);

/**
 * Get an extended attribute by path, as getxattr(2): Linux 5.19.
 *
 * The callback gets the size of the value.
 *
 * @param l The event loop
 * @param path The file: must stay until the callback
 * @param name The attribute, with its namespace: must stay until the callback
 * @param value Where to put its value: must stay until the callback
 * @param size The room there, or 0 to ask only for the size
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringGetxattr(loopyLoop *l, const char *path, const char *name,
                              void *value, size_t size,
                              loopyIoUringCallback *cb, void *userData);

/**
 * Get an extended attribute by descriptor, as fgetxattr(2): Linux 5.19.
 *
 * The callback gets the size of the value.
 *
 * @param l The event loop
 * @param fd The file
 * @param name The attribute, with its namespace: must stay until the callback
 * @param value Where to put its value: must stay until the callback
 * @param size The room there, or 0 to ask only for the size
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringFgetxattr(loopyLoop *l, int fd, const char *name,
                               void *value, size_t size,
                               loopyIoUringCallback *cb, void *userData);

/**
 * Move bytes from one descriptor to another, as splice(2).
 *
 * One of the two must be a pipe. The callback gets how many bytes were moved, 0
 * at the end of the input.
 *
 * @param l The event loop
 * @param fdIn Where to take from
 * @param offIn The offset there, -1 for a pipe
 * @param fdOut Where to move to
 * @param offOut The offset there, -1 for a pipe
 * @param len The most bytes to move
 * @param flags 0, or SPLICE_F_MORE, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringSplice(loopyLoop *l, int fdIn, off_t offIn, int fdOut,
                            off_t offOut, size_t len, uint32_t flags,
                            loopyIoUringCallback *cb, void *userData);

/**
 * Copy bytes from one pipe to another, as tee(2).
 *
 * The bytes stay in the first pipe. The callback gets how many were copied.
 *
 * @param l The event loop
 * @param fdIn The pipe to copy from
 * @param fdOut The pipe to copy to
 * @param len The most bytes to copy
 * @param flags 0, or SPLICE_F_NONBLOCK, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringTee(loopyLoop *l, int fdIn, int fdOut, size_t len,
                         uint32_t flags, loopyIoUringCallback *cb,
                         void *userData);

/**
 * Make a pipe, as pipe2(2): Linux 6.16.
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param pipefds Where to put the ends, to read and to write: must stay until
 *                the callback
 * @param flags 0, or O_CLOEXEC, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringPipe(loopyLoop *l, int pipefds[2], int flags,
                          loopyIoUringCallback *cb, void *userData);

/* ====================================================================
 * Memory and files the kernel knows beforehand
 *
 * Registered memory is not looked up for each operation, and a registered file
 * is a slot in the ring's own table, not a descriptor of the process.
 * ==================================================================== */

/**
 * Register a set of buffers, for ReadFixed and WriteFixed.
 *
 * There is one set at a time. The memory must stay until it is unregistered.
 *
 * @param l The event loop
 * @param buffers The buffers; this array is copied
 * @param count How many
 * @return true if they are registered, false with errno set: EBUSY if there is
 *         a set already, ENOSYS if this loop has no ring
 * @see loopyIoUringUnregisterBuffers()
 */
bool loopyIoUringRegisterBuffers(loopyLoop *l, const struct iovec *buffers,
                                 uint32_t count);

/**
 * Unregister the set of buffers.
 *
 * @param l The event loop
 * @return true if there was one and it is gone, false if not
 */
bool loopyIoUringUnregisterBuffers(loopyLoop *l);

/**
 * Read from a file into a registered buffer.
 *
 * The bytes go to the start of the buffer. The callback gets how many were
 * read, 0 at the end of the file.
 *
 * @param l The event loop
 * @param fd The file
 * @param buffer The number of the buffer in the set
 * @param len The most bytes to read, at most the size of the buffer
 * @param offset Where in the file, or -1 for its own position
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set: EINVAL if there is no such
 *         buffer or it is smaller
 * @see loopyIoUringRegisterBuffers()
 */
uint64_t loopyIoUringReadFixed(loopyLoop *l, int fd, uint32_t buffer,
                               size_t len, off_t offset,
                               loopyIoUringCallback *cb, void *userData);

/**
 * Write from a registered buffer to a file.
 *
 * The bytes come from the start of the buffer. The callback gets how many were
 * written.
 *
 * @param l The event loop
 * @param fd The file
 * @param buffer The number of the buffer in the set
 * @param len How many bytes, at most the size of the buffer
 * @param offset Where in the file, or -1 for its own position
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set: EINVAL if there is no such
 *         buffer or it is smaller
 * @see loopyIoUringRegisterBuffers()
 */
uint64_t loopyIoUringWriteFixed(loopyLoop *l, int fd, uint32_t buffer,
                                size_t len, off_t offset,
                                loopyIoUringCallback *cb, void *userData);

/**
 * Register a table of files, one in each slot.
 *
 * There is one table at a time. The kernel holds the files: the descriptors may
 * be closed.
 *
 * @param l The event loop
 * @param files The descriptors; -1 is an empty slot, for loopyIoUringSetFile()
 *              or a Direct operation
 * @param count How many slots
 * @return true if they are registered, false with errno set: EBUSY if there is
 *         a table already, ENOSYS if this loop has no ring
 * @see loopyIoUringUnregisterFiles()
 */
bool loopyIoUringRegisterFiles(loopyLoop *l, const int *files, uint32_t count);

/**
 * Put a file into a slot, in place of what is there.
 *
 * @param l The event loop
 * @param slot The slot
 * @param fd The file's descriptor, or -1 to empty the slot
 * @return true if it was done, false with errno set: EINVAL if there is no such
 *         slot
 */
bool loopyIoUringSetFile(loopyLoop *l, uint32_t slot, int fd);

/**
 * Unregister the table of files, and let go of those in it.
 *
 * @param l The event loop
 * @return true if there was one and it is gone, false if not
 */
bool loopyIoUringUnregisterFiles(loopyLoop *l);

/**
 * Read from a registered file.
 *
 * The callback gets how many bytes were read, 0 at the end of the file.
 *
 * @param l The event loop
 * @param slot The file's slot
 * @param buf Where to read to: must stay until the callback
 * @param len The most bytes to read; one operation moves 0x7ffff000 at most
 * @param offset Where in the file, or -1 for its own position
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringReadFixedFile(loopyLoop *l, uint32_t slot, void *buf,
                                   size_t len, off_t offset,
                                   loopyIoUringCallback *cb, void *userData);

/**
 * Write to a registered file.
 *
 * The callback gets how many bytes were written, which may be fewer than asked.
 *
 * @param l The event loop
 * @param slot The file's slot
 * @param buf What to write: must stay until the callback
 * @param len How many bytes; one operation moves 0x7ffff000 at most
 * @param offset Where in the file, or -1 for its own position
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringWriteFixedFile(loopyLoop *l, uint32_t slot,
                                    const void *buf, size_t len, off_t offset,
                                    loopyIoUringCallback *cb, void *userData);

/* Direct operations open into a slot.  Given a slot they result in 0; given
 * this (Linux 5.19), in the slot the kernel chose. */
#define LOOPY_IOURING_ANY_SLOT UINT32_MAX

/**
 * Open a file into a slot, with no descriptor.
 *
 * The callback gets 0, or for LOOPY_IOURING_ANY_SLOT the slot.
 *
 * @param l The event loop
 * @param dirfd The directory a relative path starts at, or AT_FDCWD
 * @param path The path: must stay until the callback
 * @param flags O_RDONLY, O_CREAT, ...; O_CLOEXEC is ignored, since a slot is
 *              never inherited
 * @param mode The permissions of a file that is created
 * @param slot The slot, or LOOPY_IOURING_ANY_SLOT
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 * @see loopyIoUringRegisterFiles()
 */
uint64_t loopyIoUringOpenatDirect(loopyLoop *l, int dirfd, const char *path,
                                  int flags, mode_t mode, uint32_t slot,
                                  loopyIoUringCallback *cb, void *userData);

/**
 * Close the file in a slot, and empty it.
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param slot The slot
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringCloseDirect(loopyLoop *l, uint32_t slot,
                                 loopyIoUringCallback *cb, void *userData);

/**
 * Make an ordinary descriptor of the file in a slot: Linux 6.8.
 *
 * The callback gets the descriptor, which is close-on-exec. The file stays in
 * the slot as well.
 *
 * @param l The event loop
 * @param slot The slot
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringFixedFdInstall(loopyLoop *l, uint32_t slot,
                                    loopyIoUringCallback *cb, void *userData);

/* ====================================================================
 * Processes, futexes, other epoll sets
 * ==================================================================== */

/**
 * Wait for a child process to change state, as waitid(2): Linux 6.7.
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param idtype What the id is of: P_PID, P_PGID, P_PIDFD, P_ALL
 * @param id Which process or group
 * @param info Where to put what happened, or NULL: must stay until the callback
 * @param options WEXITED, WSTOPPED, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringWaitid(loopyLoop *l, idtype_t idtype, id_t id,
                            siginfo_t *info, int options,
                            loopyIoUringCallback *cb, void *userData);

/* futex2, Linux 6.7.  Words of 32 bits; 'flags' is 0 or PRIVATE. */
enum {
    LOOPY_IOURING_FUTEX_U32 = 2,       /* the size, for FutexWaitv */
    LOOPY_IOURING_FUTEX_PRIVATE = 128, /* shared with no other process */
};

/**
 * Wait until a futex is woken: Linux 6.7.
 *
 * The callback gets 0 when it was woken, -EAGAIN if the word is not 'value'.
 *
 * @param l The event loop
 * @param word The futex: must stay until the callback
 * @param value What the word must be for the wait to start
 * @param flags 0, or LOOPY_IOURING_FUTEX_PRIVATE
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringFutexWait(loopyLoop *l, const uint32_t *word,
                               uint32_t value, uint32_t flags,
                               loopyIoUringCallback *cb, void *userData);

/**
 * Wake those who wait for a futex: Linux 6.7.
 *
 * The callback gets how many were woken.
 *
 * @param l The event loop
 * @param word The futex: must stay until the callback
 * @param most The most to wake
 * @param flags 0, or LOOPY_IOURING_FUTEX_PRIVATE, as those who wait gave
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringFutexWake(loopyLoop *l, const uint32_t *word,
                               uint32_t most, uint32_t flags,
                               loopyIoUringCallback *cb, void *userData);

/* struct futex_waitv */
typedef struct loopyIoUringFutex {
    uint64_t value;
    uint64_t word;  /* its address */
    uint32_t flags; /* LOOPY_IOURING_FUTEX_U32, and PRIVATE if so */
    uint32_t reserved;
} loopyIoUringFutex;

/**
 * Wait until one of several futexes is woken: Linux 6.7.
 *
 * The callback gets the number of the one that was woken.
 *
 * @param l The event loop
 * @param futexes The futexes: they and this array must stay until the callback
 * @param count How many, at most 128
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringFutexWaitv(loopyLoop *l, const loopyIoUringFutex *futexes,
                                uint32_t count, loopyIoUringCallback *cb,
                                void *userData);

/**
 * Change an epoll set, as epoll_ctl(2).
 *
 * The callback gets 0. The set is one of the caller's, not the loop's own.
 *
 * @param l The event loop
 * @param epfd The epoll set
 * @param op EPOLL_CTL_ADD, EPOLL_CTL_MOD or EPOLL_CTL_DEL
 * @param fd The descriptor to add, change or remove
 * @param event What to wait for: must stay until the callback. NULL for
 *              EPOLL_CTL_DEL
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringEpollCtl(loopyLoop *l, int epfd, int op, int fd,
                              const struct epoll_event *event,
                              loopyIoUringCallback *cb, void *userData);

/**
 * Wait until an epoll set has events, as epoll_wait(2): Linux 6.15.
 *
 * The callback gets how many there are, at least one.
 *
 * @param l The event loop
 * @param epfd The epoll set
 * @param events Where to put them: must stay until the callback
 * @param most How many have room there
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringEpollWait(loopyLoop *l, int epfd,
                               struct epoll_event *events, uint32_t most,
                               loopyIoUringCallback *cb, void *userData);

/* ====================================================================
 * Chains: each operation starts when the one before it is done
 *
 * With SOFT a failure (or a short read or write) ends the chain, and those
 * behind it get -ECANCELED; with HARD they go on.  Each returns false with
 * errno EINVAL when the chain is full (256) or, like Submit and Free, is given
 * NULL.
 * ==================================================================== */

typedef struct loopyIoUringLinkChain loopyIoUringLinkChain;
typedef enum loopyIoUringLinkMode {
    LOOPY_IOURING_LINK_SOFT = 0,
    LOOPY_IOURING_LINK_HARD = 1
} loopyIoUringLinkMode;

/**
 * Start a chain of operations.
 *
 * Nothing goes to the kernel before loopyIoUringLinkChainSubmit().
 *
 * @param l The event loop
 * @param mode Whether a failure ends the chain (SOFT) or not (HARD)
 * @return The empty chain, or NULL: with errno ENOSYS if this loop has no ring,
 *         or on out of memory
 *
 * Example, a write that is on the disk when onSaved is called with 0:
 * @code
 * loopyIoUringLinkChain *chain =
 *     loopyIoUringLinkChainNew(l, LOOPY_IOURING_LINK_SOFT);
 * loopyIoUringLinkChainWrite(chain, fd, data, len, 0, NULL, NULL);
 * loopyIoUringLinkChainFsync(chain, fd, true, onSaved, state);
 * if (!loopyIoUringLinkChainSubmit(chain)) {
 *     loopyIoUringLinkChainFree(chain);
 * }
 * @endcode
 */
loopyIoUringLinkChain *loopyIoUringLinkChainNew(loopyLoop *l,
                                                loopyIoUringLinkMode mode);

/**
 * Add a read to a chain.
 *
 * @param chain The chain
 * @param fd The file
 * @param buf Where to read to: must stay until the callback
 * @param len The most bytes to read; one operation moves 0x7ffff000 at most
 * @param offset Where in the file, or -1 for its own position
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return true if it was added, false with errno EINVAL if the chain is full or
 *         NULL
 * @see loopyIoUringRead()
 */
bool loopyIoUringLinkChainRead(loopyIoUringLinkChain *chain, int fd, void *buf,
                               size_t len, off_t offset,
                               loopyIoUringCallback *cb, void *userData);

/**
 * Add a write to a chain.
 *
 * @param chain The chain
 * @param fd The file
 * @param buf What to write: must stay until the callback
 * @param len How many bytes; one operation moves 0x7ffff000 at most
 * @param offset Where in the file, or -1 for its own position
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return true if it was added, false with errno EINVAL if the chain is full or
 *         NULL
 * @see loopyIoUringWrite()
 */
bool loopyIoUringLinkChainWrite(loopyIoUringLinkChain *chain, int fd,
                                const void *buf, size_t len, off_t offset,
                                loopyIoUringCallback *cb, void *userData);

/**
 * Add the opening of a file to a chain.
 *
 * Its descriptor is known in the callback, so what comes later in the same
 * chain cannot use it.
 *
 * @param chain The chain
 * @param dirfd The directory a relative path starts at, or AT_FDCWD
 * @param path The path: must stay until the callback
 * @param flags O_RDONLY, O_CREAT, ...
 * @param mode The permissions of a file that is created
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return true if it was added, false with errno EINVAL if the chain is full or
 *         NULL
 * @see loopyIoUringOpenat()
 */
bool loopyIoUringLinkChainOpenat(loopyIoUringLinkChain *chain, int dirfd,
                                 const char *path, int flags, mode_t mode,
                                 loopyIoUringCallback *cb, void *userData);

/**
 * Add the closing of a descriptor to a chain.
 *
 * @param chain The chain
 * @param fd The descriptor
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return true if it was added, false with errno EINVAL if the chain is full or
 *         NULL
 * @see loopyIoUringClose()
 */
bool loopyIoUringLinkChainClose(loopyIoUringLinkChain *chain, int fd,
                                loopyIoUringCallback *cb, void *userData);

/**
 * Add the bringing of a file to the disk to a chain.
 *
 * @param chain The chain
 * @param fd The file
 * @param datasync Whether to leave out metadata that reading does not need
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return true if it was added, false with errno EINVAL if the chain is full or
 *         NULL
 * @see loopyIoUringFsync()
 */
bool loopyIoUringLinkChainFsync(loopyIoUringLinkChain *chain, int fd,
                                bool datasync, loopyIoUringCallback *cb,
                                void *userData);

/**
 * Add a receive from a socket to a chain.
 *
 * @param chain The chain
 * @param sockfd The socket
 * @param buf Where to put the bytes: must stay until the callback
 * @param len The most bytes to receive
 * @param flags 0, or MSG_WAITALL, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return true if it was added, false with errno EINVAL if the chain is full or
 *         NULL
 * @see loopyIoUringRecv()
 */
bool loopyIoUringLinkChainRecv(loopyIoUringLinkChain *chain, int sockfd,
                               void *buf, size_t len, int flags,
                               loopyIoUringCallback *cb, void *userData);

/**
 * Limit the time of the operation that was added last.
 *
 * Past the time that operation is cancelled and this calls back with -ETIME,
 * otherwise with -ECANCELED.
 *
 * @param chain The chain
 * @param nanoseconds How long the operation may take, from its start
 * @param cb Called when the time or the operation is over, or NULL
 * @param userData Passed to the callback
 * @return true if it was added, false with errno EINVAL if the chain is full or
 *         NULL, is empty, or ends with a limit
 */
bool loopyIoUringLinkChainTimeout(loopyIoUringLinkChain *chain,
                                  uint64_t nanoseconds,
                                  loopyIoUringCallback *cb, void *userData);

/**
 * Submit all operations of a chain, and free it.
 *
 * @param chain The chain: not to be used again after true
 * @return true if all were submitted, false with errno set and nothing done:
 *         the chain is then still the caller's, to submit later or to free
 * @see loopyIoUringLinkChainFree()
 */
bool loopyIoUringLinkChainSubmit(loopyIoUringLinkChain *chain);

/**
 * Free a chain that was not submitted.
 *
 * None of its callbacks run.
 *
 * @param chain The chain, or NULL
 */
void loopyIoUringLinkChainFree(loopyIoUringLinkChain *chain);

/* ====================================================================
 * Sockets
 * ==================================================================== */

/**
 * Make a socket, as socket(2).
 *
 * The callback gets the new descriptor.
 *
 * @param l The event loop
 * @param domain AF_INET, AF_UNIX, ...
 * @param type SOCK_STREAM, SOCK_DGRAM, ..., with SOCK_CLOEXEC or not
 * @param protocol 0, or IPPROTO_TCP, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringSocket(loopyLoop *l, int domain, int type, int protocol,
                            loopyIoUringCallback *cb, void *userData);

/**
 * Make a socket in a slot, with no descriptor.
 *
 * The callback gets 0, or for LOOPY_IOURING_ANY_SLOT the slot.
 *
 * @param l The event loop
 * @param domain AF_INET, AF_UNIX, ...
 * @param type SOCK_STREAM, SOCK_DGRAM, ...; SOCK_CLOEXEC is ignored, since a
 *             slot is never inherited
 * @param protocol 0, or IPPROTO_TCP, ...
 * @param slot The slot, or LOOPY_IOURING_ANY_SLOT
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 * @see loopyIoUringRegisterFiles()
 */
uint64_t loopyIoUringSocketDirect(loopyLoop *l, int domain, int type,
                                  int protocol, uint32_t slot,
                                  loopyIoUringCallback *cb, void *userData);

/**
 * Give a socket an address, as bind(2): Linux 6.11.
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param addr The address: copied, so it may go at once
 * @param addrlen Its size
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set: EINVAL if there is no
 *         address
 */
uint64_t loopyIoUringBind(loopyLoop *l, int sockfd, const struct sockaddr *addr,
                          socklen_t addrlen, loopyIoUringCallback *cb,
                          void *userData);

/**
 * Have a socket take connections, as listen(2): Linux 6.11.
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param backlog How many connections may wait to be accepted
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringListen(loopyLoop *l, int sockfd, int backlog,
                            loopyIoUringCallback *cb, void *userData);

/**
 * Connect a socket, as connect(2).
 *
 * The callback gets 0 when it is connected.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param addr The address: copied, so it may go at once
 * @param addrlen Its size
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set: EINVAL if there is no
 *         address
 */
uint64_t loopyIoUringConnect(loopyLoop *l, int sockfd,
                             const struct sockaddr *addr, socklen_t addrlen,
                             loopyIoUringCallback *cb, void *userData);

/**
 * Accept a connection, as accept4(2).
 *
 * The callback gets the descriptor of the new socket.
 *
 * @param l The event loop
 * @param sockfd The listening socket
 * @param addr Where to put the address of the peer, or NULL: must stay until
 *             the callback
 * @param addrlen The room there, and then the size of the address, or NULL:
 *                must stay until the callback
 * @param flags 0, or SOCK_CLOEXEC, SOCK_NONBLOCK
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 * @see loopyIoUringAcceptMultishot()
 */
uint64_t loopyIoUringAccept(loopyLoop *l, int sockfd, struct sockaddr *addr,
                            socklen_t *addrlen, int flags,
                            loopyIoUringCallback *cb, void *userData);

/**
 * Accept a connection into a slot, with no descriptor.
 *
 * The callback gets 0, or for LOOPY_IOURING_ANY_SLOT the slot.
 *
 * @param l The event loop
 * @param sockfd The listening socket
 * @param addr Where to put the address of the peer, or NULL: must stay until
 *             the callback
 * @param addrlen The room there, and then the size of the address, or NULL:
 *                must stay until the callback
 * @param flags 0, or SOCK_NONBLOCK; SOCK_CLOEXEC is ignored, since a slot is
 *              never inherited
 * @param slot The slot, or LOOPY_IOURING_ANY_SLOT
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 * @see loopyIoUringRegisterFiles()
 */
uint64_t loopyIoUringAcceptDirect(loopyLoop *l, int sockfd,
                                  struct sockaddr *addr, socklen_t *addrlen,
                                  int flags, uint32_t slot,
                                  loopyIoUringCallback *cb, void *userData);

/**
 * Accept connections, one after the other.
 *
 * The callback gets the descriptor of a new socket each time, until
 * loopyIoUringActive() is false in it. Ask getpeername(2) for the peer.
 *
 * @param l The event loop
 * @param sockfd The listening socket
 * @param flags 0, or SOCK_CLOEXEC, SOCK_NONBLOCK
 * @param cb Called for each connection. If NULL, nobody learns of the sockets
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringAcceptMultishot(loopyLoop *l, int sockfd, int flags,
                                     loopyIoUringCallback *cb, void *userData);

/**
 * End one or both directions of a connection, as shutdown(2).
 *
 * The callback gets 0.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param how SHUT_RD, SHUT_WR or SHUT_RDWR
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringShutdown(loopyLoop *l, int sockfd, int how,
                              loopyIoUringCallback *cb, void *userData);

/**
 * Send to a connected socket, as send(2).
 *
 * The callback gets how many bytes were sent, which may be fewer than asked.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param buf What to send: must stay until the callback
 * @param len How many bytes
 * @param flags 0, or MSG_NOSIGNAL, MSG_WAITALL, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringSend(loopyLoop *l, int sockfd, const void *buf, size_t len,
                          int flags, loopyIoUringCallback *cb, void *userData);

/**
 * Send to an address, as sendto(2).
 *
 * The callback gets how many bytes were sent.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param buf What to send: must stay until the callback
 * @param len How many bytes
 * @param flags 0, or MSG_NOSIGNAL, ...
 * @param addr The address, or NULL for a connected socket: copied, so it may go
 *             at once
 * @param addrlen Its size
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringSendto(loopyLoop *l, int sockfd, const void *buf,
                            size_t len, int flags, const struct sockaddr *addr,
                            socklen_t addrlen, loopyIoUringCallback *cb,
                            void *userData);

/**
 * Send a message, as sendmsg(2).
 *
 * The callback gets how many bytes were sent.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param msg The message: it and all it leads to must stay until the callback
 * @param flags 0, or MSG_NOSIGNAL, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringSendmsg(loopyLoop *l, int sockfd, const struct msghdr *msg,
                             int flags, loopyIoUringCallback *cb,
                             void *userData);

/**
 * Receive from a socket, as recv(2).
 *
 * The callback gets how many bytes came, 0 when the peer has ended.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param buf Where to put them: must stay until the callback
 * @param len The most bytes to receive
 * @param flags 0, or MSG_WAITALL, MSG_PEEK, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 * @see loopyIoUringRecvMultishot()
 */
uint64_t loopyIoUringRecv(loopyLoop *l, int sockfd, void *buf, size_t len,
                          int flags, loopyIoUringCallback *cb, void *userData);

/**
 * Receive a message, as recvmsg(2).
 *
 * The callback gets how many bytes came, 0 when the peer has ended.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param msg Where to put it: it and all it leads to must stay until the
 *            callback
 * @param flags 0, or MSG_WAITALL, MSG_PEEK, ...
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 * @see loopyIoUringRecvmsgMultishot()
 */
uint64_t loopyIoUringRecvmsg(loopyLoop *l, int sockfd, struct msghdr *msg,
                             int flags, loopyIoUringCallback *cb,
                             void *userData);

/**
 * Send several pieces as one.
 *
 * The callback gets how many bytes were sent: fewer than all of them only if
 * the connection failed on the way.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param pieces The pieces. This array is copied, so it may go at once; the
 *               bytes it leads to must stay until the callback
 * @param count How many pieces
 * @param flags 0, or MSG_NOSIGNAL, ...; MSG_WAITALL is added
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set: EINVAL if there are no
 *         pieces
 */
uint64_t loopyIoUringSendBundle(loopyLoop *l, int sockfd,
                                const struct iovec *pieces, uint32_t count,
                                int flags, loopyIoUringCallback *cb,
                                void *userData);

/**
 * Send without copying: Linux 6.0.
 *
 * The callback comes when the kernel no longer reads the memory, which may be
 * long after the bytes went out: then it may be used again. It gets how many
 * were sent.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param buf What to send: must stay as it is until the callback
 * @param len How many bytes
 * @param flags 0, or MSG_NOSIGNAL, ...
 * @param cb Called when the memory is free again, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringSendZeroCopy(loopyLoop *l, int sockfd, const void *buf,
                                  size_t len, int flags,
                                  loopyIoUringCallback *cb, void *userData);

/**
 * Send a message without copying: Linux 6.1.
 *
 * The callback comes when the kernel no longer reads the memory, which may be
 * long after the bytes went out: then it may be used again. It gets how many
 * were sent.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param msg The message: it and all it leads to must stay as they are until
 *            the callback
 * @param flags 0, or MSG_NOSIGNAL, ...
 * @param cb Called when the memory is free again, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set
 */
uint64_t loopyIoUringSendmsgZeroCopy(loopyLoop *l, int sockfd,
                                     const struct msghdr *msg, int flags,
                                     loopyIoUringCallback *cb, void *userData);

/* ====================================================================
 * Buffer pools: the kernel chooses a buffer when there is something to put in
 * it, so many idle connections share a few.  Linux 5.19.
 * ==================================================================== */

typedef struct loopyIoUringBufferPool loopyIoUringBufferPool;

/**
 * Make a pool of buffers: Linux 5.19.
 *
 * A pool that is not freed goes with its loop.
 *
 * @param l The event loop
 * @param bufferSize The size of each buffer
 * @param count How many buffers, at most 32,768
 * @return The pool, or NULL with errno set: ENOSYS if this loop has no ring,
 *         EINVAL if a number is 0 or too large, or if this kernel has no pools
 * @see loopyIoUringBufferPoolFree()
 */
loopyIoUringBufferPool *
loopyIoUringBufferPoolNew(loopyLoop *l, uint32_t bufferSize, uint32_t count);

/**
 * Free a pool, and end the operations that use it.
 *
 * Their callbacks still come, and the memory goes with the last of them. This
 * may be called from such a callback.
 *
 * @param pool The pool, or NULL. Not to be used again, nor after its loop was
 *             deleted
 */
void loopyIoUringBufferPoolFree(loopyIoUringBufferPool *pool);

/**
 * Called when an operation that takes from a pool has something, or is done.
 *
 * @param userData What was given with the operation
 * @param result How many bytes there are, or -errno. -ENOBUFS: all buffers were
 *               in use, and a multishot operation has ended
 * @param data The bytes, good until the callback returns; NULL when nothing was
 *             read
 */
typedef void loopyIoUringBufferCallback(void *userData, int32_t result,
                                        const void *data);

/**
 * Read from a file into a buffer of a pool.
 *
 * It reads as much as a buffer holds, at most.
 *
 * @param l The event loop
 * @param fd The file
 * @param pool The pool, of the same loop
 * @param offset Where in the file, or -1 for its own position
 * @param cb Called when done, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set: EINVAL if the pool is NULL,
 *         of another loop or freed
 */
uint64_t loopyIoUringReadPooled(loopyLoop *l, int fd,
                                loopyIoUringBufferPool *pool, off_t offset,
                                loopyIoUringBufferCallback *cb, void *userData);

/**
 * Read each time there is something, into buffers of a pool: Linux 6.7.
 *
 * For what can be polled, such as a pipe. It goes on until loopyIoUringActive()
 * is false in the callback.
 *
 * @param l The event loop
 * @param fd The descriptor
 * @param pool The pool, of the same loop
 * @param cb Called each time, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set: EINVAL if the pool is NULL,
 *         of another loop or freed
 */
uint64_t loopyIoUringReadMultishot(loopyLoop *l, int fd,
                                   loopyIoUringBufferPool *pool,
                                   loopyIoUringBufferCallback *cb,
                                   void *userData);

/**
 * Receive each time something comes, into buffers of a pool: Linux 6.0.
 *
 * It goes on until loopyIoUringActive() is false in the callback.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param pool The pool, of the same loop
 * @param flags 0, or flags of recv(2)
 * @param cb Called each time, or NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set: EINVAL if the pool is NULL,
 *         of another loop or freed
 */
uint64_t loopyIoUringRecvMultishot(loopyLoop *l, int sockfd,
                                   loopyIoUringBufferPool *pool, int flags,
                                   loopyIoUringBufferCallback *cb,
                                   void *userData);

/* A message, taken apart: good until the callback returns */
typedef struct loopyIoUringMessage {
    const void *name; /* the sender's address */
    size_t nameLen;
    const void *control;
    size_t controlLen;
    const void *payload;
    size_t payloadLen;
    uint32_t flags; /* MSG_TRUNC, ... */
} loopyIoUringMessage;

/**
 * Called when a message came, or when the operation is done.
 *
 * @param userData What was given with the operation
 * @param result Not negative if there is a message, or -errno. -EMSGSIZE: the
 *               buffers of the pool are too small. -ENOBUFS: all were in use,
 *               and the operation has ended
 * @param message The message, good until the callback returns, or NULL
 */
typedef void loopyIoUringMessageCallback(void *userData, int32_t result,
                                         const loopyIoUringMessage *message);

/**
 * Receive messages, one after the other, into buffers of a pool: Linux 6.0.
 *
 * Each buffer holds 16 bytes, room for the name and the control data, and the
 * message. It goes on until loopyIoUringActive() is false in the callback.
 *
 * @param l The event loop
 * @param sockfd The socket
 * @param pool The pool, of the same loop
 * @param nameLen The room for the sender's address
 * @param controlLen The room for the control data
 * @param flags 0, or flags of recvmsg(2)
 * @param cb Called for each message: must not be NULL
 * @param userData Passed to the callback
 * @return The operation's id, or 0 with errno set: EINVAL if there is no
 *         callback, or if the pool is NULL, of another loop or freed
 */
uint64_t loopyIoUringRecvmsgMultishot(loopyLoop *l, int sockfd,
                                      loopyIoUringBufferPool *pool,
                                      socklen_t nameLen, size_t controlLen,
                                      int flags,
                                      loopyIoUringMessageCallback *cb,
                                      void *userData);

/**
 * Self-test: entries the kernel does not take, forms it does not know, and a
 * completion it lost.
 *
 * @return number of failed assertions (0 also where no ring is allowed)
 */
int loopyIoUringSelfTest(void);

#endif /* LOOPY_IOURING_H */
