# Recovery and failure model

This page describes what `Open` does with an existing log and what you can
and cannot rely on after a crash, as the code behaves today.

## What `Open` does

1. Takes the directory lock, or fails with `ErrLocked`. See
   [One WAL per directory](#one-wal-per-directory).
2. Checks the format of the header slots. A log written in an older format, or
   by a newer version, is refused with `ErrUnsupportedFormat` before anything
   is written. See [Format version](#format-version).
3. Picks the current header slot: the valid one with the higher sequence
   number. If neither slot is valid, or the file is too short, `Open` fails
   with `ErrCorruptHeader`.
4. Loads the snapshot that slot refers to and checks its checksum. A snapshot
   that fails the check, or is too short, gives `ErrCorruptSnapshot`; a missing
   snapshot file gives the underlying file error. There is no fallback to
   the other snapshot file.
5. Walks the records from the first live one and finds where writing continues
   (see below).
6. Starts a new epoch and syncs it to a header slot. So every `Open` of an
   existing log costs one sync, and nothing in the ring is rewritten or
   zeroed.

Creating a new log is atomic: the file is written under a temporary name
(`wal.log.tmp`) and renamed once complete, so a crash during creation leaves
no half-made `wal.log`. A leftover `wal.log.tmp` is overwritten by the next
attempt. `Open` also makes the directory entries it creates durable: `wal.log`,
`snap.0` and `snap.1`, and the directories above the log up to the root of the
path you gave. So a power loss right after the first `Open` cannot make the
log disappear. The price is that `Open` of a **new** log fails if one of those
directories cannot be synced (for instance because of unusual permissions on
an ancestor); it then leaves no log behind, and a retry starts over.

## Recovery stops at the first invalid record

The walk accepts a record only if its checksum is correct and it has the
expected index, belongs to the current lap around the ring, and has an epoch
that is not older than the record before it. At the first record that fails
any of these, recovery stops: that is the end of the log, and new appends
continue there.

This has consequences you should know about:

- **A torn tail and corruption look the same.** A crash that cut off the last
  write and a damaged record in the middle of the log are both "an invalid
  record". tinywal does not distinguish them and reports neither.
- **Damage in the middle silently drops the rest.** Records after a corrupted
  record are not returned by `Replay`, `Open` returns no error, and later
  appends overwrite them.
- **Replay never shows a gap.** What you read is always a run of consecutive
  indexes.

Leftovers do not come back to life: records from an earlier lap around the
ring have an older generation, and records from a write that was cut short by
a crash have an older epoch than the next `Open` writes, so they are not
mistaken for valid records.

If the newest header slot is damaged, `Open` uses the other one, which
describes an earlier state. That is meant for a slot write that was torn by a
crash; it is not a general repair mechanism.

## Failure model

tinywal recovers from a process crash or power loss at any point, including
writes that were only partly persisted: bytes that were written but not yet
synced may survive in any subset and order. Data covered by a successful sync
stays.

What it does not cover:

- **Corruption of data that was already synced** (a flipped bit, a bad
  sector). Recovery sees it only as the end of the log, so the records after
  it are dropped silently, as described above.
- **Devices that do not honour `fdatasync`.** The guarantees assume that a
  successful sync means the data is on stable storage.
- **File systems where the directory lock does not work.** See
  [One WAL per directory](#one-wal-per-directory).

## What survives a crash

- A record whose `Append` returned `nil` is not lost, provided the storage
  honors syncs (see [Platform notes](platforms.md)).
- **An `Append` call is atomic.** After a crash the log holds a prefix of
  *whole* `Append` calls, in order: every record of a call, or none of them,
  never a gap. This holds also when several calls shared one group commit; a
  crash then keeps the first complete calls of that commit and drops the rest.
  If the end of a call did not reach the disk, its other records are
  discarded too, even those that were written completely. For all-or-nothing
  changes, put them in one `Append` call.
- A call that returned an error, or whose result was lost (a crash, a timeout
  in your own code), **may still be recovered complete**, because a failed
  sync may have persisted it. It can reappear after a restart and it can be
  gone. If you need exactly-once processing, deduplicate on your side, for
  example by carrying an ID in each record.
- `Compact` is all-or-nothing: after a crash you see the old snapshot with
  its records or the new one.

## Format version

The log has a magic and a format version in its header slots. `Open` accepts
only the current format:

- A log written by a **previous version of tinywal** (before versions existed)
  is refused with `ErrUnsupportedFormat`. So is a log with a version this
  release does not know. `Open` changes nothing on disk in that case, except
  that `wal.lock` may be created.
- **There is no automatic upgrade yet.** This is a known gap that will be
  addressed later. To move an existing log, use the old tinywal version to read
  it (`Snapshot` plus `Replay`) and append what you read to a new log with the
  new version, in a different directory.
- An **older** tinywal that opens a log in the new format fails with
  `ErrCorruptHeader`. That means "newer format", not damage: do not delete the
  log. Open it with the newer version.

## One WAL per directory

At most one `WAL` can be open on a directory, across processes and within one
process. `Open` takes an exclusive lock on `wal.lock` in the directory, and a
second `Open` of the same directory fails with `ErrLocked` until the first one
is closed. A failed `Open` releases the lock again.

`wal.lock` is created by `Open` and stays after `Close`. Do not delete it. The
lock lives in the kernel, so it disappears with the process; a stale
`wal.lock` file does not block anything.

The lock is advisory (`flock`). It protects against other users of tinywal on
the same host and a local file system. It does not stop other programs from
touching the files, and it does not work on network or FUSE file systems where
`flock` is not honoured or only local to one host: there, two openers can
still overwrite each other, silently.
