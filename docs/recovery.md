# Recovery and failure model

This page describes what `Open` does with an existing log and what you can
and cannot rely on after a crash, as the code behaves today.

## What `Open` does

1. Takes the directory lock, or fails with `ErrLocked`. See
   [One WAL per directory](#one-wal-per-directory).
2. Checks the format of the header slots. A log written in an older format, or
   by a newer version, is refused with `ErrUnsupportedFormat` before anything
   is written to the log or snapshots. (`wal.lock` may already have been
   created.) See [Format version](#format-version).
3. Picks the current header slot: the valid one with the higher sequence
   number. If neither slot is valid, or the file is too short, `Open` fails
   with `ErrCorruptHeader`.
4. For an existing log, syncs the log's directory and every ancestor directory
   up to the filesystem root. This makes directory entries on the path durable
   in case an earlier `Open` created them and crashed before syncing them. A
   failure here fails `Open`.
5. Loads the snapshot that slot refers to, if its length is non-zero, and
   checks its checksum. A snapshot that fails the check, or is too short,
   gives `ErrCorruptSnapshot`; a missing snapshot file gives the underlying
   file error. (A zero-length snapshot stores no state and is not read.) There
   is no fallback to the other snapshot file.
6. For an existing log, reads the clean-close marker from `wal.lock` and
   recovers the log (see below). A log that `Open` has just created has no
   records to recover and skips this step.
7. Starts a new epoch and syncs it to a header slot. So every `Open` costs one
   log-file sync for the epoch, in addition to the directory syncs above, and
   nothing in the ring is rewritten or zeroed.

Creating a new log is atomic: the file is written under a temporary name
(`wal.log.tmp`) and renamed once complete, so a crash during creation leaves
no half-made `wal.log`. A leftover `wal.log.tmp` is overwritten by the next
attempt. Creating a new log also creates empty `snap.0` and `snap.1` files and
makes the directory entries durable: `wal.log`, the snapshot files, and the
directories above the log up to the filesystem root. Every `Open` of an
existing log likewise syncs the log's directory and all its ancestors before
returning, so directory entries left behind by an earlier interrupted `Open`
become durable too. The price is that any `Open` can fail if one of those
directories cannot be synced (for instance because of unusual permissions on
an ancestor); if creating a new log fails, it removes `wal.log` and leaves no
log behind, and a retry starts over.

## Clean-close marker

A successful `Close` writes a small checksummed marker into `wal.lock` and
syncs that file with `fdatasync` (or `fsync` where `fdatasync` is not
available). The marker records the session epoch and the *clean end*: the
absolute ring offset and record index of the last successfully committed
record. Nothing in the ring or in the snapshot files is changed by writing it.
`Append`, `Compact` and `Release` never write or sync the marker.

`Open` uses the marker only when its checksum and version are valid and its
epoch matches the current header slot. Every completed `Open` stores a new
epoch in a slot before it returns, so a marker from an earlier session is
ignored automatically. A crash during a session therefore normally leaves an
older marker with a different epoch, which counts as no marker. If writing or
syncing the marker fails, `Close` reports an error and tries to remove it, so
the next `Open` treats the marker as missing.

When a matching marker is present, `Open` scans from the slot's read position
(`readAbs`, `readIdx`) to the clean end and verifies every committed frame. It
accepts a frame only if:

- its length is valid (at most 64 MiB) and the frame lies within the clean end
  and within one ring's worth of bytes from the read position;
- its checksum is correct;
- its generation is the current lap around the ring and its index is the next
  expected one;
- its epoch is no lower than the previous frame's and no higher than the
  slot's; and
- a higher epoch starts only at the committed boundary (the read position or
  just after a frame carrying `BatchEnd`).

The scan must end exactly at the marker's offset and record index, and the
last frame must carry `BatchEnd` (or there must be no frames). Any invalid
frame, endpoint mismatch or count mismatch makes `Open` fail with
`ErrCorruptLog`; it never trims in this case, in either recovery policy. A
failed `Open` makes no change to `wal.log` or the snapshot files.

Bytes after the clean end are not part of the committed log and are ignored by
the scan, even if they look valid or are damaged. They may be records of a
write that had not completed or had failed when the previous session closed.
After `Open` starts the new epoch, new appends reuse that space and overwrite
them. (A later successful `Close` moves the clean end to the new last
successful commit; the ignored bytes are still outside it.)

## Recovery without a clean marker

Without a matching clean marker, `Open` assumes the previous session ended
abnormally. The scan starts at the slot's read position and walks frames in
order. It accepts a frame only if:

- its length is valid (at most 64 MiB) and the frame lies within one ring's
  worth of bytes from the read position;
- its checksum is correct;
- its generation is the current lap around the ring and its index is the next
  expected one;
- its epoch is no lower than the previous frame's and no higher than the
  slot's; and
- a higher epoch starts only at the committed boundary (the read position or
  just after a frame carrying `BatchEnd`).

What happens at the first frame that fails any of these checks depends on the
recovery policy in `OpenOptions`:

- **`RecoveryTrim` is the default** (used by `Open` and by the zero
  `OpenOptions`). The scan stops at the first invalid frame, or at the limit.
  The write position is the *committed boundary*: just after the last valid
  frame that carries `BatchEnd`, the end-of-call mark that `Append` puts on
  the last record of every call. Valid frames after that boundary belong to
  an `Append` that did not finish before the crash; they are discarded, and
  new appends start at the committed boundary and overwrite them. If no
  `BatchEnd` was reached, the boundary stays at the read position.
- **`RecoveryFailClosed`** makes an invalid frame or a misplaced epoch change
  an error: `Open` returns `ErrCorruptLog` and leaves `wal.log` and the
  snapshot files unchanged. It still drops valid frames of an unfinished
  `Append` when they reach the end of the ring with no `BatchEnd`; in that
  case there is no invalid frame to report. A newly created log opens
  normally under this policy too.

```go
w, err := tinywal.OpenWithOptions(dir, capacity, tinywal.OpenOptions{
	Recovery: tinywal.RecoveryFailClosed,
})
```

`RecoveryFailClosed` is deliberately strict about missing markers. A healthy
unclean log normally ends with zero or stale bytes after its last written
frame, and those bytes look like an invalid frame. So fail-closed recovery
usually refuses any abnormal termination. To recover such a log anyway, open
it deliberately with the default `RecoveryTrim` policy (or `Open`), and then
close it cleanly; that establishes a new clean end for future opens. A clean
marker in `wal.lock` always takes precedence over the policy: if the marker
matches and a committed frame is invalid, both policies return
`ErrCorruptLog`.

Consequences of trimming without a marker:

- **A torn tail and corruption look the same.** A crash that cut off the last
  write and a damaged frame in the middle of the log both make the scan stop:
  tinywal does not distinguish them and reports neither in the default mode.
- **Damage in the middle silently drops the rest.** Frames after the first
  invalid one are not returned by `Replay`, `Open` returns no error, and later
  appends overwrite them.
- **An incomplete `Append` is discarded whole.** If the scan sees some valid
  frames of a call but not its final frame with `BatchEnd`, none of its
  records are recovered, even the ones that were written completely.
- **Replay never shows a gap.** What you read is always a run of consecutive
  indexes.

Leftovers do not come back to life: frames from an earlier lap around the
ring have an older generation, frames from a call cut short by a crash lack a
reached `BatchEnd` (or carry an epoch from an earlier session), and checksums
catch damage. If a later `Append` writes at the committed boundary with a new
epoch, stale frames from an older epoch that remain behind it fail the epoch
check.

If the newest header slot is damaged, `Open` uses the other one, which
describes an earlier state. That is meant for a slot write that was torn by a
crash; it is not a general repair mechanism.

## Failure model

tinywal recovers from a process crash or power loss at any point, including
writes that were only partly persisted: bytes that were written but not yet
synced may survive in any subset and order. Data covered by a successful sync
stays.

What it does not cover:

- **Corruption of already-synced records in the ring** depends on whether a
  valid clean marker is available. If the previous session closed cleanly and
  the marker is intact and matches the slot, damage anywhere in the committed
  range fails `Open` with `ErrCorruptLog`; it is never trimmed. If there is no
  valid marker (abnormal termination, a lost or damaged `wal.lock`, a failed
  marker write, or an older log), the default policy sees the damage as the
  end of the log and drops the records after it silently, as described above.
  `RecoveryFailClosed` refuses instead, but then an ordinary unclean tail is
  usually refused as well. Header slots and snapshots are checked separately:
  a damaged slot falls back to the other valid slot (or fails with
  `ErrCorruptHeader` if neither is valid), and a damaged current snapshot
  fails `Open` with `ErrCorruptSnapshot`.
- **Crash and corruption together.** The marker protects committed records
  only after a clean close. A crash leaves no matching marker (the previous
  marker has an older epoch), so corruption that also existed in committed
  records is still indistinguishable from the torn tail in the default
  policy and is trimmed silently. Fail-closed recovery avoids that silent
  loss, at the cost of refusing recovery until you intervene deliberately.
- **Marker loss or damage.** The marker lives in `wal.lock`, which is
  protected by the same storage as the log. If the marker is lost, damaged or
  was never written because `Close` failed, reopening falls back to recovery
  without a marker. A damaged marker fails its checksum and is treated as
  absent.
- **Devices that do not honour syncs or fail unpredictably** (`fdatasync` on
  Linux, `fsync` elsewhere). The guarantees assume that a successful sync
  means the data is on stable storage and that failed syncs are rare and
  independent of later reads. A failing disk or controller can report write
  or sync failures and also corrupt previously committed data, lose metadata,
  or lose the marker itself; then neither policy can guarantee detection.
  Failed writes make the WAL unusable until reopened, but they cannot make the
  storage trustworthy.
- **File systems where the directory lock does not work.** See
  [One WAL per directory](#one-wal-per-directory).

## What survives a crash

- A record whose `Append` returned `nil` is retained, provided the storage
  honors syncs (see [Platform notes](platforms.md)), unless a later `Compact`
  or `Release` intentionally freed it (`Compact` replaces it with the stored
  snapshot state; `Release` leaves the state to you).
- **An `Append` call is atomic across a crash.** For records not already
  covered by `Compact` or `Release`, recovery keeps a prefix of *whole*
  `Append` calls, in order: every record of a call, or none of them, never a
  gap. This holds also when several calls shared one group commit; a crash
  then keeps the first complete calls of that commit and drops the rest. If
  the end of a call did not reach the disk, its other records are discarded
  too, even those that were written completely. For all-or-nothing changes,
  put them in one `Append` call. (`Compact` or `Release` may advance the read
  position into the middle of an already durable call; the remaining records
  of that call then replay on top of the snapshot or your state, while later
  calls are still kept whole or not at all.)
- A call whose write or sync failed, or whose result was lost (a crash, a
  timeout in your own code), **may still be recovered complete**, because a
  failed sync may have persisted it. If the process crashes before a clean
  close, it can reappear after a restart and it can be gone. If you observe a
  write or sync error and then `Close` succeeds, the marker is written at the
  last successful commit boundary, so the next `Open` ignores the failed
  call's bytes even if they reached the disk; if `Close` fails or the marker
  is absent, the failed call can still reappear. Calls refused before writing
  (`ErrTooLarge`, `ErrFull`, `ErrClosed`) write nothing and cannot reappear.
  If you need exactly-once processing, deduplicate on your side, for example
  by carrying an ID in each record.
- `Compact` is all-or-nothing: after a crash you see the old snapshot with
  its records or the new one.

## Format version

The log has a magic and a format version in its header slots. `Open` accepts
only the current format:

- A log written by a **previous version of tinywal** (before versions existed)
  is refused with `ErrUnsupportedFormat`. So is a log with a version this
  release does not know. `Open` changes nothing in the log or snapshots in
  that case, except that `wal.lock` may be created.
- **There is no automatic upgrade yet.** This is a known gap that will be
  addressed later. To move an existing log, use the old tinywal version to read
  it (`Snapshot` plus `Replay`) and append what you read to a new log with the
  new version, in a different directory.
- An **older** tinywal that opens a log in the new format fails with
  `ErrCorruptHeader`. That means "newer format", not damage: do not delete the
  log. Open it with the newer version.

The clean-close marker in `wal.lock` has its own magic and version. A short
marker, a marker with another version or a bad checksum is treated as absent.
Older tinywal binaries do not read it, and their epoch bumps make it stale.

## One WAL per directory

At most one `WAL` can be open on a directory, across processes and within one
process. `Open` takes an exclusive lock on `wal.lock` in the directory, and a
second `Open` of the same directory fails with `ErrLocked` until the first one
is closed. A failed `Open` releases the lock again.

`wal.lock` is created by `Open` and stays after `Close`. It holds the
directory lock while a WAL is open and, after a successful `Close`, the
clean-close marker. Do not delete or modify it. The lock lives in the kernel,
so it disappears with the process; a stale `wal.lock` file does not block
anything.

The lock is advisory (`flock`). It protects against other users of tinywal on
the same host and a local file system. It does not stop other programs from
touching the files, and it does not work on network or FUSE file systems where
`flock` is not honoured or only local to one host: there, two openers can
still overwrite each other, silently.
