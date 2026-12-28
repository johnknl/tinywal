# Recovery and failure model

This page describes what `Open` does with an existing log and what you can
and cannot rely on after a crash.

## What `Open` does

1. Takes the directory lock, or fails with `ErrLocked`. See
   [One WAL per directory](#one-wal-per-directory).
2. Checks the format of the header slots. An older or newer format is refused
   with `ErrUnsupportedFormat` before anything is written to the log or
   snapshots (`wal.lock` may already have been created). See
   [Format version](#format-version).
3. Picks the current header slot: the valid one with the higher sequence
   number. If neither slot is valid, or the file is too short, `Open` fails
   with `ErrCorruptHeader`.
4. For an existing log, syncs the log's directory and every ancestor up to the
   filesystem root, making directory entries left by an interrupted earlier
   `Open` durable. A failure here fails `Open`.
5. Loads the snapshot that slot refers to, if its length is non-zero, and
   checks its checksum. A bad or short snapshot gives `ErrCorruptSnapshot`; a
   missing snapshot file gives the underlying file error. A zero-length
   snapshot stores no state and is not read. There is no fallback to the other
   snapshot file.
6. For an existing log, reads the clean-close marker from `wal.lock` and
   recovers the log (see below). A newly created log skips this step.
7. Starts a new epoch and syncs it to a header slot. Every `Open` therefore
   costs one log-file sync plus the directory syncs above; nothing in the ring
   is rewritten or zeroed.

Creating a new log is atomic: it is written under `wal.log.tmp` and renamed
once complete, so a crash leaves no half-made `wal.log`; a leftover temporary
file is overwritten by the next attempt. Creation also creates empty `snap.0`
and `snap.1` files and, like step 4, syncs all directory entries up to the
filesystem root. If creation fails, `wal.log` is removed and a retry starts
over. Any `Open` can fail if one of those directories cannot be synced.

## Clean-close marker

A successful `Close` writes a checksummed marker into `wal.lock` and syncs
that file. It records the session epoch and the *clean end*: the absolute ring
offset and record index of the last successfully committed record. Nothing in
the ring or snapshots is changed by writing it, and `Append`, `Compact` and
`Release` never write or sync the marker.

`Open` accepts the marker only when its checksum and version are valid and its
epoch matches the current slot. Every completed `Open` stores a new epoch
before returning, so a crash leaves an older marker that is ignored. If
writing or syncing the marker fails, `Close` returns the error and tries to
remove it so the next `Open` sees no marker.

With a matching marker, `Open` scans from the slot's read position (`readAbs`,
`readIdx`) to the clean end and verifies every committed frame. It accepts a
frame only if:

- its length is at most 64 MiB and the frame lies within the clean end and
  within one ring's worth of bytes from the read position;
- its checksum, generation and next record index are right; and
- its epoch is no lower than the previous frame's and no higher than the
  slot's, with a higher epoch starting only at the committed boundary (the
  read position or after a frame carrying `BatchEnd`).

The scan must end exactly at the marker's offset and index, and its last frame
must carry `BatchEnd` unless there were no frames. Any invalid frame or
mismatch fails `Open` with `ErrCorruptLog`, in either recovery policy, without
changing `wal.log` or the snapshots. Bytes after the clean end are ignored,
even if they are valid or damaged: they may be records of a failed or
unfinished write, and new appends overwrite them after the new epoch starts.

## Recovery without a clean marker

Without a matching marker, `Open` assumes the previous session ended
abnormally. It scans from the slot's read position up to one ring's worth of
bytes using the same frame checks. What happens at the first invalid frame
depends on `OpenOptions`:

- **`RecoveryTrim` is the default** (`Open` and the zero `OpenOptions`). The
  scan stops at the first invalid frame or the limit. Writing continues just
  after the last valid frame carrying `BatchEnd`; valid frames after that
  belong to an unfinished `Append` and are discarded. If no `BatchEnd` was
  reached, writing continues at the read position.
- **`RecoveryFailClosed`** returns `ErrCorruptLog` for an invalid frame or a
  misplaced epoch change, leaving the log and snapshots unchanged. It still
  drops valid frames of an unfinished `Append` that reach the end of the ring
  with no `BatchEnd`, since there is no invalid frame to report. A newly
  created log opens normally under either policy.

```go
w, err := tinywal.OpenWithOptions(dir, capacity, tinywal.OpenOptions{
	Recovery: tinywal.RecoveryFailClosed,
})
```

Fail-closed recovery is deliberately strict. A healthy unclean log normally
ends with zero or stale bytes after its last frame, which look invalid, so
this policy usually refuses any abnormal termination. To recover such a log,
open it deliberately with `Open` (or `RecoveryTrim`), then close it cleanly to
establish a new clean end. A matching clean marker takes precedence: damage in
its committed range returns `ErrCorruptLog` under either policy.

With the default policy, an unclean log has these consequences:

- **A torn tail and corruption look the same.** Neither is reported; damage
  in the middle silently drops that frame and everything after it.
- **An incomplete `Append` is discarded whole**, including frames that were
  written completely.
- **`Replay` never shows a gap.** What you read is always a run of consecutive
  indexes.

Leftovers cannot come back as live records: older laps have a different
generation, crashed calls lack `BatchEnd` or carry an older epoch, and
checksums catch damage. If the newest header slot is damaged, `Open` falls
back to the other valid slot, which describes an earlier state; that is not a
general repair mechanism.

## Failure model

tinywal recovers from a process crash or power loss at any point, including
partly persisted writes: unsynced bytes may survive in any subset and order,
while successfully synced data stays.

What it does not cover:

- **Corruption of already-synced records** depends on a valid clean marker.
  With one, damage anywhere in the committed range fails `Open` with
  `ErrCorruptLog`. Without one, the default policy silently trims from the
  first invalid frame; `RecoveryFailClosed` refuses instead, but also normally
  refuses any unclean tail. Header slots and snapshots are checked separately:
  a damaged slot falls back to the other valid slot (or gives
  `ErrCorruptHeader`), and a damaged current snapshot gives
  `ErrCorruptSnapshot`.
- **Crash and corruption together.** A crash leaves no matching marker, so
  corruption in committed data is still indistinguishable from a torn tail
  and is silently trimmed by default. Fail-closed recovery avoids that loss,
  at the cost of refusing recovery until you intervene deliberately.
- **Marker loss or damage.** The marker shares storage with the log. If it is
  lost, damaged or never written because `Close` failed, reopening falls back
  to recovery without a marker. A damaged marker fails its checksum and is
  treated as absent.
- **Devices that do not honour syncs or fail unpredictably.** Guarantees
  assume a successful sync means stable storage and that failed syncs are not
  correlated with later corruption. A failing disk or controller can fail
  writes or syncs while corrupting committed data, losing metadata or losing
  the marker; then neither policy can guarantee detection.
- **File systems where the directory lock does not work.** See
  [One WAL per directory](#one-wal-per-directory).

## What survives a crash

- A record whose `Append` returned `nil` is retained, provided the storage
  honors syncs (see [Platform notes](platforms.md)), unless a later `Compact`
  or `Release` intentionally freed it.
- **An `Append` call is atomic across a crash.** Recovery keeps a prefix of
  whole `Append` calls, in order, with no gaps, including when several calls
  shared one group commit. If a call's final `BatchEnd` frame did not survive,
  none of its records do. `Compact` or `Release` may advance the read position
  into the middle of a durable call; its remaining records then replay on top
  of the snapshot or your state.
- A call whose write or sync failed, or whose result was lost, **may still be
  recovered complete** if the process crashes before a clean close. If you
  observe a write or sync error and then `Close` succeeds, the marker excludes
  the failed flush even if its bytes reached the disk; if `Close` fails or the
  marker is absent, the failed call can reappear. Calls refused before writing
  (`ErrTooLarge`, `ErrFull`, `ErrClosed`) cannot. Deduplicate if you need
  exactly-once processing.
- `Compact` is all-or-nothing: after a crash you see the old snapshot with
  its records or the new one.

## Format version

The log has a magic and format version in its header slots. `Open` accepts
only the current format:

- A log from a **previous version** or an unknown newer version is refused
  with `ErrUnsupportedFormat`. Nothing in the log or snapshots is changed,
  except that `wal.lock` may be created.
- **There is no automatic upgrade yet.** To move a log, read it with the old
  version (`Snapshot` plus `Replay`) and append to a new log with this version
  in a different directory.
- An **older** tinywal opening a new-format log reports `ErrCorruptHeader`.
  That means "newer format", not damage: do not delete the log.

The clean-close marker in `wal.lock` has its own magic and version. A short
marker, another version or a bad checksum is treated as absent. Older tinywal
binaries ignore the marker, and their epoch bumps make it stale.

## One WAL per directory

At most one `WAL` can be open on a directory, across processes and within one
process. `Open` takes an exclusive `flock` on `wal.lock`; a second `Open`
fails with `ErrLocked` until the first closes. A failed `Open` releases the
lock.

`wal.lock` is created by `Open` and stays after `Close`. It holds the lock
while open and the clean-close marker after a clean close. Do not delete or
modify it. The kernel releases the lock with the process, so a stale file does
not block anything.

The lock is advisory. It protects cooperating tinywal users on one host and a
local file system, not against other programs, and it does not work on
network or FUSE file systems where `flock` is not honoured or is only local
to one host.
