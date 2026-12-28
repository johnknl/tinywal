# tinywal

tinywal is a minimal write-ahead log (WAL) for Go. You append records, and
each `Append` returns only once its records are on stable storage. After a
restart you read the records back, in order, and carry on.

It is built for a program that keeps its state in memory and wants to survive
restarts: log every change, rebuild the state from the log on start, and
every now and then fold the old records into a snapshot so the log does not
fill up.

```text
go get github.com/johnknl/tinywal
```

tinywal needs Go 1.27 and a Unix-like operating system. See
[Platform notes](platforms.md).

## Concepts

**Records and indexes.** A record is an opaque byte slice. Every record gets
an *index*: the first record ever appended is 1, and each next record is one
higher. Indexes never repeat and have no gaps while the log is healthy. Index
0 means "none": it is what `Snapshot` reports when there is no snapshot.

**The ring.** The log lives in one file, `wal.log`, that is created once at a
fixed size and never grows. Records are written into it as a circular buffer
(a *ring*). Writing wraps around to the start when it reaches the end, and
reuses the space of records you have released. When there is no free space
left, `Append` returns `ErrFull`. The capacity is chosen when the log is
created; see [Configuration](configuration.md).

**Compaction and snapshots.** To free ring space you tell the log that
everything up to some index is no longer needed:

- `Compact(state, upTo)` stores `state` as a *snapshot* that stands for every
  record up to `upTo`, and frees those records.
- `Release(upTo)` frees the records without storing anything, for programs
  whose state is already durable somewhere else.

Snapshots are kept in two files, `snap.0` and `snap.1`, that are created
together with the log and written alternately, so a crash during `Compact`
always leaves the previous snapshot intact. See [Compaction](compaction.md).

**Metadata slots.** The start of `wal.log` holds two small header slots that
say where the live records start, which snapshot is current and which epoch
and format version the log has. Each update overwrites the older slot, so a
torn write to a slot falls back to the other one. You never touch the slots
yourself; they explain why `Open` can always find the log's state again.

**Epochs.** Every `Open` starts a new *epoch* and records it durably before
anything is appended. Records carry the epoch they were written in. Recovery
uses generations to reject leftovers from earlier laps around the ring,
epochs together with the end-of-call mark to handle writes cut short by a
crash, and checksums to detect damage. See [Recovery](recovery.md).

**Clean close and recovery.** A successful `Close` writes a checksummed
clean-close marker into `wal.lock` with the session epoch and the position of
the last successful commit. On the next `Open`, a matching marker makes any
damage in the committed records fail with `ErrCorruptLog` rather than being
trimmed. Without a matching marker (after an abnormal termination, or if the
marker is lost or damaged), `Open` by default trims at the first invalid
frame; `OpenWithOptions` with `RecoveryFailClosed` can return `ErrCorruptLog`
instead. See [Recovery](recovery.md).

**Atomic `Append`.** The last record of every `Append` call carries an
end-of-call mark (the *BatchEnd* bit in its header). Recovery keeps records
only up to the last such mark reached during recovery, so a crash keeps or
discards each `Append` call as a whole.

**One owner.** `Open` locks `wal.lock` in the directory, so only one WAL is
open on a directory at a time; `wal.lock` also stores the clean-close marker.
The directory holds `wal.log`, `snap.0`, `snap.1` and `wal.lock`; none of them
may be deleted. See [Configuration](configuration.md).

**Group commit.** Concurrent `Append` calls share a single write and a
single sync, so throughput grows with the number of concurrent writers.
See [Appending](appending.md).

## What to read next

- [Quick start](quickstart.md): open, append, replay, close.
- [Appending and group commit](appending.md)
- [Replay and Snapshot](replay.md): including a rule your callback must follow.
- [Compaction](compaction.md)
- [Recovery and failure model](recovery.md): what survives a crash, and what
  does not.
- [Limits and caveats](limits.md): read this before relying on tinywal.
