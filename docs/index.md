# tinywal

tinywal is a minimal write-ahead log (WAL) for Go. You append records, and
each `Append` returns only once its records are on stable storage. After a
restart you read the records back, in order, and carry on.

It is built for a program that keeps its state in memory and wants to survive
restarts: log every change, rebuild the state from the log on start, and
every now and then fold old records into a snapshot so the log does not fill
up.

```text
go get github.com/johnknl/tinywal
```

tinywal needs Go 1.27. It is tested on Linux and macOS; mileage may vary on
the BSDs, and Windows does not work. See [Platform notes](platforms.md).

## Concepts

**Records and indexes.** A record is an opaque byte slice. The first record
ever appended has index 1, and each next record is one higher. Indexes never
repeat and have no gaps while the log is healthy. Index 0 means "none", as
returned by `Snapshot` when there is no snapshot.

**The ring.** The log lives in one file, `wal.log`, created once at a fixed
size and never grown. Records are written into it as a circular buffer and
reuse the space of released records. When there is no free space, `Append`
returns `ErrFull`. Capacity is chosen at creation; see
[Configuration](configuration.md).

**Compaction and snapshots.** To free ring space:

- `Compact(state, upTo)` stores `state` as a *snapshot* covering every record
  up to `upTo`, and frees those records.
- `Release(upTo)` frees those records without storing anything, for programs
  whose state is durable elsewhere.

Snapshots live in `snap.0` and `snap.1`, created with the log and written
alternately, so a crash during `Compact` leaves the previous snapshot intact.
See [Compaction](compaction.md).

**Metadata slots.** Two small header slots at the start of `wal.log` record
where live records start, which snapshot is current, and the epoch and format
version. Each update overwrites the older slot, so a torn write falls back to
the other one. You never touch the slots yourself.

**Recovery.** Every `Open` starts a new *epoch* and records it before any
append. Records carry their epoch, generation, index and a checksum. The last
record of each `Append` carries the end-of-call mark (*BatchEnd*), so recovery
keeps or drops each call whole. A successful `Close` writes a checksummed
clean-close marker in `wal.lock`: with it, damage to committed records fails
`Open` with `ErrCorruptLog`; without a matching marker, `Open` trims at the
first invalid frame unless `OpenWithOptions` selects `RecoveryFailClosed`. See
[Recovery](recovery.md).

**One owner.** `Open` locks `wal.lock`, so only one WAL is open on a directory
at a time; the file also stores the clean-close marker. The directory holds
`wal.log`, `snap.0`, `snap.1` and `wal.lock`, none of which may be deleted.
See [Configuration](configuration.md).

**Group commit.** Concurrent `Append` calls share a single write and sync, so
throughput grows with concurrent writers. See [Appending](appending.md).

## What to read next

- [Quick start](quickstart.md)
- [Appending and group commit](appending.md)
- [Replay and Snapshot](replay.md)
- [Compaction](compaction.md)
- [Recovery and failure model](recovery.md)
- [Limits and caveats](limits.md)
