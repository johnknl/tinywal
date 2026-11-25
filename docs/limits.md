# Limits and caveats

!!! warning "On-disk format and upgrades"
    The on-disk format now carries a version, but there is no automatic upgrade
    yet (a known gap, to be addressed later). A log written by a previous
    version of tinywal cannot be opened by this one: `Open` returns
    `ErrUnsupportedFormat` and changes nothing on disk. To move such a log,
    read it with the old version (`Snapshot` plus `Replay`) and append it to a
    new log with this one. Do not assume that a log written by this version
    can be opened by a later one. An older tinywal that opens a log of this
    format reports `ErrCorruptHeader`: that means "newer format", not damage,
    so do not delete the log. See [Recovery](recovery.md#format-version).

## Limits

- **Fixed capacity.** The ring size is chosen at creation and cannot be
  changed. When it is full, `Append` returns `ErrFull` until you `Compact` or
  `Release`.
- **Record size.** At most 64 MiB per record, and a whole batch must fit in
  the ring. Both return `ErrTooLarge`.
- **Batch collection.** A batch being collected for group commit holds at most
  1024 records; a larger `Append` waits for an empty batch and then runs on its
  own. This is not a limit on the size of an `Append`.
- **Snapshots are held in memory.** `Open` reads the whole current snapshot
  into memory, and `Compact` makes a copy of the state it is given.
- **Unix only.** The ring is memory-mapped through `golang.org/x/sys/unix`.
  See [Platform notes](platforms.md).

## Caveats

- **One WAL per directory.** A second `Open` of a directory that is already
  open, in this or another process, fails with `ErrLocked`. The lock is
  advisory and works only on a local file system, for cooperating tinywal
  users on one host. Do not delete `wal.lock`. See
  [Recovery](recovery.md#one-wal-per-directory).
- **Corruption is not reported.** Recovery stops at the first invalid record
  and cannot tell a torn tail from damage; records behind it are dropped
  without an error. See [Recovery](recovery.md).
- **A failed `Append` may still be recovered.** After a crash, an `Append`
  call is kept whole or not at all, but a call that returned an error, or whose
  result you never saw, can be in the log after a restart. Deduplicate if you
  need exactly-once processing. See
  [Recovery](recovery.md#what-survives-a-crash).
- **Opening a new log can fail on directory permissions.** `Open` syncs the
  directories above a new log so that it survives a power loss; if one of them
  cannot be synced, `Open` fails.
- **Failed log writes are sticky.** After a failed write or sync of the log,
  `Append`, `Replay`, `Compact` and `Release` fail until you reopen the WAL
  (empty and oversized `Append` calls are still answered as usual, and
  `Snapshot` still returns data). A failed snapshot-file write in `Compact` is
  not sticky. See [Appending](appending.md#after-a-failed-write).
- **Replay payloads are borrowed**, and the callback must not call back into
  the WAL, or it deadlocks. See [Replay and Snapshot](replay.md).
- **A corrupt current snapshot makes `Open` fail**, with no fallback to the
  older snapshot file. See [Recovery](recovery.md).
- **Do not use `Release` and `Compact` interchangeably.** `Release` leaves the
  last compacted snapshot in place, which then no longer matches the records.
- **Every `Open` costs a sync** and records a new epoch, even if you only
  read.
- **Close.** `Close` waits for a running flush, `Replay`, `Compact` or
  `Release` before it releases the file and the directory lock. Calls that
  start once `Close` has marked the WAL closed (`Append` that is non-empty and
  not oversized, `Replay`, `Compact`, `Release`) return `ErrClosed`;
  `Snapshot` still returns its last data, and a repeated `Close` returns
  `nil`. A call that was already waiting for its turn when `Close` started may
  still run to completion first. An empty `Append` returns `0, nil` even after
  `Close`. Do not use replayed data after `Close`, and do not call `Close`
  from a `Replay` callback.
