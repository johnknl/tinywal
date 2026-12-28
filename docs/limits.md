# Limits and caveats

!!! warning "On-disk format and upgrades"
    The on-disk format now carries a version, but there is no automatic upgrade
    yet (a known gap, to be addressed later). A log written by a previous
    version of tinywal cannot be opened by this one: `Open` returns
    `ErrUnsupportedFormat` and changes nothing in the log or snapshots (it may
    create `wal.lock`). To move such a log, read it with the old version
    (`Snapshot` plus `Replay`) and append it to a new log with this one. Do not
    assume that a log written by this version can be opened by a later one. An
    older tinywal that opens a log of this format reports `ErrCorruptHeader`:
    that means "newer format", not damage, so do not delete the log. See
    [Recovery](recovery.md#format-version).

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
  file into memory, and `Compact` makes a copy of the state it is given.
- **Unix only.** The ring is memory-mapped through `golang.org/x/sys/unix`.
  See [Platform notes](platforms.md).

## Caveats

- **One WAL per directory.** A second `Open` of a directory that is already
  open, in this or another process, fails with `ErrLocked`. The lock is
  advisory and works only on a local file system, for cooperating tinywal
  users on one host. Do not delete `wal.lock`. See
  [Recovery](recovery.md#one-wal-per-directory).
- **Corruption is reported only when a clean marker is available.** A
  successful `Close` writes a checksummed marker in `wal.lock`; with it, any
  damaged committed record makes `Open` fail with `ErrCorruptLog` instead of
  trimming. Without a valid marker (after an abnormal termination, or if the
  marker is lost, damaged or was not written), the default policy stops at
  the first invalid record and cannot tell a torn tail from damage; records
  behind it are dropped without an error. `RecoveryFailClosed` returns
  `ErrCorruptLog` instead, but then an ordinary unclean tail normally makes
  `Open` fail too, until you recover deliberately with the default policy. A
  crash combined with corruption in committed data is silently trimmed in the
  default mode. See [Recovery](recovery.md).
- **A failed `Append` may still be recovered.** After a crash without a clean
  close, an `Append` call is kept whole or not at all, but a call whose write
  or sync failed, or whose result you never saw, can be in the log after a
  restart. If `Close` succeeds after a failed write, the marker records the
  last successful commit and the next `Open` excludes the failed call. Calls
  refused before writing (`ErrTooLarge`, `ErrFull`, `ErrClosed`) are not
  recovered. Deduplicate if you need exactly-once processing. See
  [Recovery](recovery.md#what-survives-a-crash).
- **Any `Open` can fail on directory sync permissions.** `Open` syncs the
  log's directory and every ancestor directory, for an existing log as well as
  when creating one; if one of them cannot be synced, `Open` fails. This is
  also why every `Open`, even of an existing log and even if you only read,
  costs one directory sync per path component plus a log sync for the new
  epoch.
- **Failed log writes are sticky.** After a failed write or sync of the log,
  `Append`, `Replay`, `Compact` and `Release` fail until you reopen the WAL
  (empty and oversized `Append` calls are still answered as usual, and
  `Snapshot` still returns data). A failed snapshot-file write in `Compact` is
  not sticky. See [Appending](appending.md#after-a-failed-write).
- **Replay payloads are borrowed**, and the callback must not call back into
  the WAL, or it deadlocks. See [Replay and Snapshot](replay.md).
- **A corrupt current snapshot makes `Open` fail**, with no fallback to the
  older snapshot file. A zero-length snapshot stores no state and is not read
  or checked. See [Recovery](recovery.md).
- **Do not use `Release` and `Compact` interchangeably.** `Release` leaves the
  last compacted snapshot in place, which then no longer matches the records.
- **Close.** `Close` waits for a running flush, `Replay`, `Compact` or
  `Release`, writes and syncs the clean-close marker in `wal.lock` (one extra
  sync, on `Close` only), and then releases the file and the directory lock.
  If writing or syncing the marker fails, `Close` returns that error and tries
  to remove the marker so the next `Open` uses unclean recovery. Calls that
  start once `Close` has marked the WAL closed (`Append` that is non-empty and
  not oversized, `Replay`, `Compact`, `Release`) return `ErrClosed`;
  `Snapshot` still returns its last data, and a repeated `Close` returns
  `nil`. A call that was already waiting for its turn when `Close` started may
  still run to completion first. An empty `Append` returns `0, nil` even after
  `Close`. Do not use replayed data after `Close`, and do not call `Close`
  from a `Replay` callback.
