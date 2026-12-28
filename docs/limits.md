# Limits and caveats

!!! warning "On-disk format and upgrades"
    The format carries a version, but there is no automatic upgrade. A log
    from another version is refused with `ErrUnsupportedFormat` and is not
    changed (though `wal.lock` may be created). Read it with the version that
    wrote it (`Snapshot` plus `Replay`) and append to a new log with this one.
    An older tinywal opening a newer log reports `ErrCorruptHeader`, not
    damage: do not delete the log. Do not assume a later version can open this
    log either. See [Recovery](recovery.md#format-version).

## Limits

- **Fixed capacity.** The ring size is chosen at creation and cannot change.
  When full, `Append` returns `ErrFull` until you `Compact` or `Release`.
- **Record size.** At most 64 MiB per record, and a whole batch must fit in
  the ring. Both return `ErrTooLarge`.
- **Batch collection.** A batch being collected holds at most 1024 records. A
  larger `Append` waits for an empty batch and runs on its own; this is not a
  limit on `Append` size.
- **Snapshots are held in memory.** `Open` reads the whole current snapshot
  file, and `Compact` copies the state it is given.
- **Unix only.** The ring is memory-mapped through `golang.org/x/sys/unix`.
  See [Platform notes](platforms.md).

## Caveats

- **One WAL per directory.** A second `Open`, in this or another process,
  fails with `ErrLocked`. The lock is advisory and works only on a local file
  system for cooperating tinywal users. Do not delete `wal.lock`. See
  [Recovery](recovery.md#one-wal-per-directory).
- **Corruption is reported only with a clean marker.** A successful `Close`
  writes a checksummed marker in `wal.lock`; with it, damage to committed
  records fails `Open` with `ErrCorruptLog` instead of trimming. Without a
  valid marker (abnormal termination, marker loss/damage, failed marker
  write), default `Open` drops records from the first invalid frame silently;
  `RecoveryFailClosed` returns `ErrCorruptLog` instead but also normally
  refuses any unclean tail. Crash plus corruption in committed data is
  silently trimmed by default. See [Recovery](recovery.md).
- **A failed `Append` may still be recovered.** Without a clean close, a call
  whose write or sync failed, or whose result you never saw, may be in the log
  after restart. If `Close` succeeds after the failure, the marker excludes
  the failed flush. Refused calls (`ErrTooLarge`, `ErrFull`, `ErrClosed`) are
  never recovered. Deduplicate for exactly-once processing. See
  [Recovery](recovery.md#what-survives-a-crash).
- **Any `Open` can fail on directory sync permissions.** `Open` syncs the
  log's directory and every ancestor, for existing and new logs alike. Every
  `Open` therefore costs one directory sync per path component plus one log
  sync for the new epoch.
- **Failed log writes are sticky.** After a failed write or sync of the log,
  `Append`, `Replay`, `Compact` and `Release` fail until you reopen (empty and
  oversized `Append` calls are still answered normally, and `Snapshot` still
  returns data). A failed snapshot-file write in `Compact` is not sticky. See
  [Appending](appending.md#after-a-failed-write).
- **Replay payloads are borrowed**, and the callback must not call back into
  the WAL or it deadlocks. See [Replay and Snapshot](replay.md).
- **A corrupt current snapshot makes `Open` fail** with no fallback to the
  older snapshot. A zero-length snapshot stores no state and is not read. See
  [Recovery](recovery.md).
- **Do not mix `Release` and `Compact`.** `Release` leaves the last snapshot
  in place, which then no longer matches the records.
- **Close.** `Close` waits for a running flush, `Replay`, `Compact` or
  `Release`, writes and syncs the clean-close marker (one extra sync on
  `Close`), then releases the file and lock. If the marker write or sync
  fails, `Close` returns that error and tries to remove the marker so the next
  `Open` uses unclean recovery. Calls that start after `Close` marks the WAL
  closed (`Append` when non-empty and not oversized, `Replay`, `Compact`,
  `Release`) return `ErrClosed`; `Snapshot` still returns its last data and a
  repeated `Close` returns `nil`. A call already waiting when `Close` starts
  may finish first. An empty `Append` returns `0, nil` even after `Close`. Do
  not call `Close` from a `Replay` callback.
