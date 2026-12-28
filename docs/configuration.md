# Configuration

There are two entry points:

```go
w, err := tinywal.Open(dir, capacity)
```

and, when you want to choose how recovery treats a log without a clean-close
marker:

```go
w, err := tinywal.OpenWithOptions(dir, capacity, tinywal.OpenOptions{
	Recovery: tinywal.RecoveryFailClosed,
})
```

`Open` is `OpenWithOptions` with the zero options. The zero recovery policy is
`RecoveryTrim`, which trims an invalid tail after an abnormal termination;
`RecoveryFailClosed` returns `ErrCorruptLog` instead. The policy is checked
before the directory is created or touched, and an unknown value is an error.
A matching clean-close marker always makes damage in the committed records an
error, whichever policy is chosen. See [Recovery](recovery.md).

## `dir`

The directory that holds the log. `Open` creates it (and missing parents) if
needed, with mode `0750`; files are created with mode `0600`, subject to your
umask. It contains:

| File | Content |
|---|---|
| `wal.log` | The two header slots followed by the ring. |
| `snap.0`, `snap.1` | Snapshots, written alternately by `Compact`. Both are created, empty, together with the log. |
| `wal.lock` | Holds the directory lock while a WAL is open, and the checksummed clean-close marker written by a successful `Close`. Created by `Open`, never removed. |
| `wal.log.tmp` | Only while a new log is being created, or left by a crash until the next attempt. |

Do not modify or delete these files, `wal.lock` included, and do not put two
WALs in one directory: a second `Open` of an open directory fails with
`ErrLocked`. See [Recovery](recovery.md#one-wal-per-directory). A log written
by an older version of tinywal is refused with `ErrUnsupportedFormat`; see
[Recovery](recovery.md#format-version).

## `capacity`

The size of the ring in bytes. It is used only when the log is created:

- `capacity` must be at least `tinywal.MinCapacity` (4096). A smaller value
  makes `Open` fail with an ordinary error before creating the log or snapshot
  files. (The directory, if missing, and `wal.lock` may already have been
  created.)
- For an existing log `capacity` is ignored, even if it differs from the real
  one; passing `0` is fine. There is no resizing.
- `wal.log` is zero-filled and synced at creation, so it takes `capacity`
  plus 8 KiB of disk space up front, and creating a large log takes time in
  proportion to its size. The file never grows or shrinks afterwards.

Choose `capacity` so the ring can hold all records written between two
compactions, with some headroom. Each record costs its length plus a small
fixed header (currently 28 bytes), and a batch must fit as a whole. A single
record can be at most 64 MiB; a record or batch larger than the ring
returns `ErrTooLarge`.

The snapshot files are separate from the ring and are not limited by
`capacity`. A snapshot file keeps the size of the largest state written to it
so far, even if later states are smaller. `Open` reads the whole current
snapshot file into memory.

The ring is memory-mapped in full when the log is opened.
