# Configuration

```go
w, err := tinywal.Open(dir, capacity)

// Or choose how recovery treats a log without a clean-close marker:
w, err := tinywal.OpenWithOptions(dir, capacity, tinywal.OpenOptions{
	Recovery: tinywal.RecoveryFailClosed,
})
```

`Open` uses the zero `OpenOptions`: `RecoveryTrim`, which trims an invalid
tail after an abnormal termination. `RecoveryFailClosed` returns
`ErrCorruptLog` instead. The policy is checked before the directory is
created or touched; an unknown value is an error. A matching clean-close
marker always makes damage in committed records an error. See
[Recovery](recovery.md).

## `dir`

The directory that holds the log. `Open` creates it (and missing parents) with
mode `0750`; files are created with mode `0600`, subject to your umask. It
contains:

| File | Content |
|---|---|
| `wal.log` | The two header slots followed by the ring. |
| `snap.0`, `snap.1` | Snapshots, written alternately by `Compact`. Both are created, empty, with the log. |
| `wal.lock` | The directory lock while open, and the clean-close marker after a clean `Close`. Created by `Open`, never removed. |
| `wal.log.tmp` | Only while creating a log, or left by a crash until the next attempt. |

Do not modify or delete these files, `wal.lock` included, and do not put two
WALs in one directory: a second `Open` fails with `ErrLocked`. A header slot
that specifies an unknown version makes `Open` fail with
`ErrUnsupportedFormat`; see [Recovery](recovery.md#format-version).

## `capacity`

Ring size in bytes. It is used only when the log is created:

- `capacity` must be at least `tinywal.MinCapacity` (4096). A smaller value
  fails before creating the log or snapshots. (The directory, if missing, and
  `wal.lock` may already have been created.)
- For an existing log `capacity` is ignored, even if different; passing `0` is
  fine. There is no resizing.
- `wal.log` is zero-filled and synced at creation, taking `capacity` plus
  8 KiB of disk space up front. The file never grows or shrinks afterwards.

Choose `capacity` for all records written between compactions, with headroom.
Each record costs its length plus a 28-byte header, and a batch must fit as a
whole. A single record can be at most 64 MiB; a record or batch larger than
the ring returns `ErrTooLarge`.

Snapshot files are separate from the ring and not limited by `capacity`. Each
keeps the size of the largest state written to it so far. `Open` reads the
whole current snapshot file into memory. The ring is memory-mapped in full
when the log is opened.
