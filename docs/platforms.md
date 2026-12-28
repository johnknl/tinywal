# Platform notes

## Supported systems

tinywal needs a Unix-like operating system: the log is memory-mapped with
`mmap` through `golang.org/x/sys/unix`. Windows is not supported. It needs Go
1.27.

## How syncs work

Every durable write ends in a sync of the file:

- **Linux:** `fdatasync`. The log file is preallocated and never changes size,
  so an append does not change the file's metadata and `fdatasync` is enough;
  it skips the extra inode update that `fsync` would do.
- **Other Unix-like systems (for example macOS and the BSDs):** a full
  `fsync` through Go's `os.File.Sync`. It can be slower than `fdatasync`.
  (On macOS, Go's `Sync` asks the drive to flush its cache with
  `F_FULLFSYNC`.)

`Close` also writes the 32-byte clean-close marker into `wal.lock` and syncs
that file with `fdatasync` (or `fsync` where needed). This is one extra sync
on `Close`; the append, compaction and release paths never sync `wal.lock`.
The write grows `wal.lock` from empty to the marker size on the first clean
close, and `fdatasync` covers the size metadata needed to read it back.

Directory entries are made durable too: creating a log syncs its directory and
every ancestor directory, and every `Open` of an existing log likewise syncs
the log's directory and all ancestors (one directory sync per path component)
before returning. Directory entries left behind by an interrupted earlier
`Open` are durable too.

tinywal's durability promise ("durable when `Append` returns") is only as
strong as the storage's: if the file system or device acknowledges syncs
without writing to stable storage, records can still be lost.

## File systems

The directory lock (`flock` on `wal.lock`) needs a local file system. On
network or FUSE file systems it may not be honoured, or may be local to one
host; there, tinywal cannot stop two openers from overwriting each other.
`wal.lock` also carries the clean-close marker; if a file system loses or
corrupts its contents, reopening falls back to recovery without a marker (see
[Recovery](recovery.md)). The log file is mapped and also written through
ordinary file writes, so it needs a file system that supports `mmap` of
regular files. Performance figures in this documentation were measured on
ext4; see [Performance](performance.md).
