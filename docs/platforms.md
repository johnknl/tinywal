# Platform notes

## Supported systems

tinywal is tested on Linux and macOS. Mileage may vary on the BSDs. Windows
does not work: the log is memory-mapped with `mmap` and locked with `flock`
through `golang.org/x/sys/unix`. It needs Go 1.27.

## Memory-mapped reads

!!! warning "I/O errors can kill the process"
    The log is read through a memory mapping. If it cannot be read, for example
    because of a failing disk or a truncated `wal.log`, the process receives
    `SIGBUS` and crashes instead of getting an error.

## How syncs work

Every durable write ends in a file sync:

- **Linux:** `fdatasync`. The log file is preallocated and never changes size,
  so an append does not update inode metadata and `fdatasync` is enough.
- **macOS and the BSDs:** a full `fsync`
  through Go's `os.File.Sync`, which can be slower. (On macOS, Go's `Sync`
  uses `F_FULLFSYNC`.)

`Close` writes the 32-byte clean-close marker into `wal.lock` and syncs that
file with the same primitive. This is one extra sync on `Close`; append,
compaction and release paths never sync `wal.lock`.

Directory entries are also made durable: creation syncs the new entries, and
every `Open` syncs the log's directory and all ancestors (one sync per path
component) before returning. Entries left by an interrupted earlier `Open`
are durable too.

The durability promise is only as strong as the storage: if the file system or
device acknowledges syncs without writing to stable storage, records can still
be lost.

## File systems

The directory lock (`flock` on `wal.lock`) needs a local file system. On
network or FUSE file systems it may not be honoured, or may be local to one
host, so tinywal cannot stop two openers from overwriting each other.
`wal.lock` also holds the clean-close marker; if its contents are lost or
corrupt, reopening falls back to recovery without a marker (see
[Recovery](recovery.md)). The log is mapped and also written with ordinary
file writes, so the file system must support `mmap` of regular files.
Performance figures were measured on ext4; see [Performance](performance.md).
