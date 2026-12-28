# tinywal

A minimal write-ahead log for Go: one fixed-size, preallocated log file used
as a ring, crash-safe snapshots, and group commit. `Append` returns once its
records are on stable storage.

```
go get github.com/johnknl/tinywal
```

Requires Go 1.27 and a Unix-like OS (`mmap` through `golang.org/x/sys/unix`).

## Usage

```go
w, err := tinywal.Open(dir, 64<<20) // ring capacity, used when creating the log
if err != nil {
	return err
}
defer w.Close()

// Recover: the snapshot, then every record after it.
state, _ := w.Snapshot()
restore(state)

err = w.Replay(func(index uint64, data []byte) error {
	return apply(index, data) // data is only valid during the call
})

// Append a batch: consecutive indexes, durable when Append returns.
first, err := w.Append([][]byte{rec1, rec2}) // first is rec1's index

// Free ring space, storing the state that covers it...
err = w.Compact(stateBytes, upTo)
// ...or without a snapshot, when the state is durable elsewhere.
err = w.Release(upTo)
```

Runnable examples are in [`example_test.go`](example_test.go).

## Documentation

The full documentation is published at
<https://johnknl.github.io/tinywal/>. It covers concepts, quick start,
appending and group commit, replay, compaction, the recovery and failure model,
configuration, limits and caveats, platform notes and performance.

The source is in [`docs/`](docs/index.md) and is built with
[MkDocs](https://www.mkdocs.org/): `make docs` serves it locally with live reload.

Note that this version writes a versioned on-disk format. There is no
automatic upgrade yet: a log written by a previous version of tinywal cannot
be opened (`Open` returns `ErrUnsupportedFormat` and changes nothing in the log
or snapshots, though it may create `wal.lock`). To move it, read it with the
old version (`Snapshot` plus `Replay`) and append it to a new log. See
[Recovery](docs/recovery.md#format-version).

Recovery distinguishes a clean close from an abnormal termination. A
successful `Close` writes a small checksummed marker into `wal.lock`; with it,
a later `Open` fails with `ErrCorruptLog` if any committed record is damaged
instead of trimming the log. After an abnormal termination (or if the marker
is lost or damaged), `Open` trims at the first invalid frame by default;
`OpenWithOptions` with `RecoveryFailClosed` returns `ErrCorruptLog` instead, at
the cost of normally refusing any unclean shutdown until you recover
deliberately with the default policy. `Close` adds one sync for the marker; no
sync is added to `Append`. See [Recovery](docs/recovery.md).

Only one WAL can be open on a directory (`ErrLocked`); the directory also
holds a `wal.lock` file that must not be deleted.

## Performance

Reported results, measured on an AMD Ryzen 9 5950X, ext4 on NVMe, Linux.
Every `Append` is durable when it returns.

| Benchmark                     | 16 B records | 4 KiB records |
|-------------------------------|-------------:|--------------:|
| 1 writer, 1 record per call   |    2,400 /s  |     2,300 /s  |
| 1 writer, 100 per call        |    233 k/s   |      69 k/s   |
| 16 writers, 1 per call        |     21 k/s   |      18 k/s   |
| 16 writers, 200 per call      |    1.9 M/s   |     151 k/s   |
| 1024 writers, 1 per call      |    590 k/s   |     106 k/s   |

Replay reads about 47 M records/s without allocating. `Compact` with a 4 KiB
state takes about 0.9 ms, `Release` about 0.45 ms; compacting every 5 ms
under 16 concurrent writers costs about 1% of append throughput.

```
make bench                       # run once; compare only with bench-compare
make bench-compare BASE=<rev>    # interleaved A/B against a revision
```

The fsync-bound numbers are only comparable within one interleaved run on one
machine; Linux is the target platform.

## Testing

```
go test -race ./...                 # unit tests, examples, fuzz seed corpus
go test -short ./...                # skips the 64 MiB max-record test
go test -fuzz FuzzOps -fuzztime 1m  # also FuzzCorruption, FuzzSlot
gremlins unleash                    # mutation testing, see .gremlins.yaml
```
