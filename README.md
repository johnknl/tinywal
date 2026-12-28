# tinywal

A minimal write-ahead log for Go: a fixed-size ring, crash-safe snapshots, and
group commit. `Append` returns only once its records are durable on stable
storage.

```
go get github.com/johnknl/tinywal
```

Requires Go 1.27. Tested on Linux and macOS; mileage may vary on the BSDs.
Windows does not work.

## Usage

```go
w, err := tinywal.Open(dir, 64<<20) // capacity used when creating the log
if err != nil {
	return err
}
defer w.Close()

// Recover the snapshot, then every record after it.
state, _ := w.Snapshot()
restore(state)

err = w.Replay(func(index uint64, data []byte) error {
	return apply(index, data) // data is only valid during the call
})

// Append a batch: consecutive indexes, durable when Append returns.
first, err := w.Append([][]byte{rec1, rec2}) // first is rec1's index

// Free ring space, storing the covered state as a snapshot...
err = w.Compact(stateBytes, upTo)
// ...or without a snapshot, when the state is durable elsewhere.
err = w.Release(upTo)
```

Runnable examples are in [`example_test.go`](example_test.go).

## Properties

- **Durable, atomic appends.** Records are appended with consecutive indexes.
  Concurrent appends share a sync, and each `Append` call survives a crash
  whole or not at all.
- **Fixed-size ring.** The log is created once at a fixed capacity and reused
  as old records are freed by `Compact` or `Release`.
- **Crash-safe snapshots.** Snapshots are written alternately, so a crash
  during `Compact` leaves either the old state or the new one, never a mix.
- **Recovery.** A clean close lets the next `Open` verify committed records
  and report damage instead of trimming. After an abnormal termination, the
  log recovers to the last complete append by default, with an opt-in
  fail-closed mode.
- **Single owner.** One WAL can be open on a directory at a time.

## Documentation

The full documentation is published at
<https://johnknl.github.io/tinywal/>. Its source is in [`docs/`](docs/index.md)
and is built with [MkDocs](https://www.mkdocs.org/): `make docs` serves it
locally with live reload.
