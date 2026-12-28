# Appending and group commit

```go
first, err := w.Append([][]byte{[]byte("a"), []byte("b"), []byte("c")})
// first == 1; the records have indexes 1, 2 and 3
next, err := w.Append([][]byte{[]byte("d")})
// next == 4
```

`Append` takes a batch of records and returns the index of the first one; the
others follow consecutively. An empty batch does nothing and returns
`0, nil`, also after `Close`.

## Durability

When `Append` returns `nil`, all of its records have been written and synced
to stable storage. There is no separate flush call and nothing buffered in the
WAL that `Close` would have to write. A successful `Close` writes a
clean-close marker in `wal.lock` so a later `Open` can verify committed
records; see [Recovery](recovery.md).

After a crash, a call is recovered whole or not at all, also when it shared a
group commit; see [Recovery](recovery.md#what-survives-a-crash). Without a
clean close this includes a call whose write or sync failed, or whose result
was lost: it may still turn up after a restart, so deduplicate if you need
exactly-once processing.

Appended records are visible to `Replay` right away.

## Group commit

`WAL` is safe for concurrent use. Appends from several goroutines are
collected into one batch that is written and synced once; one waiting caller
performs the flush while the others wait, and appends arriving during a flush
form the next batch. Concurrent writers share the sync cost. For throughput,
call `Append` from many goroutines or pass several records per call; see
[Performance](performance.md).

Records of concurrent calls are numbered in the order the calls got into the
log. A call's own records are always consecutive.

A batch being collected holds at most 1024 records; an `Append` that would
exceed that waits for the current batch to be taken. A single call with more
than 1024 records is accepted: it waits for an empty batch and runs on its own.

## Errors

`Append` can refuse a batch before writing anything:

- `ErrTooLarge`: a record is over 64 MiB, or the whole batch is larger than
  the ring. It can never fit, whatever you release.
- `ErrFull`: the ring has no room for the whole batch right now. `Compact` or
  `Release` frees space.
- `ErrClosed`: the WAL was closed.

Any other error means the write or sync failed; see
[After a failed write](#after-a-failed-write). Whether those records reached
the disk is unknown; after recovery the call is there whole or not at all.

```go
first, err := w.Append(batch)

switch {
case errors.Is(err, tinywal.ErrFull):
	// free space with Compact or Release, then retry
case errors.Is(err, tinywal.ErrTooLarge):
	// retrying cannot help: split the batch or the record
case err != nil:
	// closed, or the log failed: stop using this WAL
}
```

The checks are not in one fixed order. An empty batch returns `0, nil` and an
oversized record or batch returns `ErrTooLarge` right away, even on a closed
or failed WAL. Otherwise a closed or failed WAL returns its error before
`ErrFull` is considered.

Each record takes its data plus a 28-byte header of ring space.

## After a failed write

If writing or syncing the log fails, the WAL becomes unusable: callers in
that flush get the underlying error, and later `Append` (non-empty and not
oversized), `Replay`, `Compact` and `Release` fail with an error wrapping
`tinywal: log unusable after failed write` until you `Close` and `Open` the
directory again. `Snapshot` still returns its last data. After `Close`, calls
return `ErrClosed`, and a repeated `Close` returns `nil`.

This covers failed writes or syncs of the log itself, including a `Compact` or
`Release` slot flush. A failed snapshot-file write inside `Compact` is
different: `Compact` returns the error, the log stays usable and unchanged.
See [Compaction](compaction.md#when-compact-fails).

What a later `Open` sees from the failed flush depends on how the session
ends:

- After a successful `Close`, the clean marker records the last successful
  commit before the failed flush, so the next `Open` ignores the failed call's
  bytes even if they reached disk.
- After a crash, or if `Close` fails or the marker is absent, recovery without
  a marker may keep or drop the failed call as a whole, depending on whether
  its final `BatchEnd` frame survived.

Records from earlier successful `Append` calls are unaffected. The same
uncertainty applies to a call whose result was lost to a crash. See
[Recovery](recovery.md).
