# Quick start

```go
package main

import (
	"fmt"
	"log"

	"github.com/johnknl/tinywal"
)

func main() {
	// Create the log with a 64 MiB ring, or open it if it already exists.
	w, err := tinywal.Open("data/wal", 64<<20)
	if err != nil {
		log.Fatal(err)
	}
	defer w.Close()

	// Recover: first the snapshot (empty on a fresh log), then every record
	// after it.
	state, last := w.Snapshot()
	fmt.Printf("snapshot: %q covers records up to %d\n", state, last)

	err = w.Replay(func(index uint64, data []byte) error {
		fmt.Println("replayed", index, string(data)) // string() copies data
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}

	// Append a batch. It is on stable storage when Append returns.
	first, err := w.Append([][]byte{[]byte("set a=1"), []byte("set b=2")})
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("appended from index", first)
}
```

Run it twice: the second run replays the records of the first.

- `Open` creates the directory and log if needed; `capacity` only matters at
  creation and is ignored for an existing log.
- `Snapshot` returns the latest snapshot and the last index it covers;
  `Replay` then visits every record after it.
- `Append` takes a batch, gives the records consecutive indexes and returns
  the first one.
- `Close` waits for running work, writes and syncs the clean-close marker,
  then releases the file and lock. Acknowledged records are already durable if
  the process dies without closing, but the next `Open` then treats it as an
  abnormal termination and trims an invalid tail by default. See
  [Recovery](recovery.md).

An append-only log eventually fills up; add `Compact` or `Release` calls (see
[Compaction](compaction.md)). A complete tested cycle is in
[`example_test.go`](https://github.com/johnknl/tinywal/blob/main/example_test.go).
