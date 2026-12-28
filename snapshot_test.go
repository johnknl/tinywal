// MIT License
//
// Copyright (C) 2026 John Kleijn
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package tinywal

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

// stressTimeout bounds every wait in the stress test, so a failure cannot hang
// the suite.
const stressTimeout = 10 * time.Second

// waitFor polls cond until it holds, and fails the test after stressTimeout.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(stressTimeout)

	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}

		time.Sleep(50 * time.Microsecond)
	}
}

// Snapshot never pairs a new index with old bytes, even when Compact's slot
// rides another caller's flush (AC4). The state encodes its own index.
func TestSnapshotPairCoherent(t *testing.T) {
	rounds := 300
	if testing.Short() {
		rounds = 30
	}

	w, err := Open(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	// Cleanups run last in, first out: a failed round releases its Replay and
	// stops its reader before Close waits for them.
	t.Cleanup(func() { _ = w.Close() })

	mustAppend(t, w, "seed") // Replay needs a live record to call back

	for round := range rounds {
		hold, release := make(chan struct{}), make(chan struct{})

		var releaseOnce sync.Once

		unblock := func() { releaseOnce.Do(func() { close(release) }) }

		t.Cleanup(unblock)

		// A Replay holds busy, so the Append and the Compact queue behind it
		// and share the next flush.
		go func() {
			_ = w.Replay(func(uint64, []byte) error {
				close(hold)
				<-release

				return nil
			})
		}()

		select {
		case <-hold:
		case <-time.After(stressTimeout):
			t.Fatal("Replay never started")
		}

		// The Replay holds busy, so durIdx cannot move until it is released:
		// this is the index the Compact below covers. It leaves the Append's
		// record live for the next round's Replay.
		up := idx0(w)

		var wg sync.WaitGroup

		wg.Go(func() {
			if _, aerr := w.Append([][]byte{[]byte("x")}); aerr != nil {
				t.Error(aerr)
			}
		})

		// Wait for the Append to be queued, then queue the Compact.
		waitFor(t, "the Append to queue", func() bool {
			w.mu.Lock()
			defer w.mu.Unlock()

			return w.open.n > 0
		})

		wg.Go(func() {
			if cerr := w.Compact([]byte(strconv.FormatUint(up, 10)), up); cerr != nil {
				t.Error(cerr)
			}
		})

		stop := make(chan struct{})

		var stopOnce sync.Once

		halt := func() { stopOnce.Do(func() { close(stop) }) }

		t.Cleanup(halt)

		var readers sync.WaitGroup

		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				state, index := w.Snapshot()
				if index > 0 && string(state) != strconv.FormatUint(index, 10) {
					t.Errorf("round %d: state %q with index %d", round, state, index)
					return
				}
			}
		})

		// Release the Replay only once the Compact's slot is queued, so that
		// the Append and the Compact certainly share one flush.
		waitFor(t, "the Compact to queue", func() bool {
			w.mu.Lock()
			defer w.mu.Unlock()

			return w.open.slot != nil
		})

		unblock()

		finished := make(chan struct{})

		go func() {
			wg.Wait()
			close(finished)
		}()

		select {
		case <-finished:
		case <-time.After(stressTimeout):
			t.Fatal("Append and Compact did not finish")
		}

		halt()
		readers.Wait()
	}
}

// idx0 is the last durable index.
func idx0(w *WAL) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.durIdx
}

// A failed flush changes neither the slot nor the snapshot state.
func TestFailedFlushPublishesNothing(t *testing.T) {
	w := mustOpen(t, t.TempDir())
	mustAppend(t, w, "a")

	if err := w.Compact([]byte("1"), 1); err != nil {
		t.Fatal(err)
	}

	mustAppend(t, w, "b")

	before := w.slot

	if err := w.f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := w.Compact([]byte("2"), 2); err == nil {
		t.Fatal("compact succeeded")
	}

	state, idx := w.Snapshot()
	if string(state) != "1" || idx != 1 || w.slot != before {
		t.Fatalf("published %q %d %+v", state, idx, w.slot)
	}

	_ = w.Close()
}

// When another caller leads the flush that carries Compact's slot, the slot
// and the snapshot state become visible in the same step under mu.
func TestRiderSlotPublishedWithState(t *testing.T) {
	w := mustOpen(t, t.TempDir())
	defer w.Close()

	mustAppend(t, w, "a")

	if err := w.acquire(); err != nil { // like a running Replay
		t.Fatal(err)
	}

	done := make(chan error)

	go func() { done <- w.Compact([]byte("S"), 1) }()

	for {
		w.mu.Lock()
		queued := w.open.slot != nil
		w.mu.Unlock()

		if queued {
			break
		}
	}

	// Lead the flush from here, as an appender would.
	w.mu.Lock()
	w.busy = false

	if err := w.commit(w.open); err != nil {
		t.Fatal(err)
	}

	slotIdx, state := w.slot.snapIdx, string(w.snapData)
	w.mu.Unlock()

	if slotIdx != 1 || state != "S" {
		t.Fatalf("published slot index %d with state %q", slotIdx, state)
	}

	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
