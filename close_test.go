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
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func okOrClosed(err error) bool {
	return err == nil || errors.Is(err, ErrClosed) || errors.Is(err, ErrFull)
}

// Close racing with Compact, Release, Append and Replay never crashes, and a
// reopen recovers every Append that returned nil (AC3).
func TestCloseRacesWithEverything(t *testing.T) {
	iterations := 15
	if testing.Short() {
		iterations = 5
	}

	for it := range iterations {
		dir := t.TempDir()

		w, err := Open(dir, 1<<20)
		if err != nil {
			t.Fatal(err)
		}

		// Many live frames make the header walk in truncate long.
		pre := make([][]byte, 500)
		for i := range pre {
			pre[i] = []byte("pre")
		}

		if _, err = w.Append(pre); err != nil {
			t.Fatal(err)
		}

		var (
			mu    sync.Mutex
			acked = map[string]bool{}
			wg    sync.WaitGroup
		)

		wg.Go(func() {
			for i := 0; ; i++ {
				rec := fmt.Sprintf("r%d-%d", it, i)

				_, aerr := w.Append([][]byte{[]byte(rec)})
				if aerr != nil {
					if !okOrClosed(aerr) {
						t.Error(aerr)
					}

					return
				}

				mu.Lock()
				acked[rec] = true
				mu.Unlock()
			}
		})

		// Only the pre-filled records are released, so every record the
		// appender got an ack for must survive.
		wg.Go(func() {
			for {
				if cerr := w.Compact([]byte("s"), 500); errors.Is(cerr, ErrClosed) {
					return
				} else if cerr != nil {
					t.Error(cerr)
					return
				}
			}
		})

		wg.Go(func() {
			for {
				if rerr := w.Release(500); errors.Is(rerr, ErrClosed) {
					return
				} else if rerr != nil {
					t.Error(rerr)
					return
				}
			}
		})

		wg.Go(func() {
			for {
				perr := w.Replay(func(uint64, []byte) error { return nil })
				if errors.Is(perr, ErrClosed) {
					return
				}
			}
		})

		time.Sleep(time.Duration(it%5) * time.Millisecond)

		if err = w.Close(); err != nil {
			t.Fatal(err)
		}

		wg.Wait()

		w, err = Open(dir, 1<<20)
		if err != nil {
			t.Fatal(err)
		}

		got := map[string]bool{}

		if err = w.Replay(func(_ uint64, d []byte) error { got[string(d)] = true; return nil }); err != nil {
			t.Fatal(err)
		}

		_ = w.Close()

		mu.Lock()

		for rec := range acked {
			if !got[rec] {
				t.Errorf("iteration %d: acknowledged %q lost", it, rec)
			}
		}

		mu.Unlock()
	}
}

// Close called while Compact holds truncMu waits for it.
func TestCloseWaitsForTruncation(t *testing.T) {
	w := mustOpen(t, t.TempDir())
	mustAppend(t, w, "a")

	w.truncMu.Lock()

	done := make(chan error)

	go func() { done <- w.Close() }()

	select {
	case err := <-done:
		t.Fatalf("Close returned while truncMu was held: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	w.truncMu.Unlock()

	if err := <-done; err != nil {
		t.Fatal(err)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}

	if err := w.Compact([]byte("x"), 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("compact after close: %v", err)
	}

	if err := w.Release(1); !errors.Is(err, ErrClosed) {
		t.Fatalf("release after close: %v", err)
	}
}

func TestCloseRejectsNewWorkWhileWaitingForReplay(t *testing.T) {
	w, err := Open(t.TempDir(), MinCapacity)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := w.Append([][]byte{make([]byte, MinCapacity-frameHdrLen)}); err != nil {
		t.Fatal(err)
	}

	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		unblock := make(chan struct{})

		replayed := make(chan error, 1)
		go func() {
			replayed <- w.Replay(func(uint64, []byte) error {
				close(entered)
				<-unblock

				return nil
			})
		}()

		<-entered

		closed := make(chan error, 1)
		go func() { closed <- w.Close() }()

		synctest.Wait()

		if _, err := w.Append([][]byte{nil}); !errors.Is(err, ErrClosed) {
			t.Errorf("append after Close started: got %v, want ErrClosed", err)
		}

		lateReplay := make(chan error, 1)
		go func() { lateReplay <- w.Replay(func(uint64, []byte) error { return nil }) }()

		synctest.Wait()

		select {
		case err := <-lateReplay:
			if !errors.Is(err, ErrClosed) {
				t.Errorf("replay after Close started: got %v, want ErrClosed", err)
			}
		default:
			t.Error("new Replay did not return while Close waited")
		}

		close(unblock)

		if err := <-replayed; err != nil {
			t.Error(err)
		}

		if err := <-closed; err != nil {
			t.Error(err)
		}
	})
}
