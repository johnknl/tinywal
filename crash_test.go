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
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

// These tests check the atomicity of Append under the fault model of the
// design: bytes that a flush wrote but did not yet sync may reach the disk in
// any subset, at 512-byte sector granularity. They build the disk images
// byte by byte: the log before a flush, plus a subset of the sectors that the
// flush changed. Recovery sees only bytes, so no hook in the production code
// is needed.

const (
	sector        = 512
	crashCapacity = 4096
	padding       = 120
)

// flushSpec describes one group commit: calls Append calls of per records
// each, and optionally a truncation (Compact or Release) whose slot rides
// along.
type flushSpec struct {
	truncate   func(w *WAL) error
	tag        string
	calls, per int
}

// record makes a record that names its call and position, long enough that a
// call spans several sectors.
func record(tag string, call, i int) string {
	return fmt.Sprintf("%s-%d-%d-%s", tag, call, i, strings.Repeat("p", padding))
}

func readLog(t *testing.T, dir string) []byte {
	t.Helper()

	b, err := os.ReadFile(filepath.Join(dir, logName))
	if err != nil {
		t.Fatal(err)
	}

	return b
}

func replayAll(t *testing.T, w *WAL) []string {
	t.Helper()

	var out []string

	if err := w.Replay(func(_ uint64, d []byte) error { out = append(out, string(d)); return nil }); err != nil {
		t.Fatal(err)
	}

	return out
}

// flushRecord is what one group commit changed.
type flushRecord struct {
	before  []byte    // wal.log before the flush; everything in it is durable
	after   []byte    // wal.log after it
	snaps   [2][]byte // snapshot files after it (synced before any slot refers to them)
	base    []string  // the live records before the flush
	calls   [][]string
	changed []int // the sectors of wal.log that differ
}

// captureFlush runs the calls and the compaction of spec as one group
// commit on w: they queue behind a held flush slot and share the next flush.
func captureFlush(t *testing.T, w *WAL, dir string, sp flushSpec) flushRecord {
	t.Helper()

	rec := flushRecord{before: readLog(t, dir), base: replayAll(t, w)}

	if err := w.acquire(); err != nil { // holds the flush slot, like a Replay
		t.Fatal(err)
	}

	var wg sync.WaitGroup

	for c := range sp.calls {
		wg.Go(func() {
			b := make([][]byte, sp.per)
			for i := range b {
				b[i] = []byte(record(sp.tag, c, i))
			}

			if _, err := w.Append(b); err != nil {
				t.Error(err)
			}
		})
	}

	for {
		w.mu.Lock()
		n := w.open.n
		w.mu.Unlock()

		if n == sp.calls*sp.per {
			break
		}
	}

	if sp.truncate != nil {
		wg.Go(func() {
			if err := sp.truncate(w); err != nil {
				t.Error(err)
			}
		})

		for {
			w.mu.Lock()
			queued := w.open.slot != nil
			w.mu.Unlock()

			if queued {
				break
			}
		}
	}

	w.release()
	wg.Wait()

	if t.Failed() {
		t.FailNow()
	}

	rec.after = readLog(t, dir)
	for i, name := range snapNames {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}

		rec.snaps[i] = b
	}

	// The calls, in the order the log holds them.
	full := replayAll(t, w)
	added := full[len(full)-sp.calls*sp.per:]

	for c := 0; c < sp.calls; c++ {
		rec.calls = append(rec.calls, added[c*sp.per:(c+1)*sp.per])
	}

	for s := 0; s < len(rec.after)/sector; s++ {
		if !bytes.Equal(rec.before[s*sector:(s+1)*sector], rec.after[s*sector:(s+1)*sector]) {
			rec.changed = append(rec.changed, s)
		}
	}

	return rec
}

// masks returns the subsets of n sectors to try: all of them when n is
// small, else the empty and the full set, every set missing or holding a
// single sector, and random ones.
func masks(n, random int, rng *rand.Rand) []uint64 {
	if n <= 8 {
		out := make([]uint64, 1<<n)
		for i := range out {
			out[i] = uint64(i)
		}

		return out
	}

	full := uint64(1)<<n - 1
	out := []uint64{0, full}

	for i := range n {
		out = append(out, uint64(1)<<i, full&^(uint64(1)<<i))
	}

	for range random {
		out = append(out, rng.Uint64()&full)
	}

	return out
}

// image is wal.log with the subset of the flush's sectors that mask selects.
func (r flushRecord) image(mask uint64) []byte {
	img := slices.Clone(r.before)

	for i, s := range r.changed {
		if mask&(1<<i) != 0 {
			copy(img[s*sector:(s+1)*sector], r.after[s*sector:(s+1)*sector])
		}
	}

	return img
}

// matches finds which of the variants plus a prefix of whole calls equals got,
// returning the variant and the number of calls, or -1.
func (r flushRecord) matches(got []string, variants [][]string) (variant, calls int) {
	for v, base := range variants {
		for k := 0; k <= len(r.calls); k++ {
			want := slices.Clone(base)
			for _, c := range r.calls[:k] {
				want = append(want, c...)
			}

			if slices.Equal(got, want) {
				return v, k
			}
		}
	}

	return -1, -1
}

// explore recovers every chosen image of the flush and checks it: the live
// records are a prefix of whole calls on top of a variant, recovery is the
// same when repeated, and the recovered log keeps working without bringing
// back a stale frame.
func explore(t *testing.T, r flushRecord, variants [][]string, state func(v int) (string, uint64), random int, seed int64) {
	t.Helper()

	dir := t.TempDir()
	rng := rand.New(rand.NewSource(seed))

	if len(r.changed) > 60 {
		t.Fatalf("flush touched %d sectors", len(r.changed))
	}

	for _, mask := range masks(len(r.changed), random, rng) {
		files := map[string][]byte{logName: r.image(mask), snapNames[0]: r.snaps[0], snapNames[1]: r.snaps[1]}
		for name, b := range files {
			if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
				t.Fatal(err)
			}
		}

		w := mustOpen(t, dir)
		got := replayAll(t, w)
		st, idx := w.Snapshot()

		v, k := r.matches(got, variants)
		if v < 0 {
			t.Fatalf("mask %b of %d sectors: recovered %d records that are no prefix of whole calls", mask, len(r.changed), len(got))
		}

		if wantState, wantIdx := state(v); string(st) != wantState || idx != wantIdx {
			t.Fatalf("mask %b: snapshot %q@%d with variant %d", mask, st, idx, v)
		}

		if mask == 0 && (v != 0 || k != 0) {
			t.Fatalf("no sector written, yet variant %d with %d calls", v, k)
		}

		if mask == uint64(1)<<len(r.changed)-1 && k != len(r.calls) {
			t.Fatalf("every sector written, yet only %d of %d calls", k, len(r.calls))
		}

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		// Recovery repeated.
		w = mustOpen(t, dir)

		if again := replayAll(t, w); !slices.Equal(again, got) {
			t.Fatalf("mask %b: second recovery differs", mask)
		}

		// The log keeps working, and no stale frame returns behind new ones.
		marker := fmt.Sprintf("after-%b", mask)

		_, appendErr := w.Append([][]byte{[]byte(marker)})
		if appendErr != nil && !errors.Is(appendErr, ErrFull) {
			t.Fatal(appendErr)
		}

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		w = mustOpen(t, dir)

		want := got
		if appendErr == nil {
			want = append(slices.Clone(got), marker)
		}

		if final := replayAll(t, w); !slices.Equal(final, want) {
			t.Fatalf("mask %b: after a new append, recovered %d records, want %d", mask, len(final), len(want))
		}

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func noSnapshot(int) (string, uint64) { return "", 0 }

// prep brings a log to a state with everything durable, then runs a flush on it.
func crashLog(t *testing.T, prep func(*testing.T, *WAL)) (*WAL, string) {
	t.Helper()

	return crashLogSized(t, crashCapacity, prep)
}

// crashLogSized is crashLog with a ring of the given capacity.
func crashLogSized(t *testing.T, capacity int64, prep func(*testing.T, *WAL)) (*WAL, string) {
	t.Helper()

	dir := t.TempDir()

	w, err := Open(dir, capacity)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = w.Close() })

	if prep != nil {
		prep(t, w)
	}

	return w, dir
}

// AC6: a flush that holds several Append calls.
func TestCrashImagesWholeCalls(t *testing.T) {
	sp := flushSpec{tag: "f", calls: 4, per: 3}

	w, dir := crashLog(t, func(t *testing.T, w *WAL) { appendCall(t, w, "durable") })
	r := captureFlush(t, w, dir, sp)

	explore(t, r, [][]string{r.base}, noSnapshot, 150, 1)
}

// AC6, larger flushes: on a bigger ring one flush changes more sectors than
// masks tries exhaustively, so the subsets are the empty, the full, every
// single-sector and every all-but-one set, plus seeded random samples.
func TestCrashImagesLargeFlushSampled(t *testing.T) {
	const ring = 64 << 10

	w, dir := crashLogSized(t, ring, func(t *testing.T, w *WAL) { appendCall(t, w, "durable") })
	r := captureFlush(t, w, dir, flushSpec{tag: "L", calls: 10, per: 3})

	n := len(r.changed)
	if n <= 8 {
		t.Fatalf("the flush changed %d sectors; the sampled branch needs more than 8", n)
	}

	full := uint64(1)<<n - 1
	got := masks(n, 0, rand.New(rand.NewSource(1)))

	for _, want := range []uint64{0, full, 1, uint64(1) << (n - 1), full &^ 1} {
		if !slices.Contains(got, want) {
			t.Fatalf("mask %b missing from the %d sectors' subsets", want, n)
		}
	}

	if len(got) >= 1<<n {
		t.Fatalf("%d subsets of %d sectors: not sampled", len(got), n)
	}

	for seed := int64(1); seed <= 2; seed++ {
		explore(t, r, [][]string{r.base}, noSnapshot, 60, seed)
	}
}

// The same, with the flush crossing the end of the ring.
func TestCrashImagesAcrossRingWrap(t *testing.T) {
	sp := flushSpec{tag: "w", calls: 3, per: 2}

	w, dir := crashLog(t, func(t *testing.T, w *WAL) {
		pad := strings.Repeat("x", 100)

		for w.endAbs%w.ring.size < w.ring.size-500 {
			appendCall(t, w, pad)

			if err := w.Release(w.lastDurable()); err != nil {
				t.Fatal(err)
			}
		}

		appendCall(t, w, "durable")
	})

	if w.endAbs%w.ring.size < w.ring.size-500 {
		t.Fatal("the flush would not cross the end of the ring")
	}

	r := captureFlush(t, w, dir, sp)

	explore(t, r, [][]string{r.base}, noSnapshot, 150, 2)
}

// After a crash the next session starts a new epoch; its flushes, and the
// stale frames of the torn one, are told apart by it.
func TestCrashImagesAcrossEpochs(t *testing.T) {
	w, dir := crashLog(t, func(t *testing.T, w *WAL) { appendCall(t, w, "durable") })
	first := captureFlush(t, w, dir, flushSpec{tag: "one", calls: 3, per: 3})
	rng := rand.New(rand.NewSource(3))

	n := 0

	for _, mask := range masks(len(first.changed), 12, rng) {
		if mask == 0 || n >= 14 {
			continue
		}

		n++

		// The next session starts from this torn image.
		second := t.TempDir()
		files := map[string][]byte{logName: first.image(mask), snapNames[0]: first.snaps[0], snapNames[1]: first.snaps[1]}

		for name, b := range files {
			if err := os.WriteFile(filepath.Join(second, name), b, 0o600); err != nil {
				t.Fatal(err)
			}
		}

		w2 := mustOpen(t, second)
		r := captureFlush(t, w2, second, flushSpec{tag: "two", calls: 3, per: 2})

		explore(t, r, [][]string{r.base}, noSnapshot, 40, int64(mask))

		_ = w2.Close()
	}
}

// AC6 and AC11: the read position inside a call, after Compact or Release,
// and the flush that carries the slot that moves it.
func TestCrashImagesDuringTruncation(t *testing.T) {
	for _, name := range []string{"compact", "release"} {
		t.Run(name, func(t *testing.T) {
			w, dir := crashLog(t, func(t *testing.T, w *WAL) {
				appendCall(t, w, record("old", 0, 0), record("old", 0, 1), record("old", 0, 2))
			})

			sp := flushSpec{tag: "t", calls: 2, per: 2}
			if name == "compact" {
				sp.truncate = func(w *WAL) error { return w.Compact([]byte("S"), 1) }
			} else {
				sp.truncate = func(w *WAL) error { return w.Release(1) }
			}

			r := captureFlush(t, w, dir, sp)

			released := [][]string{r.base, r.base[1:]} // the slot reached the disk, or not

			state := func(v int) (string, uint64) {
				if name == "compact" && v == 1 {
					return "S", 1
				}

				return "", 0
			}

			explore(t, r, released, state, 150, 4)
		})
	}
}
