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
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Records of one byte: a frame is frameHdrLen+1 bytes.
const oneByteFrame = frameHdrLen + 1

func appendCall(t *testing.T, w *WAL, records ...string) {
	t.Helper()

	b := make([][]byte, len(records))
	for i, r := range records {
		b[i] = []byte(r)
	}

	if _, err := w.Append(b); err != nil {
		t.Fatal(err)
	}
}

// frameAt is the file offset of the k-th (0-based) one-byte frame from the
// start of the ring.
func frameAt(k int) int64 { return int64(headerSize + k*oneByteFrame) }

// patchFrame changes the frame at file offset off through edit and writes it
// back with a valid checksum, like a writer that meant it.
func patchFrame(t *testing.T, path string, off int64, edit func(frame []byte)) {
	t.Helper()

	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	frame := make([]byte, oneByteFrame)
	if _, err = f.ReadAt(frame, off); err != nil {
		t.Fatal(err)
	}

	edit(frame)
	binary.LittleEndian.PutUint32(frame, crc32.Checksum(frame[4:], crcTable))

	if _, err = f.WriteAt(frame, off); err != nil {
		t.Fatal(err)
	}
}

// AC7: [A B C*][D E F*] with E torn recovers A B C; with all frames valid,
// all six.
func TestRecoveryKeepsWholeCalls(t *testing.T) {
	setup := func(t *testing.T) (dir string) {
		t.Helper()

		dir = t.TempDir()
		w := mustOpen(t, dir)

		appendCall(t, w, "A", "B", "C")
		appendCall(t, w, "D", "E", "F")
		w.Close()

		return dir
	}

	t.Run("all valid", func(t *testing.T) {
		w := mustOpen(t, setup(t))
		defer w.Close()

		if got := collect(t, w); got != "[1:A 2:B 3:C 4:D 5:E 6:F]" {
			t.Fatalf("got %s", got)
		}
	})

	t.Run("E torn", func(t *testing.T) {
		dir := setup(t)
		markUnclean(t, dir)
		flipByte(t, filepath.Join(dir, logName), frameAt(4)+oneByteFrame-1)

		w := mustOpen(t, dir)
		defer w.Close()

		if got := collect(t, w); got != "[1:A 2:B 3:C]" {
			t.Fatalf("got %s", got)
		}

		if idx := mustAppend(t, w, "G"); idx != 4 {
			t.Fatalf("next index %d", idx)
		}
	})

	t.Run("last call lacks its end", func(t *testing.T) {
		dir := setup(t)
		markUnclean(t, dir)

		// F is valid but without BatchEnd, as if the call was never finished.
		patchFrame(t, filepath.Join(dir, logName), frameAt(5), func(f []byte) { f[7] &^= 0x80 })

		w := mustOpen(t, dir)
		defer w.Close()

		if got := collect(t, w); got != "[1:A 2:B 3:C]" {
			t.Fatalf("got %s", got)
		}
	})
}

// A single call that is torn anywhere recovers none of its records.
func TestTornCallRecoversNothing(t *testing.T) {
	for k := range 3 {
		dir := t.TempDir()
		w := mustOpen(t, dir)

		appendCall(t, w, "A", "B", "C")
		w.Close()
		markUnclean(t, dir)

		flipByte(t, filepath.Join(dir, logName), frameAt(k)+oneByteFrame-1)

		w = mustOpen(t, dir)

		if got := collect(t, w); got != "[]" {
			t.Fatalf("torn frame %d: got %s", k, got)
		}

		if idx := mustAppend(t, w, "X"); idx != 1 {
			t.Fatalf("torn frame %d: next index %d", k, idx)
		}

		w.Close()
	}
}

// The stale frames of a torn call do not come back behind a new call.
func TestTornCallDoesNotComeBack(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)

	appendCall(t, w, "a", "b")
	appendCall(t, w, "c", "d")
	appendCall(t, w, "e", "f")
	w.Close()
	markUnclean(t, dir)

	// d is torn; e and f stay intact behind it.
	flipByte(t, filepath.Join(dir, logName), frameAt(3)+oneByteFrame-1)

	w = mustOpen(t, dir)
	if got := collect(t, w); got != "[1:a 2:b]" {
		t.Fatalf("got %s", got)
	}

	appendCall(t, w, "x") // overwrites c; d is torn, e and f are stale
	w.Close()

	w = mustOpen(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:a 2:b 3:x]" {
		t.Fatalf("got %s", got)
	}
}

// A read position inside an earlier call, after Compact or Release, keeps the
// rest of that call.
func TestReadPositionInsideCall(t *testing.T) {
	for _, name := range []string{"compact", "release"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			w := mustOpen(t, dir)

			appendCall(t, w, "a", "b", "c")

			var err error
			if name == "compact" {
				err = w.Compact([]byte("s"), 1)
			} else {
				err = w.Release(1)
			}

			if err != nil {
				t.Fatal(err)
			}

			appendCall(t, w, "d", "e")
			w.Close()

			w = mustOpen(t, dir)
			if got := collect(t, w); got != "[2:b 3:c 4:d 5:e]" {
				t.Fatalf("got %s", got)
			}

			w.Close()
			markUnclean(t, dir)

			// With the later call torn, the rest of the first one stays.
			flipByte(t, filepath.Join(dir, logName), frameAt(4)+oneByteFrame-1)

			w = mustOpen(t, dir)
			defer w.Close()

			if got := collect(t, w); got != "[2:b 3:c]" {
				t.Fatalf("got %s", got)
			}
		})
	}
}

// Calls that cross the end of the ring recover whole.
func TestCallsAcrossRingWrap(t *testing.T) {
	dir := t.TempDir()

	w, err := Open(dir, MinCapacity)
	if err != nil {
		t.Fatal(err)
	}

	var live []string // the records of the calls still in the ring

	next := 0

	for range 60 {
		call := make([]string, 3)
		for i := range call {
			next++
			call[i] = fmt.Sprintf("%d:%s", next, strings.Repeat("r", 90))
		}

		b := [][]byte{[]byte(call[0]), []byte(call[1]), []byte(call[2])}

		for {
			_, aerr := w.Append(b)
			if aerr == nil {
				break
			}

			// Free the oldest call.
			if err = w.Release(w.lastDurable() - uint64(len(live)) + 3); err != nil {
				t.Fatal(err)
			}

			live = live[3:]
		}

		live = append(live, call...)
	}

	if w.slot.readAbs < MinCapacity {
		t.Fatal("the ring never wrapped")
	}

	w.Close()

	w, err = Open(dir, MinCapacity)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	var got []string

	if err = w.Replay(func(_ uint64, d []byte) error { got = append(got, string(d)); return nil }); err != nil {
		t.Fatal(err)
	}

	if fmt.Sprint(got) != fmt.Sprint(live) {
		t.Fatalf("recovered %d records, want %d", len(got), len(live))
	}
}

// Length bits other than BatchEnd are not flags: a frame that sets one is
// invalid, even with a valid checksum.
func TestOtherHighLengthBitsAreInvalid(t *testing.T) {
	for _, bit := range []uint{27, 30} {
		dir := t.TempDir()
		w := mustOpen(t, dir)
		mustAppend(t, w, "a")
		mustAppend(t, w, "b")
		w.Close()
		markUnclean(t, dir)

		patchFrame(t, filepath.Join(dir, logName), frameAt(1), func(f []byte) {
			binary.LittleEndian.PutUint32(f[4:], binary.LittleEndian.Uint32(f[4:])|1<<bit)
		})

		w = mustOpen(t, dir)

		if got := collect(t, w); got != "[1:a]" {
			t.Fatalf("bit %d: got %s", bit, got)
		}

		w.Close()
	}
}

// A length field with every high bit set is a bad frame, not a panic.
func TestHugeLengthFieldWithBatchEnd(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)
	mustAppend(t, w, "a")
	mustAppend(t, w, "b")
	w.Close()
	markUnclean(t, dir)

	f, err := os.OpenFile(filepath.Join(dir, logName), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}

	if _, err = f.WriteAt([]byte{0xff, 0xff, 0xff, 0xff}, frameAt(1)+4); err != nil {
		t.Fatal(err)
	}

	f.Close()

	w = mustOpen(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:a]" {
		t.Fatalf("got %s", got)
	}
}

// No call spans an epoch change: frames of a later epoch do not extend a call
// that is still open.
func TestCallDoesNotSpanEpochs(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)

	appendCall(t, w, "a")
	appendCall(t, w, "b", "c")
	w.Close()

	mustOpen(t, dir).Close() // the slot's epoch is 2 now
	markUnclean(t, dir)

	// Give c, the end of the call that b opens, epoch 2 by hand: the slot
	// allows it, but a call cannot span an epoch change.
	path := filepath.Join(dir, logName)
	patchFrame(t, path, frameAt(2), func(f []byte) {
		binary.LittleEndian.PutUint32(f[24:], 2)
	})

	w = mustOpen(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:a]" {
		t.Fatalf("got %s", got)
	}
}
