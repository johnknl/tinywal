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
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func mustOpenFailClosed(t testing.TB, dir string) *WAL {
	t.Helper()

	w, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: RecoveryFailClosed})
	if err != nil {
		t.Fatal(err)
	}

	return w
}

func rewriteLock(t *testing.T, dir string, b []byte) {
	t.Helper()

	if err := os.WriteFile(filepath.Join(dir, lockName), b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// A clean close makes damage to a committed frame an error, in either
// recovery policy, and Open leaves the files untouched.
func TestCleanCloseDetectsCorruption(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)
	appendCall(t, w, "a", "b")

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	flipByte(t, filepath.Join(dir, logName), frameAt(1)+oneByteFrame-1)

	before := hashFiles(t, dir)

	for _, policy := range []RecoveryPolicy{RecoveryTrim, RecoveryFailClosed} {
		if _, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: policy}); !errors.Is(err, ErrCorruptLog) {
			t.Fatalf("policy %d: err %v", policy, err)
		}

		if after := hashFiles(t, dir); after != before {
			t.Fatalf("policy %d: failed Open changed the log or snapshots", policy)
		}
	}
}

// With a clean marker, bytes after its endpoint are not part of the committed
// log, even when they contain valid-looking frames; new appends overwrite
// them and reuse the index.
func TestCleanMarkerIgnoresBytesAfterEnd(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)
	mustAppend(t, w, "a")

	// Write a complete frame beyond the last successful commit, as a failed
	// or unacknowledged write could have left it.
	abs, idx := w.durAbs, w.durIdx+1
	frame := appendFrame(nil, abs/w.ring.size, idx, w.slot.epoch, []byte("b"), true)

	if err := w.writeRing(frame, abs); err != nil {
		t.Fatal(err)
	}

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w = mustOpen(t, dir)

	if got := collect(t, w); got != "[1:a]" {
		t.Fatalf("got %s", got)
	}

	if next := mustAppend(t, w, "c"); next != 2 {
		t.Fatalf("next index %d", next)
	}

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w = mustOpen(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:a 2:c]" {
		t.Fatalf("after overwrite got %s", got)
	}
}

const tailCrashChildDir = "TINYWAL_TAIL_CRASH_CHILD"

func TestCleanMarkerExcludedTailStaysExcludedAfterCrash(t *testing.T) {
	if dir := os.Getenv(tailCrashChildDir); dir != "" {
		w := mustOpen(t, dir)
		if want, got := os.Getenv(tailCrashChildDir+"_REPLAY"), collect(t, w); got != want {
			t.Fatalf("child reopen: got %s, want %s", got, want)
		}

		if os.Getenv(tailCrashChildDir+"_RELEASE") == "1" {
			// Replace only the first old frame and release its replacement.
			// The next scan starts at the old final frame without a predecessor.
			if next := mustAppend(t, w, "d"); next != 2 {
				t.Fatalf("next index %d, want 2", next)
			}

			if err := w.Release(2); err != nil {
				t.Fatal(err)
			}
		}

		os.Exit(0) // Terminate without running Close.
	}

	t.Run("complete tail", func(t *testing.T) { testExcludedTailAfterCrash(t, false) })
	t.Run("torn first frame", func(t *testing.T) { testExcludedTailAfterCrash(t, true) })
}

func testExcludedTailAfterCrash(t *testing.T, tornFirstFrame bool) {
	t.Helper()

	dir := t.TempDir()
	crashAfterOpen := func(replay string, release bool) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCleanMarkerExcludedTailStaysExcludedAfterCrash$")

		cmd.Env = append(os.Environ(), tailCrashChildDir+"="+dir, tailCrashChildDir+"_REPLAY="+replay)
		if release {
			cmd.Env = append(cmd.Env, tailCrashChildDir+"_RELEASE=1")
		}

		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("child: %v: %s", err, out)
		}
	}

	w := mustOpen(t, dir)
	mustAppend(t, w, "a")

	// Simulate a failed flush whose bytes reached disk, with or without a
	// torn first frame.
	abs := w.durAbs
	frames := appendFrame(nil, abs/w.ring.size, w.next, w.slot.epoch, []byte("b"), false)

	frames = appendFrame(frames, (abs+uint64(len(frames)))/w.ring.size, w.next+1, w.slot.epoch, []byte("c"), true)
	if tornFirstFrame {
		frames[frameHdrLen] ^= 1
	}

	if err := w.writeRing(frames, abs); err != nil {
		t.Fatal(err)
	}

	if err := datasync(w.f); err != nil {
		t.Fatal(err)
	}

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	crashAfterOpen("[1:a]", false)
	crashAfterOpen("[1:a]", true)

	w = mustOpen(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[]" {
		t.Fatalf("reopen after Release and crash: got %s", got)
	}

	if next := mustAppend(t, w, "e"); next != 3 {
		t.Fatalf("next index %d, want 3", next)
	}
}

// An abnormal termination with an invalid frame trims by default and fails
// closed when requested. Fail-closed leaves the files untouched.
func TestUncleanRecoveryPolicies(t *testing.T) {
	setup := func(t *testing.T) string {
		t.Helper()

		dir := t.TempDir()
		w := mustOpen(t, dir)
		appendCall(t, w, "a")
		appendCall(t, w, "b")

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		markUnclean(t, dir)
		flipByte(t, filepath.Join(dir, logName), frameAt(1)+oneByteFrame-1)

		return dir
	}

	t.Run("trim", func(t *testing.T) {
		dir := setup(t)
		w := mustOpen(t, dir)

		if got := collect(t, w); got != "[1:a]" {
			t.Fatalf("got %s", got)
		}

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("fail closed", func(t *testing.T) {
		dir := setup(t)
		before := hashFiles(t, dir)

		if _, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: RecoveryFailClosed}); !errors.Is(err, ErrCorruptLog) {
			t.Fatalf("err %v", err)
		}

		if after := hashFiles(t, dir); after != before {
			t.Fatal("failed Open changed the log or snapshots")
		}

		// The explicit trim policy is the deliberate recovery path.
		w := mustOpen(t, dir)
		defer w.Close()

		if got := collect(t, w); got != "[1:a]" {
			t.Fatalf("got %s", got)
		}
	})
}

// Fail-closed also rejects a healthy unclean log: after the last valid frame
// comes the invalid terminator, and without a marker it cannot be told from
// corruption.
func TestFailClosedRejectsHealthyUncleanLog(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)
	mustAppend(t, w, "a")

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	markUnclean(t, dir)

	if _, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: RecoveryFailClosed}); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("err %v", err)
	}

	w = mustOpen(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:a]" {
		t.Fatalf("trim recovered %s", got)
	}
}

// A marker from an older epoch is stale, not clean. The new session had
// already bumped the slot epoch, so Open must use unclean recovery.
func TestStaleCleanMarkerIgnored(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)
	mustAppend(t, w, "a")

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	old, err := os.ReadFile(filepath.Join(dir, lockName))
	if err != nil {
		t.Fatal(err)
	}

	w = mustOpen(t, dir)
	mustAppend(t, w, "b")

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	rewriteLock(t, dir, old)

	if _, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: RecoveryFailClosed}); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("stale marker made Open clean: %v", err)
	}

	w = mustOpen(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:a 2:b]" {
		t.Fatalf("got %s", got)
	}
}

// A missing, truncated or damaged marker is treated as no clean close.
func TestInvalidCleanMarkerTreatedAsAbsent(t *testing.T) {
	setup := func(t *testing.T, edit func(*testing.T, string)) string {
		t.Helper()

		dir := t.TempDir()
		w := mustOpen(t, dir)
		mustAppend(t, w, "a")

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		edit(t, filepath.Join(dir, lockName))

		return dir
	}

	for name, edit := range map[string]func(*testing.T, string){
		"missing": func(t *testing.T, path string) {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		},
		"short": func(t *testing.T, path string) {
			if err := os.Truncate(path, cleanMarkerLen-1); err != nil {
				t.Fatal(err)
			}
		},
		"bad crc": func(t *testing.T, path string) {
			flipByte(t, path, cleanMarkerLen-1)
		},
		"bad magic": func(t *testing.T, path string) {
			flipByte(t, path, 4)
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := setup(t, edit)

			if _, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: RecoveryFailClosed}); !errors.Is(err, ErrCorruptLog) {
				t.Fatalf("strict err %v", err)
			}

			w := mustOpen(t, dir)
			defer w.Close()

			if got := collect(t, w); got != "[1:a]" {
				t.Fatalf("got %s", got)
			}
		})
	}
}

// Close after a failed append records the last successful boundary. A later
// Open verifies the prefix strictly and ignores whatever the failed write
// may have left behind.
func TestCloseMarkerAfterAppendFailure(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)
	mustAppend(t, w, "a")

	if err := w.f.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := w.Append([][]byte{[]byte("b")}); err == nil {
		t.Fatal("append after closing the log file succeeded")
	}

	_ = w.Close() // reports the already closed log file, after writing the marker

	w, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: RecoveryFailClosed})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	if got := collect(t, w); got != "[1:a]" {
		t.Fatalf("got %s", got)
	}

	if next := mustAppend(t, w, "c"); next != 2 {
		t.Fatalf("next index %d", next)
	}
}

// If Close cannot persist the marker, it reports an error and the next Open
// falls back to unclean recovery.
func TestCloseMarkerWriteFailure(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)
	mustAppend(t, w, "a")

	if err := w.lock.Close(); err != nil {
		t.Fatal(err)
	}

	if err := w.Close(); err == nil {
		t.Fatal("Close succeeded without persisting its marker")
	}

	if _, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: RecoveryFailClosed}); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("strict err %v", err)
	}

	w = mustOpen(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:a]" {
		t.Fatalf("got %s", got)
	}
}

func TestCleanMarkerEncoding(t *testing.T) {
	want := cleanMarker{epoch: 7, endAbs: 12345, endIdx: 99}
	b := encodeCleanMarker(want)

	if len(b) != cleanMarkerLen {
		t.Fatalf("length %d", len(b))
	}

	f, err := os.CreateTemp(t.TempDir(), "marker")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if _, err = f.WriteAt(b, 0); err != nil {
		t.Fatal(err)
	}

	got, ok, err := readCleanMarker(f)
	if err != nil || !ok || got != want {
		t.Fatalf("read (%+v, %v, %v), want %+v", got, ok, err, want)
	}

	for name, edit := range map[string]func([]byte){
		"magic":   func(b []byte) { b[4] ^= 1 },
		"version": func(b []byte) { b[8]++ },
		"epoch":   func(b []byte) { b[12] ^= 1 },
		"offset":  func(b []byte) { b[16] ^= 1 },
		"index":   func(b []byte) { b[24] ^= 1 },
		"crc":     func(b []byte) { b[0] ^= 1 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := append([]byte(nil), b...)
			edit(bad)

			if _, err = f.WriteAt(bad, 0); err != nil {
				t.Fatal(err)
			}

			if _, ok, err = readCleanMarker(f); err != nil || ok {
				t.Fatalf("damaged marker read: ok %v, err %v", ok, err)
			}
		})
	}
}

// Fail-closed recovery still creates a new log: there is no earlier session
// whose tail it could need to distrust.
func TestFailClosedCreatesNewLog(t *testing.T) {
	dir := t.TempDir()

	w, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: RecoveryFailClosed})
	if err != nil {
		t.Fatal(err)
	}

	mustAppend(t, w, "a")

	if err = w.Close(); err != nil {
		t.Fatal(err)
	}

	w = mustOpenFailClosed(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:a]" {
		t.Fatalf("got %s", got)
	}
}

func TestOpenWithOptionsChecksPolicy(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")

	if _, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: RecoveryPolicy(99)}); err == nil {
		t.Fatal("unknown recovery policy accepted")
	}

	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unknown policy touched the directory: %v", err)
	}
}

// Fail-closed recovery drops valid frames of an unfinished Append when they
// reach the end of the ring; there is no invalid frame to reject.
func TestFailClosedDropsIncompleteTrailingAppend(t *testing.T) {
	dir := t.TempDir()

	w, err := Open(dir, MinCapacity)
	if err != nil {
		t.Fatal(err)
	}

	first := []byte("a")
	if _, err = w.Append([][]byte{first}); err != nil {
		t.Fatal(err)
	}

	// Fill the rest of the ring with a valid frame that lacks BatchEnd.
	restLen := MinCapacity - int64(frameHdrLen+len(first))
	if restLen <= frameHdrLen {
		t.Fatalf("ring too small for the test: %d bytes left", restLen)
	}

	data := make([]byte, restLen-frameHdrLen)
	frame := appendFrame(nil, 0, 2, w.slot.epoch, data, false)

	if len(frame) != int(restLen) {
		t.Fatalf("frame length %d, want %d", len(frame), restLen)
	}

	if err = w.writeRing(frame, uint64(frameHdrLen+len(first))); err != nil {
		t.Fatal(err)
	}

	if err = w.Close(); err != nil {
		t.Fatal(err)
	}

	markUnclean(t, dir)

	w = mustOpenFailClosed(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:a]" {
		t.Fatalf("got %s", got)
	}

	if next := mustAppend(t, w, "b"); next != 2 {
		t.Fatalf("next index %d", next)
	}
}

// A clean marker works after Compact and Release have moved the read
// position, including into the middle of an Append call, and still catches
// damage to the remaining committed frames.
func TestCleanMarkerAfterTruncation(t *testing.T) {
	t.Run("compact all", func(t *testing.T) {
		dir := t.TempDir()
		w := mustOpen(t, dir)
		appendCall(t, w, "a", "b", "c")

		if err := w.Compact([]byte("state"), 3); err != nil {
			t.Fatal(err)
		}

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		w = mustOpenFailClosed(t, dir)
		defer w.Close()

		state, idx := w.Snapshot()
		if string(state) != "state" || idx != 3 {
			t.Fatalf("snapshot %q@%d", state, idx)
		}

		if got := collect(t, w); got != "[]" {
			t.Fatalf("got %s", got)
		}

		if next := mustAppend(t, w, "d"); next != 4 {
			t.Fatalf("next index %d", next)
		}
	})

	t.Run("compact into a call", func(t *testing.T) {
		dir := t.TempDir()
		w := mustOpen(t, dir)
		appendCall(t, w, "a", "b", "c")

		if err := w.Compact([]byte("state"), 2); err != nil {
			t.Fatal(err)
		}

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		// The remaining record is the last frame of the call and committed.
		w = mustOpenFailClosed(t, dir)

		if got := collect(t, w); got != "[3:c]" {
			t.Fatalf("got %s", got)
		}

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		flipByte(t, filepath.Join(dir, logName), frameAt(2)+oneByteFrame-1)

		if _, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: RecoveryFailClosed}); !errors.Is(err, ErrCorruptLog) {
			t.Fatalf("damaged remaining record: %v", err)
		}
	})

	t.Run("release", func(t *testing.T) {
		dir := t.TempDir()
		w := mustOpen(t, dir)
		appendCall(t, w, "a", "b", "c")

		if err := w.Release(1); err != nil {
			t.Fatal(err)
		}

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		w = mustOpenFailClosed(t, dir)
		defer w.Close()

		if got := collect(t, w); got != "[2:b 3:c]" {
			t.Fatalf("got %s", got)
		}
	})
}

// A marker with a valid checksum but an endpoint that does not match the
// committed frames is corruption, not a tail to trim.
func TestCleanMarkerEndpointMismatch(t *testing.T) {
	setup := func(t *testing.T) (string, cleanMarker) {
		t.Helper()

		dir := t.TempDir()
		w := mustOpen(t, dir)
		mustAppend(t, w, "a")

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		f, err := os.Open(filepath.Join(dir, lockName))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()

		m, ok, err := readCleanMarker(f)
		if err != nil || !ok {
			t.Fatalf("marker (%+v, %v, %v)", m, ok, err)
		}

		return dir, m
	}

	cases := map[string]func(*cleanMarker){
		"end offset too high": func(m *cleanMarker) { m.endAbs++ },
		"end offset too low":  func(m *cleanMarker) { m.endAbs-- },
		"end index too high":  func(m *cleanMarker) { m.endIdx++ },
		"end index too low":   func(m *cleanMarker) { m.endIdx-- },
		"end index max":       func(m *cleanMarker) { m.endIdx = math.MaxUint64 },
	}

	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			dir, m := setup(t)
			edit(&m)
			rewriteLock(t, dir, encodeCleanMarker(m))

			for _, policy := range []RecoveryPolicy{RecoveryTrim, RecoveryFailClosed} {
				if _, err := OpenWithOptions(dir, testCapacity, OpenOptions{Recovery: policy}); !errors.Is(err, ErrCorruptLog) {
					t.Fatalf("policy %d: err %v", policy, err)
				}
			}
		})
	}
}

// Bytes after the clean endpoint are ignored even when damaged; the marker
// decides what is committed.
func TestCleanMarkerIgnoresDamagedTail(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)
	mustAppend(t, w, "a")

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	end := int64(headerSize + frameHdrLen + 1)

	f, err := os.OpenFile(filepath.Join(dir, logName), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}

	if _, err = f.WriteAt([]byte("garbage after the clean end"), end); err != nil {
		t.Fatal(err)
	}

	f.Close()

	w = mustOpenFailClosed(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:a]" {
		t.Fatalf("got %s", got)
	}

	if next := mustAppend(t, w, "b"); next != 2 {
		t.Fatalf("next index %d", next)
	}
}
