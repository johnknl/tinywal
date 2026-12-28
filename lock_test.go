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
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

const lockChildEnv = "TINYWAL_LOCK_CHILD"

// TestLockChild is the child process of the cross-process lock tests: it
// opens the directory in the environment and reports the result. With
// "hold" it keeps the WAL open until its standard input closes.
func TestLockChild(t *testing.T) {
	dir := os.Getenv(lockChildEnv)
	if dir == "" {
		t.Skip("helper for the lock tests")
	}

	w, err := Open(dir, testCapacity)

	switch {
	case errors.Is(err, ErrLocked):
		say("locked")
		return
	case err != nil:
		say("error: " + err.Error())
		return
	}

	say("opened")

	if os.Getenv(lockChildEnv+"_HOLD") != "" {
		_, _ = bufio.NewReader(os.Stdin).ReadByte()
	}

	_ = w.Close()
}

func say(s string) { _, _ = fmt.Fprintln(os.Stdout, s) }

func startChild(t *testing.T, dir string, hold bool) (*bufio.Reader, func()) {
	t.Helper()

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLockChild$")

	cmd.Env = append(os.Environ(), lockChildEnv+"="+dir)

	if hold {
		cmd.Env = append(cmd.Env, lockChildEnv+"_HOLD=1")
	}

	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}

	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}

	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}

	return bufio.NewReader(out), func() {
		_ = in.Close()
		_ = cmd.Wait()
	}
}

// AC1, same process.
func TestSecondOpenIsLocked(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)

	if _, err := Open(dir, testCapacity); !errors.Is(err, ErrLocked) {
		t.Fatalf("second open: %v", err)
	}

	// The refused Open does not disturb the first.
	mustAppend(t, w, "a")

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w = mustOpen(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:a]" {
		t.Fatalf("got %s", got)
	}
}

// AC1, another process.
func TestLockAcrossProcesses(t *testing.T) {
	t.Run("parent holds", func(t *testing.T) {
		dir := t.TempDir()
		w := mustOpen(t, dir)

		out, wait := startChild(t, dir, false)
		defer wait()

		line, _ := out.ReadString('\n')
		if line != "locked\n" {
			t.Fatalf("child said %q", line)
		}

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("child holds", func(t *testing.T) {
		dir := t.TempDir()

		out, wait := startChild(t, dir, true)

		line, _ := out.ReadString('\n')
		if line != "opened\n" {
			wait()
			t.Fatalf("child said %q", line)
		}

		if _, err := Open(dir, testCapacity); !errors.Is(err, ErrLocked) {
			wait()
			t.Fatalf("open while the child holds: %v", err)
		}

		wait() // the child closes and exits

		mustOpen(t, dir).Close()
	})
}

// AC2: a failed Open releases the lock, and Close keeps wal.lock.
func TestFailedOpenReleasesLock(t *testing.T) {
	notLocked := func(t *testing.T, dir string) {
		t.Helper()

		w, err := Open(dir, testCapacity)
		if errors.Is(err, ErrLocked) {
			t.Fatal("lock still held after a failed Open")
		}

		if err == nil {
			w.Close()
		}
	}

	t.Run("bad capacity", func(t *testing.T) {
		dir := t.TempDir()

		if _, err := Open(dir, MinCapacity-1); err == nil {
			t.Fatal("open succeeded")
		}

		if _, err := os.Stat(filepath.Join(dir, logName)); err == nil {
			t.Fatal("log created for a rejected capacity")
		}

		for _, name := range snapNames {
			if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
				t.Fatalf("%s created for a rejected capacity", name)
			}
		}

		notLocked(t, dir)
	})

	t.Run("corrupt header", func(t *testing.T) {
		dir := t.TempDir()
		mustOpen(t, dir).Close()
		flipByte(t, filepath.Join(dir, logName), 8)
		flipByte(t, filepath.Join(dir, logName), slotSize+8)

		if _, err := Open(dir, testCapacity); !errors.Is(err, ErrCorruptHeader) {
			t.Fatalf("err %v", err)
		}

		notLocked(t, dir)
	})

	t.Run("corrupt snapshot", func(t *testing.T) {
		dir := t.TempDir()
		w := mustOpen(t, dir)
		mustAppend(t, w, "a")

		if err := w.Compact([]byte("state"), 1); err != nil {
			t.Fatal(err)
		}

		file := snapNames[w.slot.snapFile]
		w.Close()
		flipByte(t, filepath.Join(dir, file), 0)

		if _, err := Open(dir, testCapacity); !errors.Is(err, ErrCorruptSnapshot) {
			t.Fatalf("err %v", err)
		}

		notLocked(t, dir)
	})

	t.Run("close keeps wal.lock", func(t *testing.T) {
		dir := t.TempDir()
		mustOpen(t, dir).Close()

		if _, err := os.Stat(filepath.Join(dir, lockName)); err != nil {
			t.Fatal(err)
		}
	})
}

// AC5: a new log has all its files, and Compact never creates one.
func TestSnapshotFilesPrecreated(t *testing.T) {
	dir := t.TempDir()
	w := mustOpen(t, dir)

	defer w.Close()

	for _, name := range []string{logName, lockName, snapNames[0], snapNames[1]} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}

	mustAppend(t, w, "a")

	target := filepath.Join(dir, snapNames[1-w.slot.snapFile])
	if err := os.Remove(target); err != nil {
		t.Fatal(err)
	}

	if err := w.Compact([]byte("state"), 1); err == nil {
		t.Fatal("compact succeeded without its snapshot file")
	}

	if _, err := os.Stat(target); err == nil {
		t.Fatal("compact created the snapshot file")
	}

	if idx := mustAppend(t, w, "b"); idx != 2 {
		t.Fatalf("append after a failed compact: index %d", idx)
	}

	if got := collect(t, w); got != "[1:a 2:b]" {
		t.Fatalf("got %s", got)
	}
}

// A new log in a nested path, with every directory created.
func TestOpenNestedDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b", "c")

	w := mustOpen(t, dir)
	mustAppend(t, w, "x")
	w.Close()

	w = mustOpen(t, dir)
	defer w.Close()

	if got := collect(t, w); got != "[1:x]" {
		t.Fatalf("got %s", got)
	}
}

// Open fails, and releases the lock and the half-made log, when a directory
// it must sync cannot be synced.
func TestOpenCreatesDirectoryWithDotComponents(t *testing.T) {
	base := t.TempDir()

	w := mustOpen(t, base+"/new/./nested/.")
	defer w.Close()

	if _, err := Open(filepath.Join(base, "new", "nested"), testCapacity); !errors.Is(err, ErrLocked) {
		t.Fatalf("canonical path: got %v, want ErrLocked", err)
	}
}

func TestOpenFailsWhenParentSyncFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read any directory")
	}

	parent := filepath.Join(t.TempDir(), "p")
	if err := os.Mkdir(parent, 0o750); err != nil {
		t.Fatal(err)
	}

	if err := os.Chmod(parent, 0o300); err != nil { // writable, not readable
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.Chmod(parent, 0o750) })

	dir := filepath.Join(parent, "wal")

	if _, err := Open(dir, testCapacity); err == nil {
		t.Fatal("open succeeded although the parent cannot be synced")
	}

	if err := os.Chmod(parent, 0o750); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(filepath.Join(dir, logName)); err == nil {
		t.Fatal("log left behind")
	}

	mustOpen(t, dir).Close()
}

// A retry after a failed creation syncs every ancestor entry again, not only
// the directories the retry itself creates (I4). Observed through an ancestor
// that cannot be opened for syncing: the retry must fail on it. There is no
// production hook to observe syncs with (D8).
func TestOpenRetrySyncsAncestors(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read any directory")
	}

	t.Chdir(t.TempDir())

	dir := filepath.Join("a", "b", "wal")

	// Creates a/b/wal, then fails the capacity check.
	if _, err := Open(dir, MinCapacity-1); err == nil {
		t.Fatal("open succeeded")
	}

	// Searchable and writable, but not readable: a can be walked through but
	// not synced.
	if err := os.Chmod("a", 0o300); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.Chmod("a", 0o750) })

	if _, err := Open(dir, testCapacity); err == nil {
		t.Fatal("retry succeeded without syncing the entry of b in a")
	}

	if err := os.Chmod("a", 0o750); err != nil {
		t.Fatal(err)
	}

	mustOpen(t, dir).Close()
}

// An existing log whose directory entries may still be in the cache only (the
// creating Open died after the rename) has them synced by every later Open,
// before it acknowledges anything, and is never removed for it (I4). Observed
// through an ancestor that cannot be opened for syncing.
func TestOpenSyncsAncestorsOfExistingLog(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read any directory")
	}

	t.Chdir(t.TempDir())

	dir := filepath.Join("a", "b", "wal")
	mustOpen(t, dir).Close() // the log now exists

	if err := os.Chmod("a", 0o300); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.Chmod("a", 0o750) })

	if _, err := Open(dir, testCapacity); err == nil {
		t.Fatal("open of an existing log succeeded without syncing the entry of b in a")
	}

	if err := os.Chmod("a", 0o750); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(filepath.Join(dir, logName)); err != nil {
		t.Fatalf("existing log removed: %v", err)
	}

	mustOpen(t, dir).Close()
}

// The directory that is created, opened and synced is the one the OS reaches
// through the path as given: P/link/../wal with link -> Q/inner is Q/wal. The
// path is built by string, as filepath.Join would clean it.
func TestOpenResolvesSymlinkBeforeDotDot(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read any directory")
	}

	base := t.TempDir()
	p, q := filepath.Join(base, "P"), filepath.Join(base, "Q")

	if err := os.MkdirAll(filepath.Join(q, "inner"), 0o750); err != nil {
		t.Fatal(err)
	}

	if err := os.Mkdir(p, 0o750); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(filepath.Join(q, "inner"), filepath.Join(p, "link")); err != nil {
		t.Fatal(err)
	}

	raw := p + "/link/../wal"

	// Q, the real parent, cannot be synced: Open must fail on it, and not
	// succeed by syncing P.
	if err := os.Chmod(q, 0o300); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.Chmod(q, 0o750) })

	if _, err := Open(raw, testCapacity); err == nil {
		t.Fatal("open succeeded without syncing the real parent")
	}

	if err := os.Chmod(q, 0o750); err != nil {
		t.Fatal(err)
	}

	mustOpen(t, raw).Close()

	if _, err := os.Stat(filepath.Join(q, "wal", logName)); err != nil {
		t.Fatalf("log not in the resolved directory: %v", err)
	}

	if _, err := os.Stat(filepath.Join(p, "wal")); err == nil {
		t.Fatal("a directory was created at the cleaned path")
	}
}
