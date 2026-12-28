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

// Package tinywal is a minimal write-ahead log: one fixed-size, preallocated
// log file used as a ring, two header slots that say where the live records
// start, snapshots in two files paired with the slots, and group commit so
// that concurrent appenders share a single sync.
//
// # Directory
//
// A WAL owns its directory. Open takes an exclusive, non-blocking flock on
// wal.lock, which it creates if missing and never removes, and holds it until
// Close; a second Open of the same directory, in this or another process,
// fails with ErrLocked. The lock is advisory: it protects cooperating tinywal
// users on one host and a local file system, not against other programs and
// not on network file systems where flock is not honoured. The directory
// holds wal.log, snap.0, snap.1 and wal.lock, and none of them may be deleted.
// The lock file also stores a small checksummed clean-close marker written by
// a successful Close; it does not affect flock.
//
// # Format
//
// The log file is laid out as:
//
//	slot 0 (4 KiB) | slot 1 (4 KiB) | ring (capacity bytes)
//
// A slot (format version 1) is 64 bytes at the start of its 4 KiB block, the
// rest of which is zero:
//
//	crc32c(4) | seq(8) | readAbs(8) | readIdx(8) | snapIdx(8) | snapLen(8) |
//	snapCRC(4) | epoch(4) | marker(1) = 0xFF | snapFile(1) | reserved(2) |
//	magic(4) = "TWAL" | version(4) = 1
//
// The checksum covers bytes 4 to 63. Before versions existed, snapFile sat
// where the marker is, and every reader of that format rejects a value of 2 or
// more, so older binaries cannot mistake a version 1 slot for a valid one.
//
// The valid slot with the higher seq is current; updates always overwrite
// the other slot, so a torn slot write falls back to the previous one.
// Open classifies both slots before it writes anything. A slot with the
// magic and another version, or a valid slot of the format before versions,
// makes Open fail with ErrUnsupportedFormat and leave every file untouched:
// there is no automatic upgrade. Positions in the ring are absolute byte
// offsets that only grow; the ring position is abs % capacity and the
// generation, the number of times the ring has wrapped, is abs / capacity.
//
// A frame in the ring is:
//
//	crc32c(4) | lenFlags(4) | gen(8) | index(8) | epoch(4) | data(len)
//
// Bits 0 to 30 of lenFlags hold len, at most 64 MiB; bit 31 is BatchEnd,
// which Append sets on the last frame of each call and nowhere else. The
// crc covers everything after itself, the flag included. Frames are
// contiguous and wrap byte by byte past the end of the ring.
//
// A successful Close writes a clean-close marker at the start of wal.lock:
//
//	crc32c(4) | magic(4) = "TWCL" | version(4) = 1 | epoch(4) |
//	endAbs(8) | endIdx(8)
//
// The crc covers bytes 4 to 31, and endAbs/endIdx identify the last
// successfully committed record. A marker is ignored when it is short,
// damaged, of another version, or has an epoch different from the current
// slot.
//
// # Recovery
//
// A successful Close writes a checksummed clean marker into wal.lock, holding
// the session epoch and the position just past the last successfully
// committed record. Open accepts that marker only for the current slot's
// epoch. With it, Open verifies every frame from the slot's read position to
// the marker's end and fails with ErrCorruptLog on any invalid frame; bytes
// after the marker are ignored. The marker does not change the locking.
//
// Without a matching clean marker, Open assumes an abnormal termination. It
// walks from the current slot's read position and accepts frames with a good
// crc, the right generation and index, no flag but BatchEnd, and an epoch
// that is no lower than the frame before and no higher than the slot's. The
// default recovery policy trims at the first invalid frame: the write
// position is just past the last frame with BatchEnd, valid frames behind it
// belong to a call that did not complete, and a new call overwrites them.
// With RecoveryFailClosed in OpenOptions, an invalid frame on that path makes
// Open fail with ErrCorruptLog instead. A log that Open has just created has
// nothing to recover and opens under either policy. Leftovers from earlier
// trips around the ring have an older generation; leftovers of a call torn by
// a crash have an older epoch, because every Open starts a new epoch and
// stores it in a slot first, and no call spans an epoch change.
//
// A crash can persist, in any subset and order, bytes that were written but
// not yet synced, at sector granularity. A call whose Append returned an
// error, or whose result was lost, may still be recovered complete if the
// process does not close cleanly afterwards. Without a clean marker, damage
// to bytes that were already synced cannot be told from a torn tail, so the
// default policy drops it silently; fail-closed recovery refuses instead, but
// then any unclean termination normally ends at an invalid frame and needs
// deliberate recovery. If the marker itself is lost, damaged or not written,
// the same fallback applies. The guarantees assume that the device honours
// fdatasync.
//
// # Snapshots
//
// A snapshot lives in snap.0 or snap.1, which Open creates, empty, together
// with the log. Compact writes the new snapshot into the file the current
// slot does not use, never creating a file, then writes the other slot, so a
// crash at any point leaves a current slot whose snapshot is intact. Freeing
// ring space never needs ring space, so a full ring can always be emptied.
// Snapshot returns the state and index that Compact stored together.
package tinywal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

const (
	logName      = "wal.log"
	slotSize     = 4096
	headerSize   = 2 * slotSize
	slotLen      = 64 // the bytes of a slot block that carry meaning
	slotMarker   = 0xFF
	slotMagic    = "TWAL"
	slotVersion  = 1
	frameHdrLen  = 4 + 4 + 8 + 8 + 4
	maxRecord    = 64 << 20
	batchEnd     = 1 << 31 // flag in the frame's length field: last frame of an Append
	maxBatchSize = 1024
	dirPerm      = 0o750
	filePerm     = 0o600

	// MinCapacity is the smallest ring Open accepts.
	MinCapacity = 4096
)

var snapNames = [2]string{"snap.0", "snap.1"}

var (
	// ErrClosed is returned by calls on a closed WAL.
	ErrClosed = errors.New("tinywal: closed")
	// ErrTooLarge is returned by Append for a record, or a batch, that cannot fit in the ring.
	ErrTooLarge = errors.New("tinywal: record too large")
	// ErrFull is returned by Append when the ring has no room for the records.
	// Compact or Release frees space.
	ErrFull = errors.New("tinywal: log full")
	// ErrCorruptHeader is returned by Open when neither header slot is valid.
	ErrCorruptHeader = errors.New("tinywal: corrupt header")
	// ErrCorruptSnapshot is returned by Open when the current snapshot fails its checksum.
	ErrCorruptSnapshot = errors.New("tinywal: corrupt snapshot")
	// ErrCorruptLog is returned by Open when a frame in the committed range
	// declared by a clean-close marker is invalid or does not match its
	// endpoint, or when fail-closed recovery meets an invalid frame without
	// a clean-close marker.
	ErrCorruptLog = errors.New("tinywal: corrupt log")
	// ErrLocked is returned by Open when another open WAL, in this process or
	// another, holds the directory.
	ErrLocked = errors.New("tinywal: directory is in use by another WAL")
	// ErrUnsupportedFormat is returned by Open for a log written by an older
	// tinywal format, or by a newer version. Nothing in the log or snapshots
	// was changed.
	ErrUnsupportedFormat = errors.New("tinywal: unsupported log format")

	crcTable = crc32.MakeTable(crc32.Castagnoli)
)

// RecoveryPolicy selects what Open does with an invalid frame when there is
// no matching clean-close marker. A valid clean marker always makes an
// invalid frame in the committed range an ErrCorruptLog.
type RecoveryPolicy uint8

const (
	// RecoveryTrim treats the first invalid frame as the end of an unclean
	// log, keeps the prefix through the last BatchEnd, and discards the rest.
	// It is the default and allows automatic recovery after a crash.
	RecoveryTrim RecoveryPolicy = iota
	// RecoveryFailClosed returns ErrCorruptLog when an unclean log contains
	// an invalid frame and still drops valid frames of an unfinished Append
	// that reach the end of the ring. Since an unclean log normally ends with
	// invalid bytes, this usually requires deliberate recovery with
	// RecoveryTrim. A newly created log opens normally.
	RecoveryFailClosed
)

// OpenOptions configures Open. The zero value is the default behaviour.
type OpenOptions struct {
	// Recovery is the policy for an abnormal termination, identified by the
	// absence of a matching clean-close marker. The zero value is RecoveryTrim.
	Recovery RecoveryPolicy
}

// slot is the durable pointer to the live part of the log.
type slot struct {
	seq      uint64
	readAbs  uint64 // absolute position of the first live frame
	readIdx  uint64 // index of the first live frame
	snapIdx  uint64 // last index covered by the snapshot
	snapLen  uint64
	snapCRC  uint32
	epoch    uint32 // epoch of the session that wrote this slot
	snapFile uint8
}

type batch struct {
	err   error
	slot  *slot  // a header slot to write with this batch, if any
	state []byte // the snapshot state slot refers to, valid if snapshot
	buf   []byte
	start uint64 // absolute position of buf[0]
	last  uint64 // index of the last record in buf
	n     int
	done  bool

	snapshot bool // slot comes with a new snapshot state
}

// WAL is safe for concurrent use.
type WAL struct {
	err      error
	f        *os.File
	open     *batch
	root     *os.Root
	lock     *os.File // holds the directory lock and clean marker until Close
	cond     sync.Cond
	scratch  []byte
	snapData []byte
	mapped   []byte
	ring     ring
	slot     slot
	cur      int
	endAbs   uint64
	durAbs   uint64
	durIdx   uint64
	next     uint64
	mu       sync.Mutex
	truncMu  sync.Mutex // serializes Compact, Release and Close; taken before mu
	busy     bool
	policy   RecoveryPolicy
}

// Open opens the WAL in dir, creating the directory and the log with a ring
// of capacity bytes if they do not exist. For an existing log, capacity is
// ignored.
//
// Open first takes the directory lock (see the package comment) and returns
// ErrLocked if another open WAL holds it. It creates wal.lock if missing and
// never removes it. A new log is created in the current format, with snap.0
// and snap.1. Every Open, for an existing log too, syncs the directory entries
// on the path to the log before it returns, so that an interrupted earlier
// Open cannot leave an acknowledged log in the cache only. That costs one
// directory sync per path component. It refuses a log written by an older
// tinywal format, or by a newer version, with ErrUnsupportedFormat before
// writing anything to the log or snapshots (wal.lock may already have been
// created); there is no automatic upgrade, so to move such a log, read it
// with the version that wrote it (Snapshot and Replay) and append it to a
// new log. Open recovers to the last complete Append and starts a new epoch.
// With a matching clean-close marker it verifies every committed frame and
// fails with ErrCorruptLog on any damage. It returns ErrCorruptHeader,
// ErrCorruptSnapshot or ErrCorruptLog for damage, and wraps OS errors. On any
// error it releases everything it acquired, the lock included.
//
// Open uses the default OpenOptions, which trims an invalid tail when no
// clean-close marker matches. Use OpenWithOptions to choose fail-closed
// recovery.
func Open(dir string, capacity int64) (*WAL, error) {
	return OpenWithOptions(dir, capacity, OpenOptions{})
}

// OpenWithOptions is Open with explicit options. It fails before touching
// disk when opts contains an unknown recovery policy.
func OpenWithOptions(dir string, capacity int64, opts OpenOptions) (*WAL, error) {
	if opts.Recovery != RecoveryTrim && opts.Recovery != RecoveryFailClosed {
		return nil, fmt.Errorf("tinywal: unknown recovery policy %d", opts.Recovery)
	}

	// One resolved identity for creating, opening and syncing: Clean would
	// differ from the OS where a symlink precedes "..".
	if err := mkdirAll(dir); err != nil {
		return nil, err
	}

	dir, err := resolve(dir)
	if err != nil {
		return nil, err
	}

	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}

	lock, err := lockDir(root)
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}

	w, err := open(root, lock, capacity, syncPaths(dir), opts.Recovery)
	if err != nil {
		return nil, errors.Join(err, root.Close(), lock.Close())
	}

	return w, nil
}

// resolve returns the absolute path of dir with every symlink resolved, so
// that it names the directory the OS reaches through the path as given.
func resolve(dir string) (string, error) {
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}

	// Only now is it safe to clean lexically: nothing is left to resolve,
	// except possibly the working directory.
	abs, err := filepath.Abs(resolved)
	if err != nil {
		return "", err
	}

	return filepath.EvalSymlinks(abs)
}

// splitLast splits path at its last separator without cleaning it, so that
// the OS still resolves "..", after a symlink, as it would for dir.
func splitLast(path string) (parent, name string) {
	path = strings.TrimRight(path, string(filepath.Separator))

	i := strings.LastIndexByte(path, filepath.Separator)
	if i < 0 {
		return ".", path
	}

	if i == 0 {
		return string(filepath.Separator), path[1:]
	}

	return path[:i], path[i+1:]
}

// mkdirAll is os.MkdirAll, written with os.Root. It never cleans the path, so
// the OS resolves it as it does in Open.
func mkdirAll(dir string) error {
	var missing []string

	d := dir

	for {
		base, err := os.OpenRoot(d)
		if err == nil {
			return errors.Join(mkdirBelow(base, missing), base.Close())
		}

		parent, name := splitLast(d)
		if !errors.Is(err, os.ErrNotExist) || name == "" || name == "." || name == ".." {
			return err
		}

		missing = append([]string{name}, missing...)
		d = parent
	}
}

// mkdirBelow creates the named directories, one inside the other, below base.
func mkdirBelow(base *os.Root, names []string) error {
	rel := ""

	for _, n := range names {
		rel = filepath.Join(rel, n)

		if err := base.Mkdir(rel, dirPerm); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}

	return nil
}

// syncPaths lists the directories whose sync makes the entries on the way to
// dir durable: the parent that holds the entry of dir, and every ancestor up
// to the root. dir is absolute and resolved. An earlier Open may have created
// some of these entries and failed or crashed before syncing them, and a
// later Open cannot tell which, so every Open syncs all of them.
func syncPaths(dir string) []string {
	var paths []string

	for d := dir; filepath.Dir(d) != d; {
		d = filepath.Dir(d)
		paths = append(paths, d)
	}

	return paths
}

func open(root *os.Root, lock *os.File, capacity int64, namespace []string, policy RecoveryPolicy) (*WAL, error) {
	f, err := root.OpenFile(logName, os.O_RDWR, filePerm)
	fresh := false

	if errors.Is(err, os.ErrNotExist) {
		// create syncs the namespace itself.
		f, err = create(root, capacity, namespace)
		namespace = nil
		fresh = true
	}

	if err != nil {
		return nil, err
	}

	w := &WAL{root: root, f: f, lock: lock, policy: policy, open: &batch{}}
	w.cond.L = &w.mu

	if err = w.load(namespace, fresh); err != nil {
		return nil, errors.Join(err, unmap(w.mapped), f.Close())
	}

	return w, nil
}

// create makes a zero-filled log with an initial slot, atomically, together
// with its empty snapshot files, and makes every directory entry durable: the
// snapshot files before wal.log is renamed into place, the rest after.
func create(root *os.Root, capacity int64, syncAfterCreate []string) (*os.File, error) {
	if capacity < MinCapacity || capacity > math.MaxInt64-headerSize {
		return nil, fmt.Errorf("tinywal: capacity %d below minimum %d", capacity, MinCapacity)
	}

	// Empty files left by a crash before the rename are fine.
	for _, name := range snapNames {
		f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE, filePerm)
		if err != nil {
			return nil, err
		}

		if err = f.Close(); err != nil {
			return nil, err
		}
	}

	if err := syncDir(root); err != nil {
		return nil, err
	}

	tmp := logName + ".tmp"

	t, err := root.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, filePerm)
	if err != nil {
		return nil, err
	}

	initial := encodeSlot(slot{seq: 1, readIdx: 1})

	err = zeroFill(t, 0, headerSize+capacity)
	if err == nil {
		_, err = t.WriteAt(initial, 0)
	}

	if err == nil {
		err = t.Sync()
	}

	if closeErr := t.Close(); err == nil {
		err = closeErr
	}

	renamed := false

	if err == nil {
		if err = root.Rename(tmp, logName); err == nil {
			renamed = true
		}
	}

	if err == nil {
		err = syncDir(root)
	}

	for _, p := range syncAfterCreate {
		if err != nil {
			break
		}

		err = syncPath(p)
	}

	if err != nil {
		// Without the log in place, a retry creates it again, and syncs again.
		err = errors.Join(err, root.Remove(tmp))
		if renamed {
			err = errors.Join(err, root.Remove(logName))
		}

		return nil, err
	}

	return root.OpenFile(logName, os.O_RDWR, filePerm)
}

// load maps the log, picks the current slot, loads its snapshot, finds the
// write position and starts a new epoch. It syncs the directories in
// namespace once the format is accepted and before it writes anything: a log
// that an earlier, interrupted Open created may be visible in the cache
// only, and nothing may be acknowledged until its entries are durable. It
// never removes the log.
func (w *WAL) load(namespace []string, fresh bool) error {
	fi, err := w.f.Stat()
	if err != nil {
		return err
	}

	if fi.Size() < headerSize+MinCapacity {
		return ErrCorruptHeader
	}

	if w.mapped, err = mapFile(w.f, fi.Size()); err != nil {
		return err
	}

	w.ring = newRing(w.mapped[headerSize:])

	k0, s0 := classifySlot(w.mapped[:slotSize])
	k1, s1 := classifySlot(w.mapped[slotSize:headerSize])

	// Refuse before anything is written: a v1 log never holds a valid v0
	// slot, so one means an old log, which is never reinterpreted.
	if k0 == slotUnsupported || k1 == slotUnsupported {
		return fmt.Errorf("%w: unknown format version", ErrUnsupportedFormat)
	}

	if k0 == slotV0 || k1 == slotV0 {
		return fmt.Errorf("%w: log written by an older tinywal format; no automatic upgrade", ErrUnsupportedFormat)
	}

	switch {
	case k0 == slotV1 && (k1 != slotV1 || s0.seq > s1.seq):
		w.slot, w.cur = s0, 0
	case k1 == slotV1:
		w.slot, w.cur = s1, 1
	default:
		return ErrCorruptHeader
	}

	if namespace != nil {
		if err = syncDir(w.root); err != nil {
			return err
		}
	}

	for _, p := range namespace {
		if err = syncPath(p); err != nil {
			return err
		}
	}

	if err = w.loadSnapshot(); err != nil {
		return err
	}

	if fresh {
		// A log this Open has just created has no records to recover.
		w.setRecovered(w.slot.readAbs, w.slot.readIdx-1)
	} else {
		marker, ok, err := readCleanMarker(w.lock)
		if err != nil {
			return err
		}

		if ok && marker.epoch == w.slot.epoch {
			err = w.recoverClean(marker)
		} else {
			err = w.recoverUnclean()
		}

		if err != nil {
			return err
		}
	}

	// Persist the new epoch before any frame uses it, so every frame ever
	// written has an epoch no higher than a slot that is durable.
	s := w.slot
	s.seq++
	s.epoch++

	w.mu.Lock()
	defer w.mu.Unlock()

	w.open.slot = &s

	return w.commit(w.open)
}

func (w *WAL) loadSnapshot() error {
	if w.slot.snapLen == 0 {
		return nil
	}

	b, err := w.root.ReadFile(snapNames[w.slot.snapFile&1])
	if err != nil {
		return err
	}

	if uint64(len(b)) < w.slot.snapLen {
		return ErrCorruptSnapshot
	}

	b = b[:w.slot.snapLen]
	if crc32.Checksum(b, crcTable) != w.slot.snapCRC {
		return ErrCorruptSnapshot
	}

	w.snapData = b

	return nil
}

// recoverClean verifies every frame up to the clean marker's endpoint and
// ignores the bytes after it. Any invalid frame or endpoint mismatch is
// corruption, never a tail to trim.
func (w *WAL) recoverClean(m cleanMarker) error {
	abs, idx := w.slot.readAbs, w.slot.readIdx
	limit := abs + w.ring.size

	if m.endAbs < abs || m.endAbs > limit || m.endIdx+1 < idx || m.endIdx == math.MaxUint64 {
		return fmt.Errorf("%w: clean marker ends outside the live range at absolute offset %d (record index %d)",
			ErrCorruptLog, m.endAbs, m.endIdx)
	}

	var epoch uint32

	callEnd := abs
	lastEnd := true

	for abs < m.endAbs {
		h, ok := w.ring.header(abs)
		if !ok || abs+h.size() > m.endAbs || abs+h.size() > limit ||
			h.gen != abs/w.ring.size || h.idx != idx ||
			h.epoch < epoch || h.epoch > w.slot.epoch || !w.ring.checksumOK(abs, h) {
			return w.corruptAt(abs, idx)
		}

		// No call spans an epoch change.
		if h.epoch > epoch && abs > callEnd {
			return w.corruptAt(abs, idx)
		}

		epoch = h.epoch
		abs += h.size()
		idx++
		lastEnd = h.end

		if h.end {
			callEnd = abs
		}
	}

	if abs != m.endAbs || idx != m.endIdx+1 {
		return fmt.Errorf("%w: clean marker ends at absolute offset %d (after record %d), "+
			"scan reached offset %d (next record %d)", ErrCorruptLog, m.endAbs, m.endIdx, abs, idx)
	}

	if idx != w.slot.readIdx && !lastEnd {
		return fmt.Errorf("%w: clean marker ends after an incomplete Append at absolute offset %d (record index %d)",
			ErrCorruptLog, abs, idx-1)
	}

	w.setRecovered(m.endAbs, m.endIdx)

	return nil
}

// recoverUnclean is the recovery walk without a matching clean marker. It
// moves the committed boundary past each valid frame with BatchEnd. The
// default policy discards a trailing incomplete call and everything after the
// first invalid frame; fail-closed recovery rejects an invalid frame instead.
func (w *WAL) recoverUnclean() error {
	abs, idx := w.slot.readAbs, w.slot.readIdx
	commitAbs, commitIdx := abs, idx
	limit := abs + w.ring.size

	var epoch uint32

	for abs < limit {
		h, ok := w.ring.header(abs)
		if !ok || abs+h.size() > limit || h.gen != abs/w.ring.size || h.idx != idx ||
			h.epoch < epoch || h.epoch > w.slot.epoch || !w.ring.checksumOK(abs, h) {
			if w.policy == RecoveryFailClosed {
				return w.corruptAt(abs, idx)
			}

			break
		}

		// No call spans an epoch change.
		if h.epoch > epoch && abs > commitAbs {
			if w.policy == RecoveryFailClosed {
				return w.corruptAt(abs, idx)
			}

			break
		}

		epoch = h.epoch
		abs += h.size()
		idx++

		if h.end {
			commitAbs, commitIdx = abs, idx
		}
	}

	w.setRecovered(commitAbs, commitIdx-1)

	return nil
}

func (w *WAL) corruptAt(abs, idx uint64) error {
	return fmt.Errorf("%w: invalid frame at absolute offset %d (record index %d)", ErrCorruptLog, abs, idx)
}

func (w *WAL) setRecovered(abs, lastIdx uint64) {
	w.endAbs, w.durAbs = abs, abs
	w.next, w.durIdx = lastIdx+1, lastIdx
}

// Snapshot returns the latest snapshot state and the last index it covers
// (nil and 0 when there is none). The two always belong together: they were
// stored by one Compact, and become visible in one step, once that Compact's
// slot is durable. The state must not be modified.
func (w *WAL) Snapshot() (state []byte, index uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.snapData, w.slot.snapIdx
}

// Append durably writes records with consecutive indexes and returns the
// index of the first. All of them share one write and one sync, which they
// also share with concurrent calls (group commit). A call is atomic: after a
// crash, recovery keeps all of its records or none of them, also when calls
// share a flush. A call that returned an error, or whose result was lost, may
// still be recovered complete, because a failed sync can have persisted it;
// exactly-once delivery needs deduplication by the caller. It returns
// ErrFull when the ring has no room for all of them, ErrTooLarge when a
// record or the batch cannot fit in the ring, and ErrClosed after Close.
// An empty call returns (0, nil) and does nothing, also after Close. Compact
// or Release frees space.
func (w *WAL) Append(records [][]byte) (uint64, error) {
	if len(records) == 0 {
		return 0, nil
	}

	size := uint64(0)

	for _, data := range records {
		if len(data) > maxRecord {
			return 0, ErrTooLarge
		}

		size += frameHdrLen + uint64(len(data))
	}

	if size > w.ring.size {
		return 0, ErrTooLarge
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	// Wait for room in the open batch; a large batch waits for an empty one.
	for w.err == nil && w.open.n > 0 && w.open.n+len(records) > maxBatchSize {
		w.cond.Wait()
	}

	if w.err != nil {
		return 0, w.err
	}

	if w.endAbs+size > w.slot.readAbs+w.ring.size {
		return 0, ErrFull
	}

	b := w.open
	if b.n == 0 {
		b.start = w.endAbs
	}

	first := w.next

	for i, data := range records {
		end := i == len(records)-1 // BatchEnd marks the last frame of a call
		b.buf = appendFrame(b.buf, w.endAbs/w.ring.size, w.next, w.slot.epoch, data, end)
		w.endAbs += frameHdrLen + uint64(len(data))
		w.next++
	}

	b.last = w.next - 1
	b.n += len(records)

	if err := w.commit(b); err != nil {
		return 0, err
	}

	return first, nil
}

// commit waits until b is durable, leading its flush when no flush is
// running. A leader takes the whole open batch, so batches are flushed in
// order. It is called, and returns, with mu held.
func (w *WAL) commit(b *batch) error {
	for w.busy && !b.done {
		w.cond.Wait()
	}

	if b.done {
		return b.err // another caller led this batch
	}

	if w.err != nil {
		return w.err
	}

	w.busy = true
	w.open = &batch{}
	target := 1 - w.cur
	w.mu.Unlock()

	err := w.flush(b, target)

	w.mu.Lock()

	b.err, b.done = err, true

	switch {
	case err != nil:
		if w.err == nil {
			w.err = fmt.Errorf("tinywal: log unusable after failed write: %w", err)
		}
	default:
		if len(b.buf) > 0 {
			w.durAbs = b.start + uint64(len(b.buf))
			w.durIdx = b.last
		}

		if b.slot != nil {
			// The slot and the snapshot bytes it references become
			// visible together, and only now that the slot is durable.
			w.slot, w.cur = *b.slot, target
			if b.snapshot {
				w.snapData = b.state
			}
		}
	}

	w.busy = false
	w.cond.Broadcast()

	return err
}

// flush writes the records of b to the ring and its slot, if any, over the
// target slot, and syncs both at once.
func (w *WAL) flush(b *batch, target int) error {
	if len(b.buf) > 0 {
		if err := w.writeRing(b.buf, b.start); err != nil {
			return err
		}
	}

	if b.slot != nil {
		if _, err := w.f.WriteAt(encodeSlot(*b.slot), int64(target)*slotSize); err != nil {
			return err
		}
	}

	return datasync(w.f)
}

// Replay calls fn for every live record, in order. data must not be
// modified, and must not be used after fn returns. Appends wait while
// Replay runs.
//
// fn must not call Append, Compact, Release, Replay or Close on the same WAL:
// they wait for Replay to finish, so that deadlocks. Snapshot is safe to
// call. It is not detected.
func (w *WAL) Replay(fn func(index uint64, data []byte) error) error {
	if err := w.acquire(); err != nil {
		return err
	}
	defer w.release()

	abs, idx := w.slot.readAbs, w.slot.readIdx
	for abs < w.durAbs {
		h, _ := w.ring.header(abs)

		a, b := w.ring.span(abs+frameHdrLen, int(h.length))

		data := a
		if len(b) > 0 {
			w.scratch = append(append(w.scratch[:0], a...), b...)
			data = w.scratch
		}

		if err := fn(idx, data); err != nil {
			return err
		}

		abs += h.size()
		idx++
	}

	return nil
}

// Compact durably stores state as the snapshot covering every record up to
// and including upTo, and frees the ring space of those records. upTo must
// lie between the first live record minus one and the last appended record;
// it may fall in the middle of an earlier Append call. The state is written
// into the snapshot file the current slot does not use, which must exist: a
// missing file is an error, and the WAL stays usable. Snapshot returns the new
// state only together with its durable slot.
func (w *WAL) Compact(state []byte, upTo uint64) error {
	return w.truncate(upTo, state, true)
}

// Release frees the ring space of every record up to and including upTo
// without storing a snapshot, for callers that keep their state elsewhere;
// that state must be durable first. Releasing records that are already
// released does nothing.
func (w *WAL) Release(upTo uint64) error {
	return w.truncate(upTo, nil, false)
}

func (w *WAL) truncate(upTo uint64, state []byte, snapshot bool) error {
	w.truncMu.Lock()
	defer w.truncMu.Unlock()

	w.mu.Lock()
	s, durIdx, err := w.slot, w.durIdx, w.err
	w.mu.Unlock()

	if err != nil {
		return err
	}

	first := s.readIdx
	if upTo > durIdx || (snapshot && upTo+1 < first) {
		return fmt.Errorf("tinywal: index %d outside [%d, %d]", upTo, first-1, durIdx)
	}

	if !snapshot && upTo < first {
		return nil
	}

	s.seq++

	// Skip the released frames; their sizes are in their headers. They are
	// durable, and nothing overwrites them until this slot is.
	for s.readIdx <= upTo {
		h, _ := w.ring.header(s.readAbs)
		s.readAbs += h.size()
		s.readIdx++
	}

	var stateCopy []byte

	if snapshot {
		s.snapFile = 1 - s.snapFile
		s.snapIdx = upTo
		s.snapLen = uint64(len(state))
		s.snapCRC = crc32.Checksum(state, crcTable)

		// The current slot does not use this file, so appends keep running.
		if err = w.writeSnapshot(snapNames[s.snapFile], state); err != nil {
			return err
		}

		stateCopy = append([]byte(nil), state...)
	}

	// The slot rides along with the next group commit.
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.err != nil {
		return w.err
	}

	b := w.open
	b.slot, b.state, b.snapshot = &s, stateCopy, snapshot

	return w.commit(b)
}

// Close waits for running work, including a Compact, a Release, a flush and
// a Replay, and closes the log: it writes and syncs a clean-close marker in
// wal.lock, then releases the mapping, the file, the directory and finally
// the lock. The marker covers the last successful commit (not records of a
// failed or interrupted write), so a later Open verifies that committed
// prefix strictly and ignores anything after it. If writing or syncing the
// marker fails, Close reports that error and tries to remove the marker, so
// the next Open falls back to unclean recovery as if Close had not been
// called. Calls that start after Close began fail with ErrClosed, and a
// second Close returns nil. Close must not be called from a Replay callback.
func (w *WAL) Close() error {
	// truncMu before mu, as in truncate: a running truncation reads the
	// mapping and must finish before it is unmapped. Holding truncMu until
	// the resources are released makes a later truncate see ErrClosed.
	w.truncMu.Lock()
	defer w.truncMu.Unlock()

	w.mu.Lock()
	for w.busy {
		w.cond.Wait()
	}

	if errors.Is(w.err, ErrClosed) {
		w.mu.Unlock()
		return nil
	}

	marker := cleanMarker{epoch: w.slot.epoch, endAbs: w.durAbs, endIdx: w.durIdx}
	w.err = ErrClosed
	w.cond.Broadcast()
	w.mu.Unlock()

	markerErr := writeCleanMarker(w.lock, marker)

	return errors.Join(markerErr, unmap(w.mapped), w.f.Close(), w.root.Close(), w.lock.Close())
}

// acquire takes the busy slot, excluding flushes, for exclusive access.
func (w *WAL) acquire() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	for w.busy && w.err == nil {
		w.cond.Wait()
	}

	if w.err != nil {
		return w.err
	}

	w.busy = true

	return nil
}

func (w *WAL) release() {
	w.mu.Lock()
	w.busy = false
	w.cond.Broadcast()
	w.mu.Unlock()
}

// writeSnapshot writes state at the start of the snapshot file name,
// durably. The file exists since the log was created; a missing file is an
// error, never created here, so no directory entry is at stake. The current
// slot never refers to name. The file is not truncated: the slot records the
// snapshot's length, so stale bytes after it are ignored, and an overwrite
// that does not grow the file only needs fdatasync.
func (w *WAL) writeSnapshot(name string, state []byte) error {
	f, err := w.root.OpenFile(name, os.O_WRONLY, filePerm)
	if err != nil {
		return err
	}

	_, err = f.WriteAt(state, 0)
	if err == nil {
		err = datasync(f)
	}

	return errors.Join(err, f.Close())
}

// writeRing writes buf to the ring at absolute position abs, wrapping.
func (w *WAL) writeRing(buf []byte, abs uint64) error {
	pos := w.ring.pos(abs)
	n := min(len(buf), len(w.ring.b)-pos)

	if _, err := w.f.WriteAt(buf[:n], int64(headerSize+pos)); err != nil {
		return err
	}

	if n < len(buf) {
		_, err := w.f.WriteAt(buf[n:], headerSize)
		return err
	}

	return nil
}

// encodeSlot encodes s as a v1 slot: the v0 field offsets, with a marker
// where v0 keeps snapFile (every v0 reader rejects it) and the magic and
// version at the end.
func encodeSlot(s slot) []byte {
	b := make([]byte, 4, slotLen)
	b = binary.LittleEndian.AppendUint64(b, s.seq)
	b = binary.LittleEndian.AppendUint64(b, s.readAbs)
	b = binary.LittleEndian.AppendUint64(b, s.readIdx)
	b = binary.LittleEndian.AppendUint64(b, s.snapIdx)
	b = binary.LittleEndian.AppendUint64(b, s.snapLen)
	b = binary.LittleEndian.AppendUint32(b, s.snapCRC)
	b = binary.LittleEndian.AppendUint32(b, s.epoch)
	b = append(b, slotMarker, s.snapFile, 0, 0)
	b = append(b, slotMagic...)
	b = binary.LittleEndian.AppendUint32(b, slotVersion)
	binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], crcTable))

	return b
}

// slotKind says what a slot block holds.
type slotKind uint8

const (
	slotInvalid     slotKind = iota // torn or never written
	slotV1                          // a valid slot of this format
	slotV0                          // a valid slot of the format before versions
	slotUnsupported                 // carries the magic with another version
)

// classifySlot says which format b holds. Only for slotV1 is the slot
// returned.
func classifySlot(b []byte) (slotKind, slot) {
	if string(b[56:60]) == slotMagic {
		if binary.LittleEndian.Uint32(b[60:]) != slotVersion {
			return slotUnsupported, slot{}
		}

		if s, ok := parseSlot(b); ok {
			return slotV1, s
		}

		return slotInvalid, slot{}
	}

	if isSlotV0(b) {
		return slotV0, slot{}
	}

	return slotInvalid, slot{}
}

// isSlotV0 reports whether b is a valid slot of the format before versions:
// 53 bytes, a checksum over bytes 4 to 52, snapFile at 52.
func isSlotV0(b []byte) bool {
	if crc32.Checksum(b[4:53], crcTable) != binary.LittleEndian.Uint32(b) {
		return false
	}

	return slotInRange(slot{
		seq:      binary.LittleEndian.Uint64(b[4:]),
		readAbs:  binary.LittleEndian.Uint64(b[12:]),
		readIdx:  binary.LittleEndian.Uint64(b[20:]),
		snapIdx:  binary.LittleEndian.Uint64(b[28:]),
		snapFile: b[52],
	})
}

// parseSlot decodes a valid v1 slot.
func parseSlot(b []byte) (slot, bool) {
	if crc32.Checksum(b[4:slotLen], crcTable) != binary.LittleEndian.Uint32(b) ||
		string(b[56:60]) != slotMagic || binary.LittleEndian.Uint32(b[60:]) != slotVersion ||
		b[52] != slotMarker {
		return slot{}, false
	}

	s := slot{
		seq:      binary.LittleEndian.Uint64(b[4:]),
		readAbs:  binary.LittleEndian.Uint64(b[12:]),
		readIdx:  binary.LittleEndian.Uint64(b[20:]),
		snapIdx:  binary.LittleEndian.Uint64(b[28:]),
		snapLen:  binary.LittleEndian.Uint64(b[36:]),
		snapCRC:  binary.LittleEndian.Uint32(b[44:]),
		epoch:    binary.LittleEndian.Uint32(b[48:]),
		snapFile: b[53],
	}

	return s, slotInRange(s)
}

// slotInRange checks the fields. Positions and indexes stay far below 2^63 in
// practice; a slot beyond that, or with a snapshot past its first live
// record, is damaged.
func slotInRange(s slot) bool {
	return s.seq > 0 && s.snapFile < 2 &&
		s.readAbs <= math.MaxInt64 && s.readIdx >= 1 && s.readIdx <= math.MaxInt64 &&
		s.snapIdx < s.readIdx
}

// appendFrame appends a frame to buf. end sets BatchEnd, bit 31 of the length
// field, which the checksum covers like the rest.
func appendFrame(buf []byte, gen, idx uint64, epoch uint32, data []byte, end bool) []byte {
	start := len(buf)
	lenFlags := recordLen(data)

	if end {
		lenFlags |= batchEnd
	}

	buf = binary.LittleEndian.AppendUint32(buf, 0) // crc, filled in below
	buf = binary.LittleEndian.AppendUint32(buf, lenFlags)
	buf = binary.LittleEndian.AppendUint64(buf, gen)
	buf = binary.LittleEndian.AppendUint64(buf, idx)
	buf = binary.LittleEndian.AppendUint32(buf, epoch)
	buf = append(buf, data...)
	binary.LittleEndian.PutUint32(buf[start:], crc32.Checksum(buf[start+4:], crcTable))

	return buf
}

func recordLen(data []byte) uint32 {
	n := len(data)
	if n < 0 || n > maxRecord {
		panic("tinywal: record too large")
	}

	return uint32(n)
}

type frameHeader struct {
	gen    uint64
	idx    uint64
	length uint32 // the record length, without the flags
	crc    uint32
	epoch  uint32
	end    bool // BatchEnd: the last frame of an Append
}

func (h frameHeader) size() uint64 { return frameHdrLen + uint64(h.length) }

// ring is the mapped ring area, addressed by absolute positions.
type ring struct {
	b    []byte
	size uint64
}

func newRing(b []byte) ring { return ring{b: b, size: uint64(len(b))} }

func (r ring) pos(abs uint64) int {
	p := abs % r.size
	if p > math.MaxInt {
		panic("tinywal: ring larger than memory")
	}

	return int(p)
}

// span returns the n bytes at abs as one or, when they wrap, two slices.
func (r ring) span(abs uint64, n int) (a, b []byte) {
	p := r.pos(abs)
	if p+n <= len(r.b) {
		return r.b[p : p+n], nil
	}

	return r.b[p:], r.b[:n-(len(r.b)-p)]
}

// header decodes the frame header at abs, reporting false when its length
// cannot be a frame.
func (r ring) header(abs uint64) (frameHeader, bool) {
	var raw [frameHdrLen]byte

	a, b := r.span(abs, frameHdrLen)
	copy(raw[copy(raw[:], a):], b)

	lenFlags := binary.LittleEndian.Uint32(raw[4:])
	n := lenFlags &^ batchEnd
	h := frameHeader{
		crc:    binary.LittleEndian.Uint32(raw[:]),
		length: n,
		end:    lenFlags&batchEnd != 0,
		gen:    binary.LittleEndian.Uint64(raw[8:]),
		idx:    binary.LittleEndian.Uint64(raw[16:]),
		epoch:  binary.LittleEndian.Uint32(raw[24:]),
	}

	return h, n <= maxRecord && h.size() <= r.size
}

func (r ring) checksumOK(abs uint64, h frameHeader) bool {
	a, b := r.span(abs+4, frameHdrLen-4+int(h.length))
	crc := crc32.Update(crc32.Checksum(a, crcTable), crcTable, b)

	return crc == h.crc
}

// syncPath syncs the directory at path.
func syncPath(path string) error {
	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}

	return errors.Join(syncDir(root), root.Close())
}

func syncDir(root *os.Root) (err error) {
	d, err := root.Open(".")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, d.Close()) }()

	return d.Sync()
}

// zeros is the source for zeroFill.
var zeros [1 << 20]byte

// zeroFill writes zeros to f in [from, to).
func zeroFill(f *os.File, from, to int64) error {
	for from < to {
		n, err := f.WriteAt(zeros[:min(to-from, int64(len(zeros)))], from)
		if err != nil {
			return err
		}

		from += int64(n)
	}

	return nil
}

// mapFile maps the first size bytes of f read-only. The caller must unmap
// the result.
func mapFile(f *os.File, size int64) ([]byte, error) {
	if size <= 0 || size > math.MaxInt {
		return nil, fmt.Errorf("tinywal: cannot map %d bytes", size)
	}

	var buf []byte

	err := control(f, func(fd int) (err error) {
		buf, err = unix.Mmap(fd, 0, int(size), unix.PROT_READ, unix.MAP_SHARED)
		return err
	})

	return buf, err
}

func unmap(buf []byte) error {
	if buf == nil {
		return nil
	}

	return unix.Munmap(buf)
}

// control runs fn with f's file descriptor.
func control(f *os.File, fn func(fd int) error) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}

	var fnErr error

	if err = rc.Control(func(fd uintptr) { fnErr = fn(int(fd)) }); err != nil {
		return err
	}

	return fnErr
}
