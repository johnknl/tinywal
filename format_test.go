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

package tinywal

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
)

// The v0 format, frozen as it was at 6763779: a slot without marker, magic or
// version, and frames without flags. The tests build old logs with these, and
// they stay as they are whatever the production code does.

const v0SlotLen = 4 + 8 + 8 + 8 + 8 + 8 + 4 + 4 + 1

func encodeSlotV0(s slot) []byte {
	b := make([]byte, 4, v0SlotLen)
	b = binary.LittleEndian.AppendUint64(b, s.seq)
	b = binary.LittleEndian.AppendUint64(b, s.readAbs)
	b = binary.LittleEndian.AppendUint64(b, s.readIdx)
	b = binary.LittleEndian.AppendUint64(b, s.snapIdx)
	b = binary.LittleEndian.AppendUint64(b, s.snapLen)
	b = binary.LittleEndian.AppendUint32(b, s.snapCRC)
	b = binary.LittleEndian.AppendUint32(b, s.epoch)
	b = append(b, s.snapFile)
	binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], crcTable))

	return b
}

func validSlotV0(b []byte) bool {
	if crc32.Checksum(b[4:v0SlotLen], crcTable) != binary.LittleEndian.Uint32(b) {
		return false
	}

	s := slot{
		seq:      binary.LittleEndian.Uint64(b[4:]),
		readAbs:  binary.LittleEndian.Uint64(b[12:]),
		readIdx:  binary.LittleEndian.Uint64(b[20:]),
		snapIdx:  binary.LittleEndian.Uint64(b[28:]),
		snapLen:  binary.LittleEndian.Uint64(b[36:]),
		snapCRC:  binary.LittleEndian.Uint32(b[44:]),
		epoch:    binary.LittleEndian.Uint32(b[48:]),
		snapFile: b[52],
	}

	return s.seq > 0 && s.snapFile < 2 &&
		s.readAbs <= 1<<63-1 && s.readIdx >= 1 && s.readIdx <= 1<<63-1 &&
		s.snapIdx < s.readIdx
}

func frameV0(gen, idx uint64, epoch uint32, data []byte) []byte {
	b := binary.LittleEndian.AppendUint32(nil, 0)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(data)))
	b = binary.LittleEndian.AppendUint64(b, gen)
	b = binary.LittleEndian.AppendUint64(b, idx)
	b = binary.LittleEndian.AppendUint32(b, epoch)
	b = append(b, data...)
	binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], crcTable))

	return b
}

// writeV0Log writes the files of a log in the old format: records from
// index first at ring position abs, snapshot state in the file the slot names.
func writeV0Log(t *testing.T, dir string, capacity int, abs uint64, first uint64, records []string, state string) {
	t.Helper()

	file := make([]byte, headerSize+capacity)
	start := abs

	for i, r := range records {
		f := frameV0(abs/uint64(capacity), first+uint64(i), 1, []byte(r))
		for j, c := range f {
			file[headerSize+(int(abs)+j)%capacity] = c
		}

		abs += uint64(len(f))
	}

	s := slot{seq: 3, readAbs: start, readIdx: first, epoch: 1}

	if state != "" {
		s.snapIdx, s.snapLen, s.snapFile = first-1, uint64(len(state)), 1
		s.snapCRC = crc32.Checksum([]byte(state), crcTable)
	}

	copy(file, encodeSlotV0(s))

	write := func(name string, b []byte) {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	write(logName, file)
	write(snapNames[0], nil)
	write(snapNames[1], []byte(state))
}

func hashFiles(t *testing.T, dir string) [3][32]byte {
	t.Helper()

	var out [3][32]byte

	for i, name := range []string{logName, snapNames[0], snapNames[1]} {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}

		out[i] = sha256.Sum256(b)
	}

	return out
}

func mustRefuse(t *testing.T, dir string) {
	t.Helper()

	before := hashFiles(t, dir)

	w, err := Open(dir, testCapacity)
	if err == nil {
		w.Close()
		t.Fatal("open succeeded")
	}

	if !errors.Is(err, ErrUnsupportedFormat) {
		t.Fatalf("err %v", err)
	}

	if hashFiles(t, dir) != before {
		t.Fatal("a refused open changed the files")
	}

	// The lock was released, so a second try is refused for the same reason.
	if _, err = Open(dir, testCapacity); !errors.Is(err, ErrUnsupportedFormat) {
		t.Fatalf("second open: %v", err)
	}
}

// AC8: a log in the v0 format is refused, and left byte for byte as it was.
func TestOpenRefusesV0(t *testing.T) {
	t.Run("records", func(t *testing.T) {
		dir := t.TempDir()
		writeV0Log(t, dir, testCapacity, 0, 1, []string{"a", "bb", "ccc"}, "")
		mustRefuse(t, dir)
	})

	t.Run("compacted and wrapped", func(t *testing.T) {
		dir := t.TempDir()
		writeV0Log(t, dir, testCapacity, testCapacity-40, 7, []string{"x", "yy", "zzz", "wwww"}, "state")
		mustRefuse(t, dir)
	})

	t.Run("only the second slot", func(t *testing.T) {
		dir := t.TempDir()
		writeV0Log(t, dir, testCapacity, 0, 1, []string{"a"}, "")

		f, err := os.OpenFile(filepath.Join(dir, logName), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}

		b := make([]byte, v0SlotLen)
		if _, err = f.ReadAt(b, 0); err != nil {
			t.Fatal(err)
		}

		if _, err = f.WriteAt(b, slotSize); err != nil {
			t.Fatal(err)
		}

		if _, err = f.WriteAt(make([]byte, slotSize), 0); err != nil {
			t.Fatal(err)
		}

		f.Close()

		mustRefuse(t, dir)
	})
}

// A v1 log whose other slot holds a v0 slot is refused too: a v1 log never
// has one.
func TestOpenRefusesMixedSlots(t *testing.T) {
	dir := t.TempDir()
	mustOpen(t, dir).Close()

	f, err := os.OpenFile(filepath.Join(dir, logName), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}

	block := make([]byte, slotSize)
	copy(block, encodeSlotV0(slot{seq: 1, readIdx: 1}))

	if _, err = f.WriteAt(block, slotSize); err != nil {
		t.Fatal(err)
	}

	f.Close()

	mustRefuse(t, dir)
}

// AC9: the magic with another version is refused, whatever its checksum.
func TestOpenRefusesUnknownVersion(t *testing.T) {
	setup := func(t *testing.T, slotNo int, edit func(b []byte)) string {
		t.Helper()

		dir := t.TempDir()
		w := mustOpen(t, dir)
		mustAppend(t, w, "a")
		w.Close()

		path := filepath.Join(dir, logName)

		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()

		b := make([]byte, slotLen)
		if _, err = f.ReadAt(b, int64(slotNo)*slotSize); err != nil {
			t.Fatal(err)
		}

		edit(b)

		if _, err = f.WriteAt(b, int64(slotNo)*slotSize); err != nil {
			t.Fatal(err)
		}

		return dir
	}

	version := func(v uint32, fixCRC bool) func([]byte) {
		return func(b []byte) {
			binary.LittleEndian.PutUint32(b[60:], v)

			if fixCRC {
				binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], crcTable))
			}
		}
	}

	for name, edit := range map[string]func([]byte){
		"version 2, valid checksum":   version(2, true),
		"version 2, stale checksum":   version(2, false),
		"version 0, valid checksum":   version(0, true),
		"version max, valid checksum": version(^uint32(0), true),
	} {
		for slotNo := range 2 {
			t.Run(name, func(t *testing.T) {
				mustRefuse(t, setup(t, slotNo, edit)) // also the slot not in use
			})
		}
	}
}

// AC10: a v0 reader rejects every v1 slot, by its marker and not by luck.
func TestV0ParserRejectsV1(t *testing.T) {
	slots := []slot{
		{seq: 1, readIdx: 1},
		{seq: 9, readAbs: 100, readIdx: 5, snapIdx: 4, snapLen: 3, snapCRC: 7, epoch: 2, snapFile: 1},
	}

	for _, s := range slots {
		b := make([]byte, slotSize)
		copy(b, encodeSlot(s))

		if validSlotV0(b) {
			t.Fatalf("v0 parser accepted the v1 slot %+v", s)
		}

		// Craft bytes 4 to 52 so that the v0 checksum matches: it still fails.
		binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:v0SlotLen], crcTable))

		if validSlotV0(b) {
			t.Fatalf("v0 parser accepted the crafted slot %+v", s)
		}
	}
}

func TestClassifySlot(t *testing.T) {
	block := func(b []byte) []byte { return append(b, make([]byte, slotSize-len(b))...) }
	good := slot{seq: 2, readIdx: 3, snapIdx: 1}

	v1 := encodeSlot(good)
	badV1 := append([]byte(nil), v1...)
	badV1[10] ^= 1

	badRangeV1 := encodeSlot(slot{seq: 0, readIdx: 1})

	v2 := append([]byte(nil), v1...)
	binary.LittleEndian.PutUint32(v2[60:], 2)

	cases := []struct {
		name string
		b    []byte
		want slotKind
	}{
		{"v1", block(v1), slotV1},
		{"v1 bad checksum", block(badV1), slotInvalid},
		{"v1 bad range", block(badRangeV1), slotInvalid},
		{"v1 version 2, stale checksum", block(v2), slotUnsupported},
		{"v0", block(encodeSlotV0(good)), slotV0},
		{"v0 bad range", block(encodeSlotV0(slot{seq: 0, readIdx: 1})), slotInvalid},
		{"zero", make([]byte, slotSize), slotInvalid},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, s := classifySlot(c.b)
			if got != c.want {
				t.Fatalf("kind %d, want %d", got, c.want)
			}

			if got == slotV1 && s != good {
				t.Fatalf("slot %+v", s)
			}
		})
	}
}

func TestSlotV1Layout(t *testing.T) {
	b := encodeSlot(slot{seq: 1, readIdx: 1, snapFile: 1})

	if len(b) != slotLen || b[52] != 0xFF || b[53] != 1 || b[54] != 0 || b[55] != 0 ||
		!bytes.Equal(b[56:60], []byte("TWAL")) || binary.LittleEndian.Uint32(b[60:]) != 1 {
		t.Fatalf("layout %x", b)
	}
}

// FuzzV0ParserRejectsV1 feeds slots with a v1 marker and a matching v0
// checksum to the frozen v0 parser.
func FuzzV0ParserRejectsV1(f *testing.F) {
	f.Add(make([]byte, 49), byte(0xFF))
	f.Add(bytes.Repeat([]byte{1}, 49), byte(2))

	f.Fuzz(func(t *testing.T, body []byte, snapFile byte) {
		b := make([]byte, slotSize)
		copy(b[4:], body[:min(len(body), 48)])

		if snapFile < 2 {
			snapFile = slotMarker
		}

		b[52] = snapFile
		binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:v0SlotLen], crcTable))

		if validSlotV0(b) {
			t.Fatalf("v0 parser accepted marker %x", snapFile)
		}
	})
}

// FuzzSlotFormats checks that every encoded v1 slot is v1 to the new parser
// and invalid to the frozen v0 one.
func FuzzSlotFormats(f *testing.F) {
	f.Add(uint64(1), uint64(0), uint64(1), uint64(0), uint64(0), uint32(0), uint32(0), byte(0))

	f.Fuzz(func(t *testing.T, seq, readAbs, readIdx, snapIdx, snapLen uint64, snapCRC, epoch uint32, snapFile byte) {
		s := slot{seq, readAbs, readIdx, snapIdx, snapLen, snapCRC, epoch, snapFile}
		b := make([]byte, slotSize)
		copy(b, encodeSlot(s))

		if validSlotV0(b) {
			t.Fatalf("v0 parser accepted %+v", s)
		}

		if got, ok := parseSlot(b); ok && got != s {
			t.Fatalf("parsed %+v, want %+v", got, s)
		}
	})
}

func TestParseSlotV1Fields(t *testing.T) {
	good := encodeSlot(slot{seq: 1, readIdx: 1})
	if _, ok := parseSlot(good); !ok {
		t.Fatal("good slot rejected")
	}

	for name, edit := range map[string]func([]byte){
		"marker 0": func(b []byte) { b[52] = 0 },
		"marker 1": func(b []byte) { b[52] = 1 },
		"magic":    func(b []byte) { b[56] = 'X' },
		"version":  func(b []byte) { b[60] = 2 },
	} {
		b := append([]byte(nil), good...)
		edit(b)
		binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], crcTable)) // valid checksum

		if _, ok := parseSlot(b); ok {
			t.Errorf("%s: accepted", name)
		}
	}
}
