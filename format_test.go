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
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
)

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

// A slot naming an unknown version is refused even when it is not current
// or has an invalid checksum.
func TestOpenRefusesUnknownVersion(t *testing.T) {
	for slotNo := range 2 {
		for _, fixCRC := range []bool{false, true} {
			dir := t.TempDir()
			w := mustOpen(t, dir)
			mustAppend(t, w, "a")

			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			path := filepath.Join(dir, logName)

			file, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}

			b := file[slotNo*slotSize:][:slotLen]
			binary.LittleEndian.PutUint32(b[60:], 2)

			if fixCRC {
				binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], crcTable))
			}

			if err := os.WriteFile(path, file, 0o600); err != nil {
				t.Fatal(err)
			}

			before := hashFiles(t, dir)
			for range 2 { // A refused open must also release the lock.
				if _, err := Open(dir, testCapacity); !errors.Is(err, ErrUnsupportedFormat) {
					t.Fatalf("slot %d, corrected checksum %t: got %v, want ErrUnsupportedFormat", slotNo, fixCRC, err)
				}
			}

			if hashFiles(t, dir) != before {
				t.Fatal("a refused open changed the files")
			}
		}
	}
}

func TestSlotV1Layout(t *testing.T) {
	base := slot{seq: 2, readIdx: 1, epoch: 5, snapFile: 1}
	withCutoff := base
	withCutoff.tailAbs, withCutoff.tailEpoch = 29, 4

	for _, want := range []slot{base, withCutoff} {
		b := encodeSlot(want)
		if len(b) != 76 || b[52] != 1 || b[53] != 0 || b[54] != 0 || b[55] != 0 ||
			string(b[56:60]) != "TWAL" || binary.LittleEndian.Uint32(b[60:]) != 1 ||
			binary.LittleEndian.Uint64(b[64:]) != want.tailAbs || binary.LittleEndian.Uint32(b[72:]) != want.tailEpoch {
			t.Fatalf("layout %x", b)
		}

		if kind, got := classifySlot(b); kind != slotValid || got != want {
			t.Fatalf("classified (%v, %+v), want a valid slot with %+v", kind, got, want)
		}
	}
}

func TestSlotV1RejectsInvalidHeader(t *testing.T) {
	good := encodeSlot(slot{seq: 2, readIdx: 1, epoch: 5, tailAbs: 29, tailEpoch: 4})

	for name, edit := range map[string]func([]byte){
		"snapshot file": func(b []byte) { b[52] = 2 },
		"magic":         func(b []byte) { b[56] = 'X' },
		"future epoch":  func(b []byte) { binary.LittleEndian.PutUint32(b[72:], 6) },
	} {
		t.Run(name, func(t *testing.T) {
			b := append([]byte(nil), good...)
			edit(b)
			binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], crcTable))

			if kind, _ := classifySlot(b); kind != slotInvalid {
				t.Fatalf("got slot kind %v, want invalid", kind)
			}
		})
	}

	if kind, _ := classifySlot(good[:64]); kind != slotInvalid {
		t.Fatal("accepted a slot without its cutoff fields")
	}

	good[72] ^= 1
	if kind, _ := classifySlot(good); kind != slotInvalid {
		t.Fatal("accepted damage to the cutoff")
	}
}
