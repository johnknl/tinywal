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
	"testing"
)

// The benchmarks in this file do no I/O, so they are deterministic apart from
// CPU noise. They exercise internals that changed with the format and the
// recovery rules, so they exist only from that revision on and live apart
// from wal_bench_test.go, which must compile against older revisions.

// BenchmarkRecoverTail measures the recovery walk (recoverUnclean: header and
// checksum checks and BatchEnd tracking) over a completely full ring of
// 128-byte records. One op is one full walk. It does no I/O, so it is
// deterministic apart from CPU noise.
func BenchmarkRecoverTail(b *testing.B) {
	w, err := Open(b.TempDir(), 4<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()

	records := newRecords(512, 128)

	for {
		if _, err = w.Append(records); errors.Is(err, ErrFull) {
			break
		} else if err != nil {
			b.Fatal(err)
		}
	}

	endAbs, next := w.endAbs, w.next

	for b.Loop() {
		if err = w.recoverUnclean(); err != nil {
			b.Fatal(err)
		}
	}

	if w.endAbs != endAbs || w.next != next {
		b.Fatalf("recovery found (%d, %d), want (%d, %d)", w.endAbs, w.next, endAbs, next)
	}

	reportRecords(b, b.N*int(next-1))
}

// BenchmarkClassifySlot measures classifying a slot block: a current
// format slot and a never-written block. One op is one classification. It does no I/O.
func BenchmarkClassifySlot(b *testing.B) {
	v1 := make([]byte, slotSize)
	copy(v1, encodeSlot(slot{seq: 3, readIdx: 5, snapIdx: 2, snapLen: 10, epoch: 7}))

	cases := []struct {
		name  string
		block []byte
	}{
		{"v1", v1},
		{"invalid", make([]byte, slotSize)},
	}

	for _, c := range cases {
		b.Run(c.name, func(b *testing.B) {
			for b.Loop() {
				classifySlot(c.block)
			}
		})
	}
}

// BenchmarkEncodeFrame measures encoding frames into a reused buffer, every
// hundredth one marked BatchEnd. One op is one record. It does no I/O.
func BenchmarkEncodeFrame(b *testing.B) {
	for _, size := range []int{16, 4096} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			data := make([]byte, size)
			buf := make([]byte, 0, 100*(frameHdrLen+size))

			b.SetBytes(int64(size))

			i := 0

			for b.Loop() {
				if i%100 == 0 {
					buf = buf[:0]
				}

				buf = appendFrame(buf, 1, uint64(i+1), 1, data, i%100 == 99)
				i++
			}
		})
	}
}
