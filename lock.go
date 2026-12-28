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
	"errors"
	"hash/crc32"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

const lockName = "wal.lock"

// The lock file also holds the marker a clean Close writes. It is advisory
// data for Open, protected by the same lock, and never changes the locking.
const (
	cleanMarkerLen     = 32
	cleanMarkerMagic   = "TWCL"
	cleanMarkerVersion = 1
)

// cleanMarker records that a session closed cleanly and where its committed
// records end. A missing, torn or mismatched marker means the previous
// session did not close cleanly.
type cleanMarker struct {
	epoch  uint32
	endAbs uint64
	endIdx uint64
}

func encodeCleanMarker(m cleanMarker) []byte {
	b := make([]byte, 4, cleanMarkerLen)
	b = append(b, cleanMarkerMagic...)
	b = binary.LittleEndian.AppendUint32(b, cleanMarkerVersion)
	b = binary.LittleEndian.AppendUint32(b, m.epoch)
	b = binary.LittleEndian.AppendUint64(b, m.endAbs)
	b = binary.LittleEndian.AppendUint64(b, m.endIdx)
	binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], crcTable))

	return b
}

func readCleanMarker(f *os.File) (cleanMarker, bool, error) {
	b := make([]byte, cleanMarkerLen)

	n, err := f.ReadAt(b, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return cleanMarker{}, false, err
	}

	if n != len(b) ||
		string(b[4:8]) != cleanMarkerMagic ||
		binary.LittleEndian.Uint32(b[8:]) != cleanMarkerVersion ||
		crc32.Checksum(b[4:], crcTable) != binary.LittleEndian.Uint32(b) {
		return cleanMarker{}, false, nil
	}

	return cleanMarker{
		epoch:  binary.LittleEndian.Uint32(b[12:]),
		endAbs: binary.LittleEndian.Uint64(b[16:]),
		endIdx: binary.LittleEndian.Uint64(b[24:]),
	}, true, nil
}

func writeCleanMarker(f *os.File, m cleanMarker) error {
	if _, err := f.WriteAt(encodeCleanMarker(m), 0); err != nil {
		discardCleanMarker(f)

		return err
	}

	if err := datasync(f); err != nil {
		// The marker may have reached the file even though its sync failed.
		// Remove it when possible so that a later Open does not mistake this
		// failed Close for a clean one.
		discardCleanMarker(f)

		return err
	}

	return nil
}

func discardCleanMarker(f *os.File) {
	if f.Truncate(0) == nil {
		_ = datasync(f)
	}
}

// lockDir takes the exclusive directory lock: an flock on wal.lock, which is
// created when missing and never removed. flock locks belong to the open file
// description, so a second Open in this process conflicts too. The lock is
// held until the returned file is closed. It returns ErrLocked when another
// open WAL holds it.
func lockDir(root *os.Root) (*os.File, error) {
	f, err := root.OpenFile(lockName, os.O_RDWR|os.O_CREATE, filePerm)
	if err != nil {
		return nil, err
	}

	err = control(f, func(fd int) error {
		for {
			if ferr := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); !errors.Is(ferr, unix.EINTR) {
				return ferr
			}
		}
	})

	switch {
	case errors.Is(err, unix.EWOULDBLOCK):
		return nil, errors.Join(ErrLocked, f.Close())
	case err != nil:
		return nil, errors.Join(err, f.Close())
	}

	return f, nil
}
