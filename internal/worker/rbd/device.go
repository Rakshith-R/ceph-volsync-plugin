/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package rbd

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	// defaultDirectAlign is the direct I/O alignment
	// assumed when the logical block size cannot be
	// queried (the path is not a block device).
	defaultDirectAlign = 4096

	// zeroChunkSize is the size of the buffer used to
	// write zeros when BLKZEROOUT is not usable.
	zeroChunkSize = 1 << 20
)

// directIO selects O_DIRECT for aligned requests. It
// is off by default: bypassing the page cache was
// faster against a fast OSD but markedly slower against
// a latency-bound one, where the kernel's asynchronous
// readahead and writeback keep more requests in flight
// than the synchronous direct reads and writes do.
var directIO = false

// zeroChunk returns a shared, read-only, aligned
// buffer of zeros.
var zeroChunk = sync.OnceValue(func() []byte {
	return alignedBytes(zeroChunkSize, defaultDirectAlign)
})

// device provides positional I/O on a block device.
// With directIO enabled, requests whose offset and
// length are multiples of the logical block size
// bypass the page cache (O_DIRECT). Other requests,
// and devices that cannot be opened with O_DIRECT, use
// buffered I/O.
type device struct {
	// direct is the O_DIRECT handle; nil when the
	// device does not support direct I/O.
	direct *os.File
	// buffered is the page cache backed handle.
	buffered *os.File
	// align is the alignment direct I/O requires for
	// offset, length and memory.
	align int64
	// mu orders direct writes (shared) against
	// buffered writes (exclusive). A buffered write to
	// part of a page must not be in the page cache
	// while a direct write updates the same page on
	// the device, or writeback of that page would
	// overwrite the direct write with stale data.
	mu *sync.RWMutex
}

// openDevice opens path for buffered and, when
// enabled and supported, direct I/O. mu must be shared by all
// handles that write to the same device; it may be
// nil for read-only use.
func openDevice(
	path string, flag int, mu *sync.RWMutex,
) (*device, error) {
	buffered, err := os.OpenFile(path, flag, 0) //nolint:gosec // G304: path is the fixed device path
	if err != nil {
		return nil, err
	}
	if mu == nil {
		mu = &sync.RWMutex{}
	}
	d := &device{
		buffered: buffered,
		align:    defaultDirectAlign,
		mu:       mu,
	}

	if !directIO {
		return d, nil
	}

	direct, err := os.OpenFile(path, flag|unix.O_DIRECT, 0) //nolint:gosec // G304: path is the fixed device path
	if err != nil {
		// O_DIRECT is not supported here; use
		// buffered I/O only.
		return d, nil
	}
	d.direct = direct
	d.align = directAlignment(direct)

	return d, nil
}

// directAlignment returns the logical block size of
// the block device behind f, or defaultDirectAlign
// when f is not a block device.
func directAlignment(f *os.File) int64 {
	size, err := unix.IoctlGetInt(int(f.Fd()), unix.BLKSSZGET) //nolint:gosec // G115: fd fits int
	if err != nil || size <= 0 {
		return defaultDirectAlign
	}
	return int64(size)
}

// isDirect reports whether aligned requests bypass
// the page cache.
func (d *device) isDirect() bool {
	return d.direct != nil
}

// aligned reports whether a request can use direct
// I/O.
func (d *device) aligned(offset, length int64) bool {
	return d.direct != nil &&
		offset%d.align == 0 && length%d.align == 0
}

// readAt reads up to length bytes at offset. The
// result is shorter than length only at the end of
// the device.
func (d *device) readAt(offset, length int64) ([]byte, error) {
	if d.aligned(offset, length) {
		buf := alignedBytes(length, d.align)
		n, err := d.direct.ReadAt(buf, offset)
		if err == nil || err == io.EOF {
			return buf[:n], nil
		}
		if !errors.Is(err, unix.EINVAL) {
			return nil, fmt.Errorf(
				"pread at offset %d: %w", offset, err,
			)
		}
		// The device rejected the direct read; retry
		// through the page cache.
	}

	buf := make([]byte, length)
	n, err := d.buffered.ReadAt(buf, offset)
	if err != nil && err != io.EOF {
		return nil, fmt.Errorf(
			"pread at offset %d: %w", offset, err,
		)
	}
	return buf[:n], nil
}

// writeAt writes data at offset.
func (d *device) writeAt(data []byte, offset int64) error {
	if d.direct == nil {
		_, err := d.buffered.WriteAt(data, offset)
		if err != nil {
			return err
		}
		// Kick off non-blocking writeback so dirty
		// pages start flushing while later writes
		// arrive.
		_ = unix.SyncFileRange(int(d.buffered.Fd()), offset, int64(len(data)), unix.SYNC_FILE_RANGE_WRITE) //nolint:gosec // G115: fd fits int
		return nil
	}

	if d.aligned(offset, int64(len(data))) {
		if !isAligned(data, d.align) {
			buf := alignedBytes(int64(len(data)), d.align)
			copy(buf, data)
			data = buf
		}
		d.mu.RLock()
		_, err := d.direct.WriteAt(data, offset)
		d.mu.RUnlock()
		if !errors.Is(err, unix.EINVAL) {
			return err
		}
		// The device rejected the direct write; retry
		// through the page cache.
	}

	// Flush before releasing the lock so no dirty
	// page is left for a later direct write to race
	// with.
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, err := d.buffered.WriteAt(data, offset); err != nil {
		return err
	}
	return d.buffered.Sync()
}

// zeroRange zeroes length bytes at offset, using
// BLKZEROOUT when possible and writing zeros
// otherwise.
func (d *device) zeroRange(offset, length int64) error {
	if d.direct == nil {
		return zeroRange(d.buffered, offset, length)
	}

	// BLKZEROOUT drops the affected pages from the
	// page cache, so it is ordered like a direct write.
	d.mu.RLock()
	err := blkZeroOut(d.direct, offset, length)
	d.mu.RUnlock()
	if err == nil {
		return nil
	}

	zeros := zeroChunk()
	for length > 0 {
		n := min(int64(len(zeros)), length)
		if err := d.writeAt(zeros[:n], offset); err != nil {
			return err
		}
		offset += n
		length -= n
	}
	return nil
}

// sync flushes buffered writes and the device write
// cache. Both handles refer to the same device, so
// syncing one of them is sufficient.
func (d *device) sync() error {
	return d.buffered.Sync()
}

// close releases both handles.
func (d *device) close() error {
	var err error
	if d.direct != nil {
		err = d.direct.Close()
	}
	if cerr := d.buffered.Close(); cerr != nil && err == nil {
		err = cerr
	}
	return err
}

// alignedBytes returns an n-byte slice whose address
// is a multiple of align.
func alignedBytes(n, align int64) []byte {
	buf := make([]byte, n+align)
	shift := int64(0)
	if rem := addrOf(buf) % uintptr(align); rem != 0 {
		shift = align - int64(rem) //nolint:gosec // G115: rem < align
	}
	return buf[shift : shift+n : shift+n]
}

// isAligned reports whether data starts at an address
// that is a multiple of align.
func isAligned(data []byte, align int64) bool {
	return len(data) == 0 || addrOf(data)%uintptr(align) == 0
}

func addrOf(data []byte) uintptr {
	return uintptr(unsafe.Pointer(unsafe.SliceData(data))) //nolint:gosec // G103: address used for alignment only
}
