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
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	"golang.org/x/sys/unix"

	apiv1 "github.com/RamenDR/ceph-volsync-plugin/internal/proto/api/v1"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/common"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/pipeline"
)

// rawHeaderSize is the size of one raw frame header:
// [reqID:8][offset:8][length:8][flags:1], big-endian.
const rawHeaderSize = 25

// Raw frame flag values.
const (
	rawFlagData uint8 = 0
	rawFlagZero uint8 = 1
	rawFlagEOF  uint8 = 0xFF
)

// rawAckSize is the size of one raw ack frame:
// [reqID:8], big-endian.
const rawAckSize = 8

// rawAckEOF is the sentinel ack written by the destination
// after a raw stream completes cleanly. It tells the source
// that the destination closed the stream in order, as opposed
// to the connection dropping mid-stream.
const rawAckEOF = ^uint64(0)

// rawPoolBufSize is the buffer size handed out by rawBufPool.
const rawPoolBufSize = 4 * 1024 * 1024

// rawDataConns is the number of raw TLS data connections
// opened to the destination, one per data send worker.
// Sweet spot under CUBIC loss: 8 flows limit each loss to
// ~3.75% cwnd cut without 16-flow burst collision.
const rawDataConns = 8

// rawWriteWorkersPerConn is the number of device write
// workers per raw data connection. 8 conns x 2 writers =
// 16 concurrent block writers total.
const rawWriteWorkersPerConn = 2

// rawMaxPacingRatePerConn is the per-connection pacing rate
// applied via SO_MAX_PACING_RATE. 1 GiB/s per conn. Setting
// SO_MAX_PACING_RATE activates kernel internal TCP pacing
// (SK_PACING_NEEDED) without requiring the fq qdisc or
// privileges, but without capping healthy flows when another
// flow backs off after a drop. 1 << 30 = 1,073,741,824 fits
// in signed 32-bit int.
const rawMaxPacingRatePerConn uint64 = 1024 * 1024 * 1024

// rawWriteQueueDepth is the buffer size of the per-conn
// write channel. It keeps network receive completely
// decoupled from disk writes.
const rawWriteQueueDepth = 16

// rawBufPool recycles 4 MiB buffers for incoming data frames
// so the destination writes them to the device with zero heap
// allocations per 4 MiB block.
var rawBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, rawPoolBufSize)
		return &b
	},
}

// rawBlockWork is one decoded raw frame queued for the device
// write workers.
type rawBlockWork struct {
	reqID  uint64
	offset uint64
	length uint64
	isZero bool
	data   []byte
	// buf is the pooled buffer backing data, nil when data
	// was allocated outside the pool. It is returned to the
	// pool by the write worker.
	buf *[]byte
}

// HandleRawConn serves one raw mTLS data connection. It reads
// raw frames, writes data and zero ranges to the block device
// and sends one 8-byte big-endian acknowledgement per frame.
// The device is opened lazily on the first non-EOF frame.
func (s *RBDDataServer) HandleRawConn(
	ctx context.Context, conn net.Conn,
) {
	streamStart := time.Now()
	var recvNs, writeNs atomic.Int64
	var totalBytes, blocks atomic.Int64

	g, gctx := errgroup.WithContext(ctx)
	writeCh := make(chan rawBlockWork, rawWriteQueueDepth)
	var sendMu sync.Mutex
	bw := bufio.NewWriterSize(conn, 64*1024)

	// If a write worker fails, cancel the read side so
	// io.ReadFull unblocks instead of deadlocking. Note
	// g.Wait cancels gctx even on success, so this also
	// fires on normal completion; the completion path
	// below stops it and clears the deadline before the
	// final rawAckEOF write. afterFuncDone lets us wait
	// for an already-started callback so the clear below
	// cannot be reordered before it.
	afterFuncDone := make(chan struct{})
	stopWatch := context.AfterFunc(gctx, func() {
		_ = conn.SetDeadline(time.Now())
		close(afterFuncDone)
	})

	var file *device
	defer func() {
		if file != nil {
			if cerr := file.close(); cerr != nil {
				s.logger.Error(
					cerr, "failed to close block device",
					"path", s.devicePath,
				)
			}
		}
	}()

	for range rawWriteWorkersPerConn {
		g.Go(func() error {
			for work := range writeCh {
				writeStart := time.Now()
				var err error
				if work.isZero {
					err = file.zeroRange(
						int64(work.offset), //nolint:gosec // G115: value within safe range
						int64(work.length), //nolint:gosec // G115: value within safe range
					)
				} else {
					err = file.writeAt(
						work.data,
						int64(work.offset), //nolint:gosec // G115: value within safe range
					)
				}
				writeNs.Add(time.Since(writeStart).Nanoseconds())
				if work.buf != nil {
					rawBufPool.Put(work.buf)
				}
				if err != nil {
					return fmt.Errorf(
						"write block at offset %d: %w",
						work.offset, err,
					)
				}
				totalBytes.Add(int64(work.length))
				blocks.Add(1)

				var ack [rawAckSize]byte
				binary.BigEndian.PutUint64(ack[:], work.reqID)
				sendMu.Lock()
				_, werr := bw.Write(ack[:])
				if werr == nil {
					werr = bw.Flush()
				}
				sendMu.Unlock()
				if werr != nil {
					return fmt.Errorf("send ack for reqID %d: %w", work.reqID, werr)
				}
			}
			return nil
		})
	}

	var readErr error
	br := bufio.NewReaderSize(conn, 1024*1024)
readLoop:
	for {
		readStart := time.Now()
		var hdr [rawHeaderSize]byte
		_, err := io.ReadFull(br, hdr[:])
		recvNs.Add(time.Since(readStart).Nanoseconds())
		if err != nil {
			if err == io.EOF {
				break readLoop
			}
			var nerr net.Error
			if errors.As(err, &nerr) && nerr.Timeout() && gctx.Err() != nil {
				// The context was cancelled (listener
				// stopped or a writer failed) and our
				// deadline fired; not a protocol error.
				break readLoop
			}
			readErr = err
			break readLoop
		}

		reqID := binary.BigEndian.Uint64(hdr[0:8])
		offset := binary.BigEndian.Uint64(hdr[8:16])
		length := binary.BigEndian.Uint64(hdr[16:24])
		flags := hdr[24]

		if flags == rawFlagEOF {
			break readLoop
		}

		if length > uint64(common.MaxGRPCMessageSize) {
			readErr = fmt.Errorf(
				"raw frame reqID %d length %d exceeds maximum %d",
				reqID, length, common.MaxGRPCMessageSize,
			)
			break readLoop
		}

		if file == nil {
			f, err := openDevice(s.devicePath, os.O_RDWR, &s.ioMu)
			if err != nil {
				readErr = fmt.Errorf(
					"failed to open block device %s: %w",
					s.devicePath, err,
				)
				break readLoop
			}
			file = f
			s.logger.V(1).Info(
				"Opened block device",
				"directIO", file.isDirect(),
			)
		}

		work := rawBlockWork{
			reqID:  reqID,
			offset: offset,
			length: length,
		}

		switch flags {
		case rawFlagData:
			var buf []byte
			var bufPtr *[]byte
			if length <= rawPoolBufSize {
				p, ok := rawBufPool.Get().(*[]byte)
				if ok {
					buf = (*p)[:length]
					bufPtr = p
				} else {
					b := make([]byte, rawPoolBufSize)
					buf = b[:length]
					bufPtr = &b
				}
			} else {
				buf = make([]byte, length)
			}
			payloadStart := time.Now()
			_, err := io.ReadFull(br, buf)
			recvNs.Add(time.Since(payloadStart).Nanoseconds())
			if err != nil {
				if bufPtr != nil {
					rawBufPool.Put(bufPtr)
				}
				readErr = fmt.Errorf(
					"read data for reqID %d: %w", reqID, err,
				)
				break readLoop
			}
			work.data = buf
			work.buf = bufPtr
		case rawFlagZero:
			work.isZero = true
		default:
			readErr = fmt.Errorf(
				"unknown raw frame flags: %#x", flags,
			)
			break readLoop
		}

		select {
		case writeCh <- work:
		case <-gctx.Done():
			if work.buf != nil {
				rawBufPool.Put(work.buf)
			}
			break readLoop
		}
	}

	close(writeCh)
	gerr := g.Wait()
	// g.Wait cancels gctx, firing the AfterFunc above and
	// stamping a past deadline on conn. Stop it (or wait
	// for it) and clear the deadline so the final
	// rawAckEOF write below is not truncated into a bad
	// TLS record. On shutdown the deadline stays in place
	// to unblock failed ack writes.
	if !stopWatch() {
		<-afterFuncDone
	}
	_ = conn.SetDeadline(time.Time{})

	if gerr == nil && readErr == nil {
		var ack [rawAckSize]byte
		binary.BigEndian.PutUint64(ack[:], rawAckEOF)
		sendMu.Lock()
		_, werr := bw.Write(ack[:])
		if werr == nil {
			werr = bw.Flush()
		}
		sendMu.Unlock()
		if werr != nil {
			readErr = fmt.Errorf("send raw ack EOF: %w", werr)
		} else {
			s.logger.Info(
				"Raw write stream completed",
				"wallMs", time.Since(streamStart).Milliseconds(),
				"recvMs", recvNs.Load()/1e6,
				"writeMs", writeNs.Load()/1e6,
				"bytes", totalBytes.Load(),
				"blocks", blocks.Load(),
			)
			return
		}
	}
	if gerr == nil {
		gerr = readErr
	}
	s.logger.Error(gerr, "Raw write stream failed")
}

// dialRawDataConns opens n raw TLS connections to the destination
// in parallel, completing the TLS handshake before returning.
func dialRawDataConns(
	ctx context.Context, logger logr.Logger,
	address string, tlsConfig *tls.Config, n int,
) ([]*tls.Conn, error) {
	conns := make([]*tls.Conn, n)
	var pacingSet atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	for i := range n {
		g.Go(func() error {
			var d net.Dialer
			d.Timeout = 30 * time.Second
			rawConn, err := d.DialContext(gctx, "tcp", address)
			if err != nil {
				return fmt.Errorf("dial %s: %w", address, err)
			}
			if tcpConn, ok := rawConn.(*net.TCPConn); ok {
				_ = tcpConn.SetNoDelay(true)
				// SO_MAX_PACING_RATE reads an int/u32 in the
				// kernel (net/core/sock.c), so SetsockoptInt is
				// the correct fit; 30*1024*1024 fits in u32.
				var sockErr error
				if rc, err := tcpConn.SyscallConn(); err == nil {
					if cerr := rc.Control(func(fd uintptr) {
						sockErr = unix.SetsockoptInt(
							int(fd), unix.SOL_SOCKET,
							unix.SO_MAX_PACING_RATE,
							int(rawMaxPacingRatePerConn), //nolint:gosec // G115: value fits in int32/u32
						)
					}); cerr != nil {
						sockErr = cerr
					}
				} else {
					sockErr = err
				}
				if sockErr != nil {
					logger.V(1).Info(
						"Failed to set SO_MAX_PACING_RATE",
						"error", sockErr,
					)
				} else {
					pacingSet.Add(1)
				}
			}
			tlsConn := tls.Client(rawConn, tlsConfig)
			if err := tlsConn.HandshakeContext(gctx); err != nil {
				_ = rawConn.Close()
				return fmt.Errorf(
					"TLS handshake with %s: %w", address, err,
				)
			}
			conns[i] = tlsConn
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		closeRawDataConns(conns)
		return nil, err
	}
	logger.Info(
		"Opened raw data conns",
		"address", address,
		"count", n,
		"pacingRateBytesPerSec", rawMaxPacingRatePerConn,
		"pacingEnabledConns", pacingSet.Load(),
	)
	return conns, nil
}

// closeRawDataConns closes all non-nil connections.
func closeRawDataConns(conns []*tls.Conn) {
	for _, c := range conns {
		if c != nil {
			_ = c.Close()
		}
	}
}

// rawWriteStream implements grpc.BidiStreamingClient over one raw
// TLS data connection. Each block is sent as one raw frame.
type rawWriteStream struct {
	grpc.ClientStream
	conn    *tls.Conn
	bw      *bufio.Writer
	br      *bufio.Reader
	sendMu  sync.Mutex
	eofSeen bool
}

// Send writes each block as one raw frame and flushes.
func (s *rawWriteStream) Send(req *apiv1.WriteRequest) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()

	var hdr [rawHeaderSize]byte
	for _, block := range req.Blocks {
		binary.BigEndian.PutUint64(hdr[0:8], block.RequestId)
		binary.BigEndian.PutUint64(hdr[8:16], block.Offset)
		binary.BigEndian.PutUint64(hdr[16:24], block.Length)
		if block.IsZero {
			hdr[24] = rawFlagZero
		} else {
			hdr[24] = rawFlagData
		}
		if _, err := s.bw.Write(hdr[:]); err != nil {
			return err
		}
		if !block.IsZero {
			if _, err := s.bw.Write(block.Data); err != nil {
				return err
			}
		}
	}
	return s.bw.Flush()
}

// CloseSend writes the raw EOF frame and flushes.
func (s *rawWriteStream) CloseSend() error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()

	var hdr [rawHeaderSize]byte
	hdr[24] = rawFlagEOF
	if _, err := s.bw.Write(hdr[:]); err != nil {
		return err
	}
	return s.bw.Flush()
}

// Recv reads one raw ack and drains any immediately buffered acks
// into AcknowledgedIds. It returns io.EOF once the destination
// signals clean completion with rawAckEOF or after a rawAckEOF was
// already observed. If the destination closes the connection
// without rawAckEOF it returns io.ErrUnexpectedEOF.
func (s *rawWriteStream) Recv() (*apiv1.WriteResponse, error) {
	if s.eofSeen {
		return nil, io.EOF
	}
	var ack [rawAckSize]byte
	if _, err := io.ReadFull(s.br, ack[:]); err != nil {
		if err == io.EOF {
			// Server closed without rawAckEOF.
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	id := binary.BigEndian.Uint64(ack[:])
	if id == rawAckEOF {
		s.eofSeen = true
		return nil, io.EOF
	}
	ids := []uint64{id}
	for s.br.Buffered() >= rawAckSize {
		if _, err := io.ReadFull(s.br, ack[:]); err != nil {
			break
		}
		id = binary.BigEndian.Uint64(ack[:])
		if id == rawAckEOF {
			s.eofSeen = true
			break
		}
		ids = append(ids, id)
	}
	return &apiv1.WriteResponse{AcknowledgedIds: ids}, nil
}

// rawStreamFactory returns a StreamFactory that creates raw streams
// on conns in round-robin order.
func rawStreamFactory(conns []*tls.Conn) pipeline.StreamFactory {
	var next atomic.Uint64
	return func(
		_ context.Context,
	) (grpc.BidiStreamingClient[
		apiv1.WriteRequest, apiv1.WriteResponse,
	], error) {
		i := (next.Add(1) - 1) % uint64(len(conns))
		conn := conns[i]
		return &rawWriteStream{
			conn: conn,
			bw:   bufio.NewWriterSize(conn, 1024*1024),
			br:   bufio.NewReaderSize(conn, 64*1024),
		}, nil
	}
}
