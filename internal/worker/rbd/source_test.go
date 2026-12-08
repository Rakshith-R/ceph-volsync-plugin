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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	apiv1 "github.com/RamenDR/ceph-volsync-plugin/internal/proto/api/v1"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/common"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/constant"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/pipeline"
)

type mockDiffIterator struct {
	blocks []diffBlock
	idx    int
}

func (m *mockDiffIterator) Next() (*diffBlock, bool) {
	if m.idx >= len(m.blocks) {
		return nil, false
	}
	b := &m.blocks[m.idx]
	m.idx++
	return b, true
}

func (m *mockDiffIterator) Close() error { return nil }

func collectAll(a *rbdIterAdapter) []*pipeline.ChangeBlock {
	var result []*pipeline.ChangeBlock
	for {
		b, ok := a.Next()
		if !ok {
			break
		}
		result = append(result, b)
	}
	return result
}

func TestRbdIterAdapter_FullDiff_GapBefore(t *testing.T) {
	iter := &mockDiffIterator{
		blocks: []diffBlock{
			{Offset: 1024, Len: 512},
		},
	}
	adapter := &rbdIterAdapter{
		iter:       iter,
		totalSize:  2048,
		chunkSize:  2048,
		isFullDiff: true,
	}

	blocks := collectAll(adapter)
	if len(blocks) != 3 {
		t.Fatalf("expected 3 blocks (gap + data + trailing), got %d", len(blocks))
	}
	// Gap before data
	if !blocks[0].IsZero || blocks[0].Offset != 0 || blocks[0].Len != 1024 {
		t.Errorf("block 0: expected zero gap [0,1024), got offset=%d len=%d isZero=%v", blocks[0].Offset, blocks[0].Len, blocks[0].IsZero)
	}
	// Data extent
	if blocks[1].IsZero || blocks[1].Offset != 1024 || blocks[1].Len != 512 {
		t.Errorf("block 1: expected data [1024,1536), got offset=%d len=%d isZero=%v", blocks[1].Offset, blocks[1].Len, blocks[1].IsZero)
	}
	// Trailing zero
	if !blocks[2].IsZero || blocks[2].Offset != 1536 || blocks[2].Len != 512 {
		t.Errorf("block 2: expected trailing zero [1536,2048), got offset=%d len=%d isZero=%v", blocks[2].Offset, blocks[2].Len, blocks[2].IsZero)
	}
}

func TestRbdIterAdapter_FullDiff_GapBetween(t *testing.T) {
	iter := &mockDiffIterator{
		blocks: []diffBlock{
			{Offset: 0, Len: 256},
			{Offset: 512, Len: 256},
		},
	}
	adapter := &rbdIterAdapter{
		iter:       iter,
		totalSize:  768,
		chunkSize:  1024,
		isFullDiff: true,
	}

	blocks := collectAll(adapter)
	if len(blocks) != 3 {
		t.Fatalf("expected 3 blocks (data + gap + data), got %d", len(blocks))
	}
	if blocks[0].IsZero || blocks[0].Offset != 0 || blocks[0].Len != 256 {
		t.Errorf("block 0: expected data [0,256)")
	}
	if !blocks[1].IsZero || blocks[1].Offset != 256 || blocks[1].Len != 256 {
		t.Errorf("block 1: expected zero gap [256,512), got offset=%d len=%d isZero=%v", blocks[1].Offset, blocks[1].Len, blocks[1].IsZero)
	}
	if blocks[2].IsZero || blocks[2].Offset != 512 || blocks[2].Len != 256 {
		t.Errorf("block 2: expected data [512,768)")
	}
}

func TestRbdIterAdapter_FullDiff_TrailingZero(t *testing.T) {
	iter := &mockDiffIterator{
		blocks: []diffBlock{
			{Offset: 0, Len: 512},
		},
	}
	adapter := &rbdIterAdapter{
		iter:       iter,
		totalSize:  1024,
		chunkSize:  1024,
		isFullDiff: true,
	}

	blocks := collectAll(adapter)
	if len(blocks) != 2 {
		t.Fatalf("expected 2 blocks (data + trailing zero), got %d", len(blocks))
	}
	if blocks[0].IsZero || blocks[0].Offset != 0 || blocks[0].Len != 512 {
		t.Errorf("block 0: expected data [0,512)")
	}
	if !blocks[1].IsZero || blocks[1].Offset != 512 || blocks[1].Len != 512 {
		t.Errorf("block 1: expected trailing zero [512,1024)")
	}
}

func TestRbdIterAdapter_FullDiff_NoGap(t *testing.T) {
	iter := &mockDiffIterator{
		blocks: []diffBlock{
			{Offset: 0, Len: 512},
			{Offset: 512, Len: 512},
		},
	}
	adapter := &rbdIterAdapter{
		iter:       iter,
		totalSize:  1024,
		chunkSize:  1024,
		isFullDiff: true,
	}

	blocks := collectAll(adapter)
	if len(blocks) != 2 {
		t.Fatalf("expected 2 blocks (contiguous data), got %d", len(blocks))
	}
	for i, b := range blocks {
		if b.IsZero {
			t.Errorf("block %d: should not be zero", i)
		}
	}
}

func TestRbdIterAdapter_IncrementalDiff_NoGaps(t *testing.T) {
	iter := &mockDiffIterator{
		blocks: []diffBlock{
			{Offset: 1024, Len: 512},
		},
	}
	adapter := &rbdIterAdapter{
		iter:       iter,
		totalSize:  4096,
		chunkSize:  4096,
		isFullDiff: false,
	}

	blocks := collectAll(adapter)
	if len(blocks) != 1 {
		t.Fatalf("expected 1 block (no gaps for incremental), got %d", len(blocks))
	}
	if blocks[0].IsZero {
		t.Error("block should not be zero for incremental diff")
	}
}

func TestRbdIterAdapter_FullDiff_LargeGapChunked(t *testing.T) {
	chunkSize := int64(256)
	iter := &mockDiffIterator{
		blocks: []diffBlock{
			{Offset: 1024, Len: 256},
		},
	}
	adapter := &rbdIterAdapter{
		iter:       iter,
		totalSize:  1280,
		chunkSize:  chunkSize,
		isFullDiff: true,
	}

	blocks := collectAll(adapter)
	// Gap [0,1024) chunked into 4 × 256 + data [1024,1280)
	if len(blocks) != 5 {
		t.Fatalf("expected 5 blocks (4 zero chunks + 1 data), got %d", len(blocks))
	}
	for i := range 4 {
		if !blocks[i].IsZero || blocks[i].Len != chunkSize {
			t.Errorf("block %d: expected zero chunk of %d, got isZero=%v len=%d", i, chunkSize, blocks[i].IsZero, blocks[i].Len)
		}
		if blocks[i].Offset != int64(i)*chunkSize {
			t.Errorf("block %d: expected offset %d, got %d", i, int64(i)*chunkSize, blocks[i].Offset)
		}
	}
	if blocks[4].IsZero || blocks[4].Offset != 1024 {
		t.Errorf("block 4: expected data at 1024, got offset=%d isZero=%v", blocks[4].Offset, blocks[4].IsZero)
	}
}

func TestRbdIterAdapter_FilePath(t *testing.T) {
	iter := &mockDiffIterator{
		blocks: []diffBlock{{Offset: 0, Len: 64}},
	}
	adapter := &rbdIterAdapter{
		iter:       iter,
		totalSize:  64,
		chunkSize:  1024,
		isFullDiff: false,
	}
	blocks := collectAll(adapter)
	if len(blocks) != 1 || blocks[0].FilePath != constant.DevicePath {
		t.Errorf("expected FilePath=%s, got %s", constant.DevicePath, blocks[0].FilePath)
	}
}

func TestRbdIterAdapter_ReqIDSequential(t *testing.T) {
	iter := &mockDiffIterator{
		blocks: []diffBlock{
			{Offset: 0, Len: 256},
			{Offset: 512, Len: 256},
		},
	}
	adapter := &rbdIterAdapter{
		iter:       iter,
		totalSize:  1024,
		chunkSize:  1024,
		isFullDiff: true,
	}

	blocks := collectAll(adapter)
	for i, b := range blocks {
		if b.ReqID != uint64(i) {
			t.Errorf("block %d: expected ReqID=%d, got %d", i, i, b.ReqID)
		}
	}
}

func TestRbdIterAdapter_EmptyIterFullDiff(t *testing.T) {
	iter := &mockDiffIterator{}
	adapter := &rbdIterAdapter{
		iter:       iter,
		totalSize:  512,
		chunkSize:  512,
		isFullDiff: true,
	}

	blocks := collectAll(adapter)
	if len(blocks) != 1 {
		t.Fatalf("expected 1 zero block for empty iter with full diff, got %d", len(blocks))
	}
	if !blocks[0].IsZero || blocks[0].Offset != 0 || blocks[0].Len != 512 {
		t.Errorf("expected full zero block [0,512), got offset=%d len=%d isZero=%v", blocks[0].Offset, blocks[0].Len, blocks[0].IsZero)
	}
}

// rawFrame is a decoded raw frame received by the
// test handler.
type rawFrame struct {
	reqID  uint64
	offset uint64
	length uint64
	flags  uint8
	data   []byte
}

// recordingRawHandler records raw frames and acks each
// one with its reqID.
type recordingRawHandler struct {
	mu     sync.Mutex
	frames []rawFrame
}

func (h *recordingRawHandler) handle(
	_ context.Context, conn net.Conn,
) {
	br := bufio.NewReaderSize(conn, 64*1024)
	for {
		var hdr [rawHeaderSize]byte
		_, err := io.ReadFull(br, hdr[:])
		if err != nil {
			return
		}
		f := rawFrame{
			reqID:  binary.BigEndian.Uint64(hdr[0:8]),
			offset: binary.BigEndian.Uint64(hdr[8:16]),
			length: binary.BigEndian.Uint64(hdr[16:24]),
			flags:  hdr[24],
		}
		if f.flags == rawFlagEOF {
			var ack [rawAckSize]byte
			binary.BigEndian.PutUint64(ack[:], rawAckEOF)
			_, _ = conn.Write(ack[:])
			return
		}
		if f.flags == rawFlagData {
			f.data = make([]byte, f.length)
			if _, err := io.ReadFull(br, f.data); err != nil {
				return
			}
		}
		h.mu.Lock()
		h.frames = append(h.frames, f)
		h.mu.Unlock()

		var ack [rawAckSize]byte
		binary.BigEndian.PutUint64(ack[:], f.reqID)
		if _, err := conn.Write(ack[:]); err != nil {
			return
		}
	}
}

// TestRawTransport_RoundTrip verifies the raw mTLS TCP
// data plane over the real StartRawTLSListener: data and
// zero frames are received intact, every frame is
// acknowledged, streams round-robin across connections
// and the client observes io.EOF after the destination
// closes on the EOF frame.
func TestRawTransport_RoundTrip(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	handler := &recordingRawHandler{}
	syncServer := common.NewSyncServer(nil, nil, nil)
	certHandler := &common.CertExchangeHandler{
		ServerCtx:      ctx,
		SyncServer:     syncServer,
		RawConnHandler: handler.handle,
	}
	syncServer.SetCertHandler(certHandler)
	t.Cleanup(syncServer.StopDirectTLS)

	clientCert, err := common.GenerateEphemeralCert()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := certHandler.ExchangeCerts(ctx, &apiv1.ExchangeCertsRequest{
		ClientCertPem: clientCert.CertPEM,
	})
	if errors.Is(err, syscall.EADDRINUSE) {
		t.Skipf("direct TLS port unavailable: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	address := net.JoinHostPort(
		"127.0.0.1", strconv.Itoa(int(resp.DirectTlsPort)),
	)
	tlsConfig, err := common.NewClientTLSConfig(clientCert, resp.ServerCertPem)
	if err != nil {
		t.Fatal(err)
	}

	// Dial 2 conns explicitly: rawDataConns is 8 in
	// production, but this test verifies round-robin
	// distribution across connections.
	conns, err := dialRawDataConns(
		ctx, logr.Discard(), address, tlsConfig, 2,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRawDataConns(conns)
	if len(conns) != 2 {
		t.Fatalf("expected %d conns, got %d", 2, len(conns))
	}

	factory := rawStreamFactory(conns)
	stream1, err := factory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stream2, err := factory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stream1.(*rawWriteStream).conn == stream2.(*rawWriteStream).conn {
		t.Fatal("consecutive streams used the same conn")
	}

	stream, err := factory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte{0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04}
	if err := stream.Send(&apiv1.WriteRequest{
		Blocks: []*apiv1.ChangedBlock{
			{
				RequestId: 7,
				Offset:    0,
				Length:    uint64(len(data)),
				Data:      data,
			},
			{
				RequestId: 8,
				Offset:    4096,
				Length:    4096,
				IsZero:    true,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	seen := map[uint64]bool{}
	deadline := time.Now().Add(5 * time.Second)
	for len(seen) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for acks, got %v", seen)
		}
		r, err := stream.Recv()
		if err != nil {
			t.Fatalf("recv ack: %v", err)
		}
		for _, id := range r.AcknowledgedIds {
			seen[id] = true
		}
	}

	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF after close, got %v", err)
	}

	handler.mu.Lock()
	defer handler.mu.Unlock()
	if len(handler.frames) != 2 {
		t.Fatalf("expected 2 frames, got %d", len(handler.frames))
	}
	f0 := handler.frames[0]
	if f0.reqID != 7 || f0.offset != 0 ||
		f0.length != uint64(len(data)) || f0.flags != rawFlagData ||
		!bytes.Equal(f0.data, data) {
		t.Errorf("frame 0 mismatch: %+v", f0)
	}
	f1 := handler.frames[1]
	if f1.reqID != 8 || f1.offset != 4096 ||
		f1.length != 4096 || f1.flags != rawFlagZero {
		t.Errorf("frame 1 mismatch: %+v", f1)
	}
}

// TestRawTransport_RecvUnexpectedEOF verifies that if the
// server closes the connection without sending rawAckEOF,
// rawWriteStream.Recv returns io.ErrUnexpectedEOF instead
// of io.EOF.
func TestRawTransport_RecvUnexpectedEOF(t *testing.T) {
	s := &rawWriteStream{br: bufio.NewReader(bytes.NewReader(nil))}
	if _, err := s.Recv(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected io.ErrUnexpectedEOF, got %v", err)
	}
}

// TestRawTransport_DialRefused verifies that dialRawDataConns
// surfaces an error (instead of hanging) when the destination
// is unreachable.
func TestRawTransport_DialRefused(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := lis.Addr().String()
	_ = lis.Close()

	serverCert, err := common.GenerateEphemeralCert()
	if err != nil {
		t.Fatal(err)
	}
	clientCert, err := common.GenerateEphemeralCert()
	if err != nil {
		t.Fatal(err)
	}
	tlsConfig, err := common.NewClientTLSConfig(
		clientCert, serverCert.CertPEM,
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := dialRawDataConns(
		ctx, logr.Discard(), address, tlsConfig, 2,
	); err == nil {
		t.Fatal("expected dial error, got nil")
	}
}

// TestRawTransport_DialWithPacing verifies that
// dialRawDataConns succeeds on loopback with
// SO_MAX_PACING_RATE enabled and that the kernel accepts
// the configured pacing rate on a loopback TCP socket.
func TestRawTransport_DialWithPacing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	handler := &recordingRawHandler{}
	syncServer := common.NewSyncServer(nil, nil, nil)
	certHandler := &common.CertExchangeHandler{
		ServerCtx:      ctx,
		SyncServer:     syncServer,
		RawConnHandler: handler.handle,
	}
	syncServer.SetCertHandler(certHandler)
	t.Cleanup(syncServer.StopDirectTLS)

	clientCert, err := common.GenerateEphemeralCert()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := certHandler.ExchangeCerts(ctx, &apiv1.ExchangeCertsRequest{
		ClientCertPem: clientCert.CertPEM,
	})
	if errors.Is(err, syscall.EADDRINUSE) {
		t.Skipf("direct TLS port unavailable: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	address := net.JoinHostPort(
		"127.0.0.1", strconv.Itoa(int(resp.DirectTlsPort)),
	)
	tlsConfig, err := common.NewClientTLSConfig(clientCert, resp.ServerCertPem)
	if err != nil {
		t.Fatal(err)
	}

	conns, err := dialRawDataConns(
		ctx, logr.Discard(), address, tlsConfig, rawDataConns,
	)
	if err != nil {
		t.Fatalf("dialRawDataConns with pacing: %v", err)
	}
	defer closeRawDataConns(conns)
	if len(conns) != rawDataConns {
		t.Fatalf("expected %d conns, got %d", rawDataConns, len(conns))
	}

	// Verify the kernel accepts SO_MAX_PACING_RATE with the
	// configured value on a loopback TCP socket.
	rawConn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rawConn.Close() }()
	tcpConn, ok := rawConn.(*net.TCPConn)
	if !ok {
		t.Fatal("expected *net.TCPConn")
	}
	rc, err := tcpConn.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var sockErr error
	var got int
	if err := rc.Control(func(fd uintptr) {
		sockErr = unix.SetsockoptInt(
			int(fd), unix.SOL_SOCKET, unix.SO_MAX_PACING_RATE,
			int(rawMaxPacingRatePerConn), //nolint:gosec // G115: value fits in int32/u32
		)
		if sockErr == nil {
			got, sockErr = unix.GetsockoptInt(
				int(fd), unix.SOL_SOCKET, unix.SO_MAX_PACING_RATE,
			)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if sockErr != nil {
		t.Fatalf("SO_MAX_PACING_RATE set/get: %v", sockErr)
	}
	if uint64(got) != rawMaxPacingRatePerConn {
		t.Fatalf(
			"SO_MAX_PACING_RATE = %d, want %d",
			uint64(got), rawMaxPacingRatePerConn,
		)
	}
}
