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
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/peer"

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

// peerWriteHandler records the peer address of each
// Write stream it serves, keyed by the RequestId of
// the messages received, and blocks until the client
// closes the stream.
type peerWriteHandler struct {
	mu    sync.Mutex
	peers map[uint64]string
}

func (h *peerWriteHandler) Write(
	stream grpc.BidiStreamingServer[
		apiv1.WriteRequest, apiv1.WriteResponse,
	],
) error {
	peerAddr := ""
	if p, ok := peer.FromContext(stream.Context()); ok {
		peerAddr = p.Addr.String()
	}
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		h.mu.Lock()
		if h.peers == nil {
			h.peers = map[uint64]string{}
		}
		for _, b := range req.Blocks {
			h.peers[b.RequestId] = peerAddr
		}
		h.mu.Unlock()
	}
}

func (h *peerWriteHandler) peerAddr(id uint64) (string, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	addr, ok := h.peers[id]
	return addr, ok
}

func (h *peerWriteHandler) recorded() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.peers)
}

// TestDialDataConns_PrewarmsAndRoundRobins verifies
// that dialDataConns with n=2 pre-warms the connections
// to Ready and that dataStreamFactory opens streams
// round-robin across the 2 connections.
func TestDialDataConns_PrewarmsAndRoundRobins(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	handler := &peerWriteHandler{}
	syncServer := common.NewSyncServer(handler, nil, nil)
	certHandler := &common.CertExchangeHandler{
		ServerCtx:  ctx,
		SyncServer: syncServer,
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

	conns, err := dialDataConns(
		ctx, logr.Discard(), address, tlsConfig, defaultDataConnCount,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer closeDataConns(conns)

	if len(conns) != defaultDataConnCount {
		t.Fatalf(
			"expected %d conns, got %d",
			defaultDataConnCount, len(conns),
		)
	}
	for i, conn := range conns {
		if state := conn.GetState(); state != connectivity.Ready {
			t.Errorf("conn %d: state = %v, want Ready", i, state)
		}
	}

	factory := dataStreamFactory(conns)
	const streamCount = 4
	for i := range streamCount {
		stream, err := factory(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&apiv1.WriteRequest{
			Blocks: []*apiv1.ChangedBlock{{
				RequestId: uint64(100 + i), //nolint:gosec // G115: test ID
			}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for handler.recorded() < streamCount {
		if time.Now().After(deadline) {
			t.Fatalf(
				"timed out waiting for %d Write messages, got %d",
				streamCount, handler.recorded(),
			)
		}
		time.Sleep(10 * time.Millisecond)
	}

	peerFor := func(i int) string {
		t.Helper()
		addr, ok := handler.peerAddr(uint64(100 + i)) //nolint:gosec // G115: test ID
		if !ok {
			t.Fatalf("no peer recorded for request %d", 100+i)
		}
		return addr
	}
	if peerFor(0) == peerFor(1) {
		t.Fatal("consecutive streams used the same conn")
	}
	for i := 2; i < streamCount; i++ {
		if peerFor(i) != peerFor(i-2) {
			t.Errorf(
				"stream %d peer %s, want %s (round-robin)",
				i, peerFor(i), peerFor(i-2),
			)
		}
	}
}
