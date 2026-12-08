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
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/grpc"

	apiv1 "github.com/RamenDR/ceph-volsync-plugin/internal/proto/api/v1"
	"golang.org/x/sys/unix"
)

func TestWriteBlocks_Uncompressed(t *testing.T) {
	f, err := os.CreateTemp("", "desttest")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Remove(f.Name()) }()
	_ = f.Truncate(1024)

	data := []byte("raw block data!!")
	srv := &RBDDataServer{logger: logr.Discard(), devicePath: f.Name()}
	dev, err := openDevice(f.Name(), os.O_RDWR, &srv.ioMu)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dev.close() }()
	err = srv.writeBlocks(dev, &apiv1.WriteRequest{
		Blocks: []*apiv1.ChangedBlock{{
			Offset: 0, Length: uint64(len(data)), Data: data,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, len(data))
	_, _ = f.ReadAt(buf, 0)
	if string(buf) != string(data) {
		t.Fatalf("data mismatch: %q", buf)
	}
}

func TestWriteBlocks_ZeroBlockFallocate(t *testing.T) {
	f, err := os.CreateTemp("", "desttest-zero")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Remove(f.Name()) }()
	_ = f.Truncate(1024)

	// Check if fallocate PUNCH_HOLE is supported on this filesystem
	if err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, 0, 16); err != nil {
		t.Skipf("FALLOC_FL_PUNCH_HOLE not supported: %v", err)
	}

	// Write non-zero data first
	nonZero := make([]byte, 512)
	for i := range nonZero {
		nonZero[i] = 0xFF
	}
	if _, err := f.WriteAt(nonZero, 0); err != nil {
		t.Fatal(err)
	}

	srv := &RBDDataServer{logger: logr.Discard(), devicePath: f.Name()}
	dev, err := openDevice(f.Name(), os.O_RDWR, &srv.ioMu)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dev.close() }()
	err = srv.writeBlocks(dev, &apiv1.WriteRequest{
		Blocks: []*apiv1.ChangedBlock{{
			Offset: 0, Length: 512, IsZero: true,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 512)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	for i, b := range buf {
		if b != 0 {
			t.Fatalf("byte %d not zero after fallocate: %x", i, b)
		}
	}
}

// mockWriteStream implements grpc.BidiStreamingServer
// for Write RPC testing. It serves a fixed sequence of
// WriteRequests and records all acknowledged IDs.
type mockWriteStream struct {
	grpc.BidiStreamingServer[
		apiv1.WriteRequest,
		apiv1.WriteResponse,
	]
	mu   sync.Mutex
	reqs []*apiv1.WriteRequest
	idx  int
	acks []uint64
}

func (m *mockWriteStream) Recv() (
	*apiv1.WriteRequest, error,
) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.idx >= len(m.reqs) {
		return nil, io.EOF
	}
	req := m.reqs[m.idx]
	m.idx++
	return req, nil
}

func (m *mockWriteStream) Send(
	resp *apiv1.WriteResponse,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.acks = append(m.acks, resp.AcknowledgedIds...)
	return nil
}

func (m *mockWriteStream) Context() context.Context {
	return context.Background()
}

func (m *mockWriteStream) acknowledgedIDs() []uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := append([]uint64(nil), m.acks...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// TestWrite_MultipleBatches verifies that Write handles
// several WriteRequest batches over a bidi stream, writes
// all blocks accurately and acknowledges every request ID.
func TestWrite_MultipleBatches(t *testing.T) {
	f, err := os.CreateTemp("", "destwrite-multi")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Remove(f.Name()) }()
	if err := f.Truncate(4096); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	batches := []*apiv1.WriteRequest{
		{Blocks: []*apiv1.ChangedBlock{
			{RequestId: 10, Offset: 0, Length: 8, Data: []byte("aaaaaaaa")},
			{RequestId: 11, Offset: 512, Length: 8, Data: []byte("bbbbbbbb")},
		}},
		{Blocks: []*apiv1.ChangedBlock{
			{RequestId: 12, Offset: 1024, Length: 8, Data: []byte("cccccccc")},
		}},
		{Blocks: []*apiv1.ChangedBlock{
			{RequestId: 13, Offset: 1536, Length: 8, Data: []byte("dddddddd")},
			{RequestId: 14, Offset: 2048, Length: 8, Data: []byte("eeeeeeee")},
			{RequestId: 15, Offset: 2560, Length: 8, Data: []byte("ffffffff")},
		}},
	}

	stream := &mockWriteStream{reqs: batches}
	srv := &RBDDataServer{
		logger:     logr.Discard(),
		devicePath: f.Name(),
	}
	if err := srv.Write(stream); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	checks := []struct {
		offset int64
		data   string
	}{
		{0, "aaaaaaaa"},
		{512, "bbbbbbbb"},
		{1024, "cccccccc"},
		{1536, "dddddddd"},
		{2048, "eeeeeeee"},
		{2560, "ffffffff"},
	}
	rf, err := os.Open(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rf.Close() }()
	for _, c := range checks {
		buf := make([]byte, len(c.data))
		if _, err := rf.ReadAt(buf, c.offset); err != nil {
			t.Fatal(err)
		}
		if string(buf) != c.data {
			t.Errorf(
				"offset %d: got %q, want %q",
				c.offset, buf, c.data,
			)
		}
	}

	gotIDs := stream.acknowledgedIDs()
	wantIDs := []uint64{10, 11, 12, 13, 14, 15}
	if len(gotIDs) != len(wantIDs) {
		t.Fatalf("acked IDs = %v, want %v", gotIDs, wantIDs)
	}
	for i, id := range wantIDs {
		if gotIDs[i] != id {
			t.Fatalf("acked IDs = %v, want %v", gotIDs, wantIDs)
		}
	}
}

// blockingRecvStream serves one WriteRequest on the first
// Recv call and blocks subsequent Recv calls on recvBlock.
// Send always fails with sendErr.
type blockingRecvStream struct {
	grpc.BidiStreamingServer[
		apiv1.WriteRequest,
		apiv1.WriteResponse,
	]
	req       *apiv1.WriteRequest
	recvBlock chan struct{}
	sendErr   error
	mu        sync.Mutex
	recvCalls int
}

func (m *blockingRecvStream) Recv() (
	*apiv1.WriteRequest, error,
) {
	m.mu.Lock()
	m.recvCalls++
	call := m.recvCalls
	m.mu.Unlock()
	if call == 1 {
		return m.req, nil
	}
	<-m.recvBlock
	return nil, io.EOF
}

func (m *blockingRecvStream) Send(
	*apiv1.WriteResponse,
) error {
	return m.sendErr
}

func (m *blockingRecvStream) Context() context.Context {
	return context.Background()
}

// TestWrite_WriterErrorDoesNotDeadlock verifies that a
// writer failure (Send error) makes Write return that error
// promptly, even though the receiver is blocked inside
// stream.Recv and can never observe the cancellation.
func TestWrite_WriterErrorDoesNotDeadlock(t *testing.T) {
	f, err := os.CreateTemp("", "destwrite-deadlock")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Remove(f.Name()) }()
	if err := f.Truncate(4096); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	sendErr := errors.New("send failed")
	stream := &blockingRecvStream{
		req: &apiv1.WriteRequest{
			Blocks: []*apiv1.ChangedBlock{
				{RequestId: 1, Offset: 0, Length: 4, Data: []byte("data")},
			},
		},
		recvBlock: make(chan struct{}),
		sendErr:   sendErr,
	}
	defer close(stream.recvBlock)

	srv := &RBDDataServer{
		logger:     logr.Discard(),
		devicePath: f.Name(),
	}

	done := make(chan error, 1)
	go func() { done <- srv.Write(stream) }()

	select {
	case err := <-done:
		if !errors.Is(err, sendErr) {
			t.Fatalf("Write returned %v, want %v", err, sendErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Write deadlocked after writer error")
	}
}
