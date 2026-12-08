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
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/go-logr/logr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	apiv1 "github.com/RamenDR/ceph-volsync-plugin/internal/proto/api/v1"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/common"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/pipeline"
)

// syncHarness runs the production source and
// destination code paths against each other: raw mTLS
// TCP for the data plane and a loopback gRPC server
// for the Commit RPC.
type syncHarness struct {
	tb         testing.TB
	src, dst   string
	address    string
	server     *common.SyncServer
	tlsConfig  func() (*common.EphemeralCert, []byte)
	worker     *SourceWorker
	commitConn *grpc.ClientConn
}

// newSyncHarness starts the destination server for
// dst. The test is skipped when the direct TLS port is
// already in use on this host.
func newSyncHarness(tb testing.TB, src, dst string) *syncHarness {
	tb.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	tb.Cleanup(cancel)

	server := newSyncServer(ctx, logr.Discard(), dst)
	clientCert, err := common.GenerateEphemeralCert()
	if err != nil {
		tb.Fatal(err)
	}
	resp, err := server.ExchangeCerts(ctx, &apiv1.ExchangeCertsRequest{
		ClientCertPem: clientCert.CertPEM,
	})
	if errors.Is(err, syscall.EADDRINUSE) {
		tb.Skipf("direct TLS port unavailable: %v", err)
	}
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(server.StopDirectTLS)

	// The raw mTLS listener on the direct port serves
	// only the data plane, so Commit is served by a
	// loopback gRPC registration of the same SyncServer.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	apiv1.RegisterSyncServiceServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(lis) }()
	tb.Cleanup(grpcServer.Stop)
	commitConn, err := grpc.NewClient(
		lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = commitConn.Close() })

	return &syncHarness{
		tb:  tb,
		src: src,
		dst: dst,
		address: net.JoinHostPort(
			"127.0.0.1", strconv.Itoa(int(resp.DirectTlsPort)),
		),
		server: server,
		tlsConfig: func() (*common.EphemeralCert, []byte) {
			return clientCert, resp.ServerCertPem
		},
		worker:     NewSourceWorker(logr.Discard(), common.SourceConfig{}),
		commitConn: commitConn,
	}
}

// sync transfers extents of the source to the
// destination the way SourceWorker.Sync does once the
// diff is resolved.
func (h *syncHarness) sync(
	extents []diffBlock, size int64, isFullDiff bool,
) {
	h.tb.Helper()
	ctx := context.Background()

	clientCert, serverCertPEM := h.tlsConfig()
	tlsConfig, err := common.NewClientTLSConfig(clientCert, serverCertPEM)
	if err != nil {
		h.tb.Fatal(err)
	}

	device, err := openDevice(h.src, os.O_RDONLY, nil)
	if err != nil {
		h.tb.Fatal(err)
	}
	defer func() { _ = device.close() }()

	cfg := pipeline.Config{ReadWorkers: 16, DataSendWorkers: rawDataConns, MaxWindow: 256, DataBatchMaxBytes: dataBatchMaxBytes}
	cfg.SetDefaults()

	rawConns, err := dialRawDataConns(
		ctx, logr.Discard(), h.address, tlsConfig, cfg.DataSendWorkers,
	)
	if err != nil {
		h.tb.Fatal(err)
	}
	defer closeRawDataConns(rawConns)

	if err := h.worker.transferBlocks(
		ctx, cfg, h.commitConn, rawStreamFactory(rawConns),
		&mockDiffIterator{blocks: extents}, device,
		uint64(size), isFullDiff, //nolint:gosec // G115: test size
	); err != nil {
		h.tb.Fatal(err)
	}
}

// fillDevice writes data to the extents of path that
// gen selects and returns those extents. Unselected
// extents are zeroed.
func fillDevice(
	tb testing.TB, path string, size, extentSize int64,
	gen func(index int64, buf []byte) bool,
) []diffBlock {
	tb.Helper()

	d, err := openDevice(path, os.O_RDWR, nil)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = d.close() }()

	var extents []diffBlock
	buf := alignedBytes(extentSize, defaultDirectAlign)
	for off, i := int64(0), int64(0); off < size; off, i = off+extentSize, i+1 {
		n := min(extentSize, size-off)
		if !gen(i, buf[:n]) {
			clear(buf[:n])
		} else {
			extents = append(extents, diffBlock{Offset: off, Len: n})
		}
		if err := d.writeAt(buf[:n], off); err != nil {
			tb.Fatal(err)
		}
	}
	if err := d.sync(); err != nil {
		tb.Fatal(err)
	}
	return extents
}

// deviceSum returns the SHA-256 of the first size
// bytes of path.
func deviceSum(tb testing.TB, path string, size int64) [sha256.Size]byte {
	tb.Helper()

	d, err := openDevice(path, os.O_RDONLY, nil)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = d.close() }()

	const step = 4 << 20
	h := sha256.New()
	for off := int64(0); off < size; off += step {
		n := min(step, size-off)
		data, err := d.readAt(off, n)
		if err != nil {
			tb.Fatal(err)
		}
		if int64(len(data)) != n {
			tb.Fatalf("short read at %d: %d of %d bytes", off, len(data), n)
		}
		_, _ = h.Write(data)
	}
	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func newTestDevice(t *testing.T, name string, size int64) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	f, err := os.Create(path) //nolint:gosec // G304: test path
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestSync_FullThenIncremental syncs a sparse source
// to a destination holding stale data, then changes
// part of the source and syncs only the changed
// extents. The size is not a multiple of the block
// size so the last extent is unaligned.
func TestSync_FullThenIncremental(t *testing.T) {
	for _, direct := range []bool{false, true} {
		t.Run("directIO="+strconv.FormatBool(direct), func(t *testing.T) {
			defer func(prev bool) { directIO = prev }(directIO)
			directIO = direct
			testSyncFullThenIncremental(t)
		})
	}
}

func testSyncFullThenIncremental(t *testing.T) {
	const (
		extentSize = 1 << 20
		size       = 24*extentSize + 1000
	)
	src := newTestDevice(t, "src", size)
	dst := newTestDevice(t, "dst", size)

	rng := rand.NewChaCha8([32]byte{1})
	random := func(_ int64, buf []byte) bool {
		_, _ = rng.Read(buf)
		return true
	}

	// Every third extent of the source is a hole; the
	// destination starts out fully written.
	extents := fillDevice(t, src, size, extentSize,
		func(i int64, buf []byte) bool {
			return i%3 != 2 && random(i, buf)
		})
	fillDevice(t, dst, size, extentSize, random)

	h := newSyncHarness(t, src, dst)
	h.sync(extents, size, true)
	if deviceSum(t, dst, size) != deviceSum(t, src, size) {
		t.Fatal("destination differs from source after full sync")
	}

	// Rewrite a few extents, including the unaligned
	// tail, and turn one into zeros.
	d, err := openDevice(src, os.O_RDWR, nil)
	if err != nil {
		t.Fatal(err)
	}
	var changed []diffBlock
	for _, i := range []int64{0, 5, 6, 13, 24} {
		off := i * extentSize
		buf := make([]byte, min(extentSize, size-off))
		if i != 13 {
			_, _ = rng.Read(buf)
		}
		if err := d.writeAt(buf, off); err != nil {
			t.Fatal(err)
		}
		changed = append(changed, diffBlock{Offset: off, Len: int64(len(buf))})
	}
	if err := d.sync(); err != nil {
		t.Fatal(err)
	}
	if err := d.close(); err != nil {
		t.Fatal(err)
	}

	before := deviceSum(t, dst, size)
	h.sync(changed, size, false)
	after := deviceSum(t, dst, size)
	if after == before {
		t.Fatal("incremental sync did not change the destination")
	}
	if after != deviceSum(t, src, size) {
		t.Fatal("destination differs from source after incremental sync")
	}
}

// BenchmarkSync measures end-to-end throughput of an
// RBD sync between two block devices (or files) on
// this host:
//
//	RBD_BENCH_SRC=/dev/rbd0 RBD_BENCH_DST=/dev/rbd1 \
//	  go test -tags=ceph_preview -run '^$' -bench Sync \
//	  -benchtime 4x ./internal/worker/rbd/
//
// Both devices are overwritten. RBD_BENCH_SIZE_MB sets
// the amount of data (default 1024).
func BenchmarkSync(b *testing.B) {
	src, dst := os.Getenv("RBD_BENCH_SRC"), os.Getenv("RBD_BENCH_DST")
	if src == "" || dst == "" {
		b.Skip("RBD_BENCH_SRC and RBD_BENCH_DST are not set")
	}
	sizeMB := int64(1024)
	if v := os.Getenv("RBD_BENCH_SIZE_MB"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			b.Fatal(err)
		}
		sizeMB = n
	}
	const extentSize = 4 << 20 // default RBD object size
	size := sizeMB << 20

	rng := rand.NewChaCha8([32]byte{1})
	extents := fillDevice(b, src, size, extentSize,
		func(_ int64, buf []byte) bool {
			_, _ = rng.Read(buf)
			return true
		})
	want := deviceSum(b, src, size)
	stale := bytes.Repeat([]byte{0xA5}, extentSize)

	h := newSyncHarness(b, src, dst)
	b.SetBytes(size)
	for b.Loop() {
		b.StopTimer()
		fillDevice(b, dst, size, extentSize,
			func(_ int64, buf []byte) bool {
				copy(buf, stale)
				return true
			})
		b.StartTimer()

		h.sync(extents, size, true)

		b.StopTimer()
		if deviceSum(b, dst, size) != want {
			b.Fatal("destination differs from source")
		}
		b.StartTimer()
	}
}
