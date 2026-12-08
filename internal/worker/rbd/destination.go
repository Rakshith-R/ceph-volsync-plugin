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
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	apiv1 "github.com/RamenDR/ceph-volsync-plugin/internal/proto/api/v1"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/common"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/constant"
)

// destWriteWorkers is the number of goroutines
// writing blocks from the Write stream concurrently.
const destWriteWorkers = 2

// destWriteQueueDepth is the buffer size of the
// channel feeding the write workers.
const destWriteQueueDepth = 4

// DestinationWorker represents an RBD destination
// worker instance.
type DestinationWorker struct {
	common.BaseDestinationWorker
}

// NewDestinationWorker creates a new RBD destination
// worker.
func NewDestinationWorker(
	logger logr.Logger, config common.DestinationConfig,
) *DestinationWorker {
	return &DestinationWorker{
		BaseDestinationWorker: common.BaseDestinationWorker{
			Logger: logger.WithName(
				"rbd-destination-worker",
			),
			Config: config,
		},
	}
}

// Run starts the RBD destination worker.
func (w *DestinationWorker) Run(ctx context.Context) error {
	return w.BaseDestinationWorker.Run(
		ctx, newSyncServer(ctx, w.Logger, constant.DevicePath),
	)
}

// newSyncServer builds the SyncServer that writes to
// the block device at devicePath.
func newSyncServer(
	ctx context.Context, logger logr.Logger, devicePath string,
) *common.SyncServer {
	dataServer := &RBDDataServer{
		logger:     logger,
		devicePath: devicePath,
	}
	commitServer := &RBDCommitServer{
		logger:     logger,
		devicePath: devicePath,
	}
	syncServer := common.NewSyncServer(dataServer, dataServer, commitServer)
	certHandler := &common.CertExchangeHandler{
		ServerCtx:      ctx,
		SyncServer:     syncServer,
		RawConnHandler: dataServer.HandleRawConn,
		// The source opens one connection per data
		// stream; keep the per-connection buffers small.
		ServerOptions: []grpc.ServerOption{
			grpc.WriteBufferSize(dataConnBufferSize),
			grpc.ReadBufferSize(dataConnBufferSize),
			grpc.InitialWindowSize(dataConnWindowSize),
			grpc.InitialConnWindowSize(dataConnConnWindowSize),
		},
	}
	syncServer.SetCertHandler(certHandler)
	return syncServer
}

// RBDDataServer implements WriteHandler and
// DeleteHandler for block devices.
type RBDDataServer struct {
	logger     logr.Logger
	devicePath string
	// ioMu is shared by the device handles of all Write
	// streams; see device.mu.
	ioMu sync.RWMutex
}

// Write handles a bidi-streaming RPC for writing to
// a block device. The block device is opened lazily on
// the first WriteRequest and kept open across all
// writes. After each batch, acknowledged request IDs
// are sent back to the source.
func (s *RBDDataServer) Write(
	stream grpc.BidiStreamingServer[
		apiv1.WriteRequest, apiv1.WriteResponse,
	],
) (err error) {
	var file *device

	defer func() {
		if file != nil {
			if cerr := file.close(); cerr != nil && err == nil {
				err = fmt.Errorf(
					"failed to close block device "+
						"%s: %w",
					s.devicePath, cerr,
				)
			}
		}
	}()

	// RBDCommitServer.Commit syncs the block device
	// once after all streams complete, so writes here
	// only need to reach the page cache.
	req, err := stream.Recv()
	if err == io.EOF {
		return nil
	}
	if err != nil {
		return err
	}

	file, err = openDevice(
		s.devicePath, os.O_RDWR, &s.ioMu,
	)
	if err != nil {
		return fmt.Errorf(
			"failed to open block "+
				"device %s: %w",
			s.devicePath, err,
		)
	}
	s.logger.V(1).Info(
		"Opened block device",
		"directIO", file.isDirect(),
	)

	streamStart := time.Now()
	var recvNs, writeNs, totalBytes, batches atomic.Int64

	// done is closed when Write returns; it lets the detached
	// receiver goroutine exit instead of blocking forever on
	// a Send to recvCh nobody reads anymore. A receiver blocked
	// inside stream.Recv itself is left to unblock on its own;
	// it does not participate in g.Wait().
	done := make(chan struct{})
	defer close(done)

	g, gctx := errgroup.WithContext(stream.Context())
	writeCh := make(chan *apiv1.WriteRequest, destWriteQueueDepth)
	var sendMu sync.Mutex

	for range destWriteWorkers {
		g.Go(func() error {
			for req := range writeCh {
				writeStart := time.Now()
				if err := s.writeBlocks(
					file, req,
				); err != nil {
					return err
				}
				writeNs.Add(
					time.Since(writeStart).Nanoseconds(),
				)
				var payload int64
				for _, b := range req.Blocks {
					payload += int64(len(b.Data))
				}
				totalBytes.Add(payload)
				batches.Add(1)

				ackIDs := collectRequestIDs(req.Blocks)
				if len(ackIDs) > 0 {
					sendMu.Lock()
					sendErr := stream.Send(
						&apiv1.WriteResponse{
							AcknowledgedIds: ackIDs,
						},
					)
					sendMu.Unlock()
					if sendErr != nil {
						return sendErr
					}
				}
			}
			return nil
		})
	}

	recvCh := make(chan recvResult, 1)
	go recvRequests(stream, recvCh, done, &recvNs)

	recvErr := forwardRequests(gctx, writeCh, recvCh, req)
	close(writeCh)

	writeErr := g.Wait()
	if writeErr != nil {
		return writeErr
	}
	if recvErr != nil {
		return recvErr
	}
	s.logger.Info(
		"Write stream completed",
		"wallMs", time.Since(streamStart).Milliseconds(),
		"recvMs", recvNs.Load()/1e6,
		"writeMs", writeNs.Load()/1e6,
		"bytes", totalBytes.Load(),
		"batches", batches.Load(),
	)
	return nil
}

// recvResult carries the outcome of one stream.Recv call.
type recvResult struct {
	req *apiv1.WriteRequest
	err error
}

// recvRequests is the detached receive loop. It sends each
// Recv result on recvCh and exits when Recv returns an error
// (including io.EOF) or when done is closed while it is
// trying to deliver a result.
func recvRequests(
	stream grpc.BidiStreamingServer[
		apiv1.WriteRequest, apiv1.WriteResponse,
	],
	recvCh chan<- recvResult,
	done <-chan struct{},
	recvNs *atomic.Int64,
) {
	for {
		recvStart := time.Now()
		req, err := stream.Recv()
		recvNs.Add(time.Since(recvStart).Nanoseconds())
		res := recvResult{req: req, err: err}
		select {
		case recvCh <- res:
			if err != nil {
				return
			}
		case <-done:
			return
		}
	}
}

// forwardRequests sends first and then every successfully
// received request to writeCh. It stops when the stream
// reaches EOF (nil error), when a receive fails (the receive
// error), or when the writer context is cancelled (nil; the
// writer error is collected via errgroup.Wait). It does not
// wait for the detached receiver.
func forwardRequests(
	gctx context.Context,
	writeCh chan<- *apiv1.WriteRequest,
	recvCh <-chan recvResult,
	first *apiv1.WriteRequest,
) error {
	select {
	case writeCh <- first:
	case <-gctx.Done():
		return nil
	}
	for {
		select {
		case res := <-recvCh:
			if res.err == io.EOF {
				return nil
			}
			if res.err != nil {
				return res.err
			}
			select {
			case writeCh <- res.req:
			case <-gctx.Done():
				return nil
			}
		case <-gctx.Done():
			return nil
		}
	}
}

// collectRequestIDs extracts request IDs from a
// slice of ChangedBlocks. All IDs are included
// (reqID 0 is valid — it's the first block).
func collectRequestIDs(
	blocks []*apiv1.ChangedBlock,
) []uint64 {
	ids := make([]uint64, 0, len(blocks))
	for _, b := range blocks {
		ids = append(ids, b.RequestId)
	}
	return ids
}

// RBDCommitServer implements CommitHandler
// for block devices. Commit syncs the block device.
type RBDCommitServer struct {
	logger     logr.Logger
	devicePath string
}

// Commit handles a bidi-streaming RPC for committing
// block device writes. Each CommitRequest triggers an
// fsync on the block device.
func (s *RBDCommitServer) Commit(
	stream grpc.BidiStreamingServer[
		apiv1.CommitRequest, apiv1.CommitResponse,
	],
) error {
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		file, err := os.OpenFile(
			s.devicePath, os.O_RDWR, 0,
		)
		if err != nil {
			return fmt.Errorf(
				"failed to open block device "+
					"%s for commit: %w",
				s.devicePath, err,
			)
		}

		paths := make(
			[]string, 0, len(req.Entries),
		)
		for _, entry := range req.Entries {
			if err := file.Sync(); err != nil {
				_ = file.Close()
				return fmt.Errorf(
					"failed to sync block device "+
						"%s: %w",
					s.devicePath, err,
				)
			}
			paths = append(paths, entry.Path)
		}

		if err := file.Close(); err != nil {
			return fmt.Errorf(
				"failed to close block device "+
					"%s: %w",
				s.devicePath, err,
			)
		}

		if err := stream.Send(
			&apiv1.CommitResponse{
				Paths: paths,
			},
		); err != nil {
			return err
		}
	}
}

// writeBlocks writes a batch of changed blocks to
// the block device.
func (s *RBDDataServer) writeBlocks(
	file *device, req *apiv1.WriteRequest,
) error {
	for i, block := range req.Blocks {
		if block.IsZero {
			if err := file.zeroRange(int64(block.Offset), int64(block.Length)); err != nil { //nolint:gosec // G115: value within safe range
				s.logger.Error(
					err, "Failed to zero range",
					"offset", block.Offset,
					"length", block.Length,
					"block_index", i,
				)
				return fmt.Errorf(
					"zero range at offset %d: %w",
					block.Offset, err,
				)
			}
			s.logger.V(1).Info(
				"Zeroed block",
				"offset", block.Offset,
				"length", block.Length,
			)
		} else {
			if err := file.writeAt(
				block.Data, int64(block.Offset), //nolint:gosec // G115: value within safe range
			); err != nil {
				s.logger.Error(
					err, "Failed to write data",
					"offset", block.Offset,
					"length", len(block.Data),
					"block_index", i,
				)
				return fmt.Errorf(
					"failed to write data at "+
						"offset %d: %w",
					block.Offset, err,
				)
			}
			s.logger.V(1).Info(
				"Wrote data block",
				"offset", block.Offset,
				"length", len(block.Data),
			)
		}
	}

	return nil
}

// Delete is a no-op for block devices.
func (s *RBDDataServer) Delete(
	stream grpc.BidiStreamingServer[apiv1.DeleteRequest, apiv1.DeleteResponse],
) error {
	for {
		if _, err := stream.Recv(); err != nil {
			return nil
		}
		if err := stream.Send(&apiv1.DeleteResponse{}); err != nil {
			return err
		}
	}
}
