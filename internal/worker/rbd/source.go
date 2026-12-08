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
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"runtime"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"

	"github.com/RamenDR/ceph-volsync-plugin/internal/ceph/config"
	"github.com/RamenDR/ceph-volsync-plugin/internal/ceph/connection"
	cephrbd "github.com/RamenDR/ceph-volsync-plugin/internal/ceph/rbd"
	"github.com/RamenDR/ceph-volsync-plugin/internal/ceph/volid"
	apiv1 "github.com/RamenDR/ceph-volsync-plugin/internal/proto/api/v1"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/common"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/constant"
	"github.com/RamenDR/ceph-volsync-plugin/internal/worker/pipeline"
)

// dataConnBufferSize is the gRPC transport read and
// write buffer size of each direct TLS data connection.
// Throughput does not improve with larger buffers, and
// every connection holds its own pair.
const dataConnBufferSize = 1024 * 1024

// dataConnWindowSize is the per-stream flow-control
// window of each direct TLS data connection.
const dataConnWindowSize = 32 * 1024 * 1024

// dataConnConnWindowSize is the per-connection
// flow-control window of each direct TLS data connection.
const dataConnConnWindowSize = 64 * 1024 * 1024

// defaultDataConnCount is the number of direct TLS
// data connections opened to the destination. It is
// decoupled from DataSendWorkers: 8 CUBIC flows over a
// single IPsec SA contend and lose cwnd; 2 TCP
// connections with 8 multiplexed streams match
// single/dual-flow throughput while preserving
// multi-core TLS parallelism.
const defaultDataConnCount = 2

// dataBatchMaxBytes is the flush threshold for
// WriteRequest batches. With 4 MiB RBD objects and a
// >= check in StageSendData, 8 MiB flushes 1x 4 MiB
// chunk per WriteRequest, minimizing tail finish
// spread across streams and per-message heap allocations.
const dataBatchMaxBytes = 8 * 1024 * 1024

// SourceWorker represents an RBD source worker
// instance.
type SourceWorker struct {
	common.BaseSourceWorker
}

// NewSourceWorker creates a new RBD source worker.
func NewSourceWorker(
	logger logr.Logger, cfg common.SourceConfig,
) *SourceWorker {
	return &SourceWorker{
		BaseSourceWorker: common.BaseSourceWorker{
			Logger: logger.WithName("rbd-source-worker"),
			Config: cfg,
		},
	}
}

// sourceContext holds resolved state needed for the
// sync operation.
type sourceContext struct {
	mons            string
	radosNS         string
	volumeID        *volid.CSIIdentifier
	parentPoolID    int64
	parentNS        string
	parentImageName string
	parentPoolName  string
	fromSnapID      uint64
	targetSnapID    uint64
}

// Run starts the RBD source worker.
func (w *SourceWorker) Run(ctx context.Context) error {
	return w.BaseSourceWorker.Run(ctx, w)
}

// Sync performs the RBD source sync operation.
//
//nolint:funlen // sequential orchestration steps
func (w *SourceWorker) Sync(
	ctx context.Context, conn *grpc.ClientConn,
) (err error) {
	w.Logger.Info("Starting RBD source sync")

	sc, cc, err := w.resolveSourceConfig()
	if err != nil {
		return err
	}

	if err := w.resolveParentImage(cc, sc); err != nil {
		cc.Destroy()
		return err
	}

	parentSpec := cephrbd.RBDImageSpec(
		sc.parentPoolName, sc.parentNS,
		sc.parentImageName,
	)
	parentImage, err := cephrbd.NewImage(cc, parentSpec)
	if err != nil {
		cc.Destroy()
		return fmt.Errorf(
			"failed to open parent image %s: %w",
			parentSpec, err,
		)
	}

	volSize, err := parentImage.GetSize()
	if err != nil {
		_ = parentImage.Close()
		cc.Destroy()
		return fmt.Errorf(
			"failed to get volume size: %w", err,
		)
	}
	_ = parentImage.Close()
	cc.Destroy()

	iter, err := cephrbd.NewRBDBlockDiffIterator(
		sc.mons,
		sc.parentPoolID, sc.parentNS,
		sc.parentImageName,
		sc.fromSnapID, sc.targetSnapID, volSize,
	)
	if err != nil {
		return fmt.Errorf(
			"failed to create block diff iterator: %w",
			err,
		)
	}
	defer func() { _ = iter.Close() }()

	device, err := openDevice(constant.DevicePath, os.O_RDONLY, nil)
	if err != nil {
		return fmt.Errorf(
			"failed to open %s: %w",
			constant.DevicePath, err,
		)
	}
	defer func() { _ = device.close() }()
	w.Logger.Info(
		"Opened source device",
		"directIO", device.isDirect(),
	)

	// Exchange certs over stunnel
	syncClient := apiv1.NewSyncServiceClient(conn)
	clientCert, err := common.GenerateEphemeralCert()
	if err != nil {
		return fmt.Errorf("generate client cert: %w", err)
	}
	resp, err := syncClient.ExchangeCerts(ctx, &apiv1.ExchangeCertsRequest{
		ClientCertPem: clientCert.CertPEM,
	})
	if err != nil {
		return fmt.Errorf("exchange certs: %w", err)
	}
	tlsConfig, err := common.NewClientTLSConfig(clientCert, resp.ServerCertPem)
	if err != nil {
		return fmt.Errorf("build TLS config: %w", err)
	}
	destAddr := os.Getenv(constant.EnvDestinationAddress)
	directAddr := net.JoinHostPort(destAddr, strconv.Itoa(int(resp.DirectTlsPort)))

	cfg := pipeline.Config{ReadWorkers: 16, MaxWindow: 256, DataBatchMaxBytes: dataBatchMaxBytes}
	cfg.SetDefaults()

	dataConns, err := dialDataConns(
		ctx, w.Logger, directAddr, tlsConfig, defaultDataConnCount,
	)
	if err != nil {
		return fmt.Errorf("direct TLS connect: %w", err)
	}
	defer closeDataConns(dataConns)

	if err := w.transferBlocks(
		ctx, cfg, dataConns,
		&rbdDiffIterWrapper{iter: iter}, device,
		volSize, sc.fromSnapID == 0,
	); err != nil {
		return err
	}

	return w.closeAndSignalDone(ctx, dataConns[0])
}

// dialDataConns opens n direct TLS connections to the
// destination and pre-warms them in parallel. A gRPC
// connection multiplexes all of its
// streams over one TCP connection, which a single
// goroutine encrypts and writes; the data streams are
// therefore spread over several connections so they
// are neither limited to one CPU core nor to the
// throughput of one TCP flow.
func dialDataConns(
	ctx context.Context, logger logr.Logger,
	address string, tlsConfig *tls.Config, n int,
) ([]*grpc.ClientConn, error) {
	conns := make([]*grpc.ClientConn, 0, n)
	for range n {
		conn, err := common.ConnectDirectTLS(
			ctx, logger, address, tlsConfig,
			grpc.WithWriteBufferSize(dataConnBufferSize),
			grpc.WithReadBufferSize(dataConnBufferSize),
			grpc.WithInitialWindowSize(dataConnWindowSize),
			grpc.WithInitialConnWindowSize(dataConnConnWindowSize),
		)
		if err != nil {
			closeDataConns(conns)
			return nil, err
		}
		conns = append(conns, conn)
	}
	// Pre-warm the connections in parallel so the
	// first Write stream does not pay the TCP and TLS
	// handshake. Do not fail if a connection is not
	// Ready within the timeout: gRPC connects lazily
	// and a valid connection may become usable later.
	prewarmCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var g errgroup.Group
	for _, conn := range conns {
		conn.Connect()
		g.Go(func() error {
			for {
				state := conn.GetState()
				if state == connectivity.Ready || state == connectivity.Shutdown {
					return nil
				}
				if !conn.WaitForStateChange(prewarmCtx, state) {
					return nil
				}
			}
		})
	}
	_ = g.Wait()
	return conns, nil
}

func closeDataConns(conns []*grpc.ClientConn) {
	for _, conn := range conns {
		_ = conn.Close()
	}
}

// dataStreamFactory returns a StreamFactory that opens
// Write streams on conns in round-robin order.
func dataStreamFactory(
	conns []*grpc.ClientConn,
) pipeline.StreamFactory {
	var next atomic.Uint64
	return func(
		ctx context.Context,
	) (grpc.BidiStreamingClient[
		apiv1.WriteRequest, apiv1.WriteResponse,
	], error) {
		i := (next.Add(1) - 1) % uint64(len(conns))
		return apiv1.NewSyncServiceClient(conns[i]).Write(ctx)
	}
}

// transferBlocks runs the pipeline for the blocks
// reported by iter, waits for the destination to
// acknowledge all of them and commits the device.
func (w *SourceWorker) transferBlocks(
	ctx context.Context,
	cfg pipeline.Config,
	dataConns []*grpc.ClientConn,
	iter diffIterator,
	device *device,
	volSize uint64,
	isFullDiff bool,
) error {
	win := pipeline.NewWindowSemaphore(cfg.MaxWindow)
	adapter := &rbdIterAdapter{
		iter:       iter,
		totalSize:  int64(volSize), //nolint:gosec // G115: volume size within range
		chunkSize:  cfg.ChunkSize,
		isFullDiff: isFullDiff,
	}

	p := pipeline.New(cfg)
	reader := &deviceDataReader{device: device}
	if err := p.Run(
		ctx, adapter, reader, dataStreamFactory(dataConns), win,
	); err != nil {
		return err
	}

	w.Logger.Info("Pipeline completed",
		"blocksProcessed", adapter.reqID,
		"stats", p.Stats.Summary(),
	)

	// Wait for all acks before committing
	lastReqID := adapter.reqID
	if lastReqID == 0 {
		w.Logger.Info(
			"No changed blocks in diff," +
				" skipping commit",
		)
		return nil
	}
	lastReqID--
	for !win.IsReleased(lastReqID) {
		runtime.Gosched()
		time.Sleep(100 * time.Microsecond)
		if ctx.Err() != nil {
			return fmt.Errorf(
				"waiting for acks: %w",
				ctx.Err(),
			)
		}
	}

	// Send commit for the device
	commitStart := time.Now()
	commitStream, err := apiv1.NewSyncServiceClient(
		dataConns[0],
	).Commit(ctx)
	if err != nil {
		return fmt.Errorf("open commit stream: %w", err)
	}
	if err := commitStream.Send(&apiv1.CommitRequest{
		Entries: []*apiv1.CommitEntry{{
			Path:      constant.DevicePath,
			TotalSize: volSize,
		}},
	}); err != nil {
		return fmt.Errorf("send commit: %w", err)
	}
	if _, err := commitStream.Recv(); err != nil {
		return fmt.Errorf("recv commit ack: %w", err)
	}
	w.Logger.Info(
		"Commit completed",
		"commitMs", time.Since(commitStart).Milliseconds(),
	)
	_ = commitStream.CloseSend()

	return nil
}

// resolveSourceConfig reads environment variables,
// credentials, and Ceph cluster configuration to
// populate a sourceContext. Returns the sourceContext
// and an active ClusterConnection that the caller must
// destroy.
func (w *SourceWorker) resolveSourceConfig() (
	*sourceContext, *connection.ClusterConnection, error,
) {
	volumeHandle := os.Getenv("VOLUME_HANDLE")

	volumeID := &volid.CSIIdentifier{}
	if err := volumeID.DecomposeCSIID(
		volumeHandle,
	); err != nil {
		return nil, nil, fmt.Errorf(
			"failed to decompose VOLUME_HANDLE: %w",
			err,
		)
	}

	mons, err := config.Mons(
		config.CsiConfigFile, volumeID.ClusterID,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"failed to get mons: %w", err,
		)
	}

	radosNS, err := config.GetRBDRadosNamespace(
		config.CsiConfigFile, volumeID.ClusterID,
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"failed to get RBD rados namespace: %w",
			err,
		)
	}

	cc, err := cephrbd.NewClusterConnection(mons)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"failed to connect to cluster: %w", err,
		)
	}

	sc := &sourceContext{
		mons:     mons,
		radosNS:  radosNS,
		volumeID: volumeID,
	}

	return sc, cc, nil
}

// resolveParentImage determines the parent image, pool,
// namespace, and snapshot IDs based on snapshot handles.
func (w *SourceWorker) resolveParentImage(
	cc *connection.ClusterConnection, sc *sourceContext,
) error {
	baseSnapshotHandle := os.Getenv(
		"BASE_SNAPSHOT_HANDLE",
	)
	targetSnapshotHandle := os.Getenv(
		"TARGET_SNAPSHOT_HANDLE",
	)

	if baseSnapshotHandle == "" &&
		targetSnapshotHandle == "" {
		return w.resolveFullDiffFromVolume(cc, sc)
	}

	return w.resolveSnapshotDiff(
		cc, sc, baseSnapshotHandle,
		targetSnapshotHandle,
	)
}

// resolveFullDiffFromVolume sets up sourceContext for a
// full diff (no snapshots) from the volume image.
func (w *SourceWorker) resolveFullDiffFromVolume(
	cc *connection.ClusterConnection, sc *sourceContext,
) error {
	sc.parentPoolID = sc.volumeID.LocationID
	sc.parentNS = sc.radosNS
	sc.parentImageName = "csi-vol-" +
		sc.volumeID.ObjectUUID

	poolName, err := cephrbd.PoolNameByID(
		cc, sc.volumeID.LocationID,
	)
	if err != nil {
		return fmt.Errorf(
			"failed to resolve volume pool: %w", err,
		)
	}
	sc.parentPoolName = poolName

	w.Logger.Info(
		"Using full diff (no snapshots)",
		"image", sc.parentImageName,
	)

	return nil
}

// resolveSnapshotDiff resolves parent image info from
// target and optional base snapshot handles.
//
//nolint:cyclop // snapshot resolution with incremental diff
func (w *SourceWorker) resolveSnapshotDiff(
	cc *connection.ClusterConnection, sc *sourceContext,
	baseSnapshotHandle, targetSnapshotHandle string,
) error {
	targetSnapCSI := &volid.CSIIdentifier{}
	if err := targetSnapCSI.DecomposeCSIID(
		targetSnapshotHandle,
	); err != nil {
		return fmt.Errorf(
			"failed to decompose "+
				"TARGET_SNAPSHOT_HANDLE: %w",
			err,
		)
	}

	var baseSnapCSI *volid.CSIIdentifier
	if baseSnapshotHandle != "" {
		baseSnapCSI = &volid.CSIIdentifier{}
		if err := baseSnapCSI.DecomposeCSIID(
			baseSnapshotHandle,
		); err != nil {
			return fmt.Errorf(
				"failed to decompose "+
					"BASE_SNAPSHOT_HANDLE: %w",
				err,
			)
		}
	}

	targetSnapName := "csi-snap-" +
		targetSnapCSI.ObjectUUID

	targetPoolName, err := cephrbd.PoolNameByID(
		cc, targetSnapCSI.LocationID,
	)
	if err != nil {
		return fmt.Errorf(
			"failed to resolve target pool: %w",
			err,
		)
	}

	targetImageName := "csi-snap-" +
		targetSnapCSI.ObjectUUID
	targetSpec := cephrbd.RBDImageSpec(
		targetPoolName, sc.radosNS, targetImageName,
	)
	targetImage, err := cephrbd.NewImage(
		cc, targetSpec,
	)
	if err != nil {
		return fmt.Errorf(
			"failed to open target image %s: %w",
			targetSpec, err,
		)
	}

	parentInfo, err := targetImage.GetParent()
	_ = targetImage.Close()
	if err != nil {
		return fmt.Errorf(
			"failed to get parent from "+
				"target snap: %w",
			err,
		)
	}
	if parentInfo == nil {
		return fmt.Errorf(
			"target snapshot has no parent",
		)
	}

	sc.parentPoolName = parentInfo.Image.PoolName
	sc.parentNS = parentInfo.Image.PoolNamespace
	sc.parentImageName = parentInfo.Image.ImageName
	sc.parentPoolID = int64(parentInfo.Image.PoolID) //nolint:gosec // G115: pool ID within safe range
	sc.targetSnapID = parentInfo.Snap.ID

	if baseSnapCSI != nil {
		baseSnapName := "csi-snap-" +
			baseSnapCSI.ObjectUUID

		baseSpec := cephrbd.RBDImageSpec(
			sc.parentPoolName, sc.parentNS,
			baseSnapName,
		)
		baseImage, err := cephrbd.NewImage(
			cc, baseSpec,
		)
		if err != nil {
			return fmt.Errorf(
				"failed to open base "+
					"image %s: %w",
				baseSpec, err,
			)
		}

		bParentInfo, err := baseImage.GetParent()
		if err != nil {
			_ = baseImage.Close()
			return fmt.Errorf(
				"failed to get parent from "+
					"base snap: %w",
				err,
			)
		}

		if bParentInfo == nil {
			_ = baseImage.Close()
			return fmt.Errorf(
				"base snapshot has no parent",
			)
		}
		sc.fromSnapID = bParentInfo.Snap.ID
		_ = baseImage.Close()

		w.Logger.Info(
			"Using incremental diff",
			"baseSnap", baseSnapName,
			"targetSnap", targetSnapName,
			"fromSnapID", sc.fromSnapID,
			"targetSnapID", sc.targetSnapID,
		)
	} else {
		w.Logger.Info(
			"Using full diff (no base snapshot)",
			"targetSnap", targetSnapName,
		)
	}

	return nil
}

// diffBlock represents a single changed extent from the RBD diff.
type diffBlock struct {
	Offset int64
	Len    int64
}

// diffIterator abstracts the RBD block diff iterator for testability.
type diffIterator interface {
	Next() (*diffBlock, bool)
	Close() error
}

// rbdDiffIterWrapper wraps cephrbd.RBDBlockDiffIterator to implement diffIterator.
type rbdDiffIterWrapper struct {
	iter *cephrbd.RBDBlockDiffIterator
}

func (w *rbdDiffIterWrapper) Next() (*diffBlock, bool) {
	cb, ok := w.iter.Next()
	if !ok {
		return nil, false
	}
	return &diffBlock{Offset: cb.Offset, Len: cb.Len}, true
}

func (w *rbdDiffIterWrapper) Close() error {
	return w.iter.Close()
}

// rbdIterAdapter adapts diffIterator to pipeline.BlockIterator.
// Large extents from the RBD diff are split into chunkSize-sized pieces
// to stay within the gRPC message size limit. For full diffs, zero blocks
// are emitted for gaps between allocated extents.
type rbdIterAdapter struct {
	iter       diffIterator
	reqID      uint64
	totalSize  int64
	chunkSize  int64
	isFullDiff bool
	currentPos int64
	// remainder tracks a partially consumed extent.
	remOffset int64
	remLen    int64
	remIsZero bool
	hasRem    bool
	// pending holds the next data extent when a gap must be emitted first.
	pendingOffset int64
	pendingLen    int64
	hasPending    bool
	iterDone      bool
}

func (a *rbdIterAdapter) Next() (*pipeline.ChangeBlock, bool) {
	if a.hasRem {
		return a.emitFromRemainder(), true
	}
	if !a.loadNext() {
		return nil, false
	}
	return a.emitFromRemainder(), true
}

func (a *rbdIterAdapter) loadNext() bool {
	if a.hasPending {
		a.remOffset = a.pendingOffset
		a.remLen = a.pendingLen
		a.remIsZero = false
		a.hasRem = true
		a.hasPending = false
		return true
	}

	for {
		if a.iterDone {
			return false
		}

		cb, ok := a.iter.Next()
		if !ok {
			a.iterDone = true
			if a.isFullDiff && a.currentPos < a.totalSize {
				a.remOffset = a.currentPos
				a.remLen = a.totalSize - a.currentPos
				a.remIsZero = true
				a.hasRem = true
				return true
			}
			return false
		}

		if a.isFullDiff && cb.Offset > a.currentPos {
			a.pendingOffset = cb.Offset
			a.pendingLen = cb.Len
			a.hasPending = true
			a.remOffset = a.currentPos
			a.remLen = cb.Offset - a.currentPos
			a.remIsZero = true
			a.hasRem = true
			return true
		}

		// Clamp offset to currentPos to prevent backward
		// movement from overlapping extents.
		offset := cb.Offset
		length := cb.Len
		if offset < a.currentPos {
			overlap := a.currentPos - offset
			if overlap >= length {
				continue
			}
			offset += overlap
			length -= overlap
		}

		a.remOffset = offset
		a.remLen = length
		a.remIsZero = false
		a.hasRem = true
		return true
	}
}

func (a *rbdIterAdapter) emitFromRemainder() *pipeline.ChangeBlock {
	emitLen := a.remLen
	if a.chunkSize > 0 && emitLen > a.chunkSize {
		emitLen = a.chunkSize
	}

	offset := a.remOffset
	block := &pipeline.ChangeBlock{
		FilePath:  constant.DevicePath,
		Offset:    offset,
		Len:       emitLen,
		ReqID:     a.reqID,
		TotalSize: a.totalSize,
		IsZero:    a.remIsZero,
	}
	a.reqID++
	a.remOffset += emitLen
	a.remLen -= emitLen
	if a.remLen <= 0 {
		a.hasRem = false
	}
	a.currentPos = offset + emitLen
	return block
}

func (a *rbdIterAdapter) Close() error {
	return a.iter.Close()
}

// deviceDataReader adapts device to pipeline.DataReader.
type deviceDataReader struct {
	device *device
}

func (r *deviceDataReader) ReadAt(
	_ string, offset, length int64,
) ([]byte, error) {
	return r.device.readAt(offset, length)
}

func (r *deviceDataReader) CloseFile(_ string) error {
	return nil
}

// closeAndSignalDone signals done to the destination.
// Streams are closed inside individual dataSendWorkers.
func (w *SourceWorker) closeAndSignalDone(
	ctx context.Context,
	conn *grpc.ClientConn,
) error {
	w.Logger.Info("Block diff sync completed")

	return common.SignalDone(ctx, w.Logger, conn)
}
