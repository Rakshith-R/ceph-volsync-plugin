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

package common

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	apiv1 "github.com/RamenDR/ceph-volsync-plugin/internal/proto/api/v1"
	versionv1 "github.com/RamenDR/ceph-volsync-plugin/internal/proto/version/v1"
)

// DirectTLSPort is the default port for the direct
// TLS gRPC listener.
const DirectTLSPort = "8081"

// rawHandshakeTimeout bounds the TLS handshake for
// accepted raw connections so slow or stalled clients
// cannot hold a handler goroutine forever.
const rawHandshakeTimeout = 10 * time.Second

// maxRawTLSConns caps the number of concurrent raw
// TLS connections handled by StartRawTLSListener.
const maxRawTLSConns = 32

// DirectTLSListener manages a TLS-secured gRPC server
// for direct (non-stunnel) connections.
type DirectTLSListener struct {
	server   *grpc.Server
	listener net.Listener
	port     int
}

// StartDirectTLSListener creates a TLS gRPC server on
// DirectTLSPort, registers SyncService and VersionService,
// and starts serving in a background goroutine.
// Additional server options are applied after the
// defaults and so override them.
func StartDirectTLSListener(
	_ context.Context,
	tlsConfig *tls.Config,
	syncServer *SyncServer,
	opts ...grpc.ServerOption,
) (*DirectTLSListener, error) {
	serverOpts := make([]grpc.ServerOption, 0, 4+len(opts))
	serverOpts = append(serverOpts,
		grpc.Creds(credentials.NewTLS(tlsConfig)),
		grpc.MaxRecvMsgSize(MaxGRPCMessageSize),
		grpc.WriteBufferSize(16*1024*1024),
		grpc.ReadBufferSize(16*1024*1024),
	)
	serverOpts = append(serverOpts, opts...)
	grpcServer := grpc.NewServer(serverOpts...)

	versionServer := &VersionServer{Version: "v1.0.0"}
	versionv1.RegisterVersionServiceServer(grpcServer, versionServer)
	apiv1.RegisterSyncServiceServer(grpcServer, syncServer)

	lis, err := net.Listen("tcp", ":"+DirectTLSPort)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on port %s: %w", DirectTLSPort, err)
	}

	port, err := parsePort(lis.Addr())
	if err != nil {
		_ = lis.Close()
		return nil, err
	}

	go grpcServer.Serve(lis) //nolint:errcheck // server errors surfaced via Stop

	return &DirectTLSListener{
		server:   grpcServer,
		listener: lis,
		port:     port,
	}, nil
}

// Port returns the listening port number.
func (d *DirectTLSListener) Port() int {
	return d.port
}

// Stop gracefully stops the direct TLS gRPC server.
func (d *DirectTLSListener) Stop() {
	d.server.GracefulStop()
}

// directStopper is the common behavior of the direct
// listener implementations: they report their port and
// can be stopped.
type directStopper interface {
	Port() int
	Stop()
}

// RawTLSListener manages a raw TLS listener that hands
// accepted connections to a handler without any gRPC
// framing. It speaks the same mTLS with SHA-256
// fingerprint pinning as DirectTLSListener.
type RawTLSListener struct {
	listener net.Listener
	port     int
	srvCtx   context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

// StartRawTLSListener creates a raw TLS listener on
// DirectTLSPort and accepts connections in a background
// goroutine. Each accepted connection is served by its
// own goroutine running handler.
func StartRawTLSListener(
	ctx context.Context,
	tlsConfig *tls.Config,
	handler func(ctx context.Context, conn net.Conn),
) (*RawTLSListener, error) {
	tcpLis, err := net.Listen("tcp", ":"+DirectTLSPort)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on port %s: %w", DirectTLSPort, err)
	}

	port, err := parsePort(tcpLis.Addr())
	if err != nil {
		_ = tcpLis.Close()
		return nil, err
	}

	tlsLis := tls.NewListener(tcpLis, tlsConfig)
	srvCtx, cancel := context.WithCancel(ctx)
	// handshakeSem bounds concurrent in-flight TLS
	// handshakes; authSem bounds authenticated
	// connections being handled.
	handshakeSem := make(chan struct{}, maxRawTLSConns)
	authSem := make(chan struct{}, maxRawTLSConns)

	l := &RawTLSListener{
		listener: tlsLis,
		port:     port,
		srvCtx:   srvCtx,
		cancel:   cancel,
	}

	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		for {
			conn, err := tlsLis.Accept()
			if err != nil {
				if srvCtx.Err() != nil {
					return
				}
				// Transient accept error; avoid a
				// busy loop.
				time.Sleep(10 * time.Millisecond)
				continue
			}
			select {
			case handshakeSem <- struct{}{}:
			default:
				// At capacity; drop the connection
				// rather than queue unbounded goroutines.
				_ = conn.Close()
				continue
			}
			l.wg.Add(1)
			go func() {
				defer l.wg.Done()
				defer func() { _ = conn.Close() }()
				if tlsConn, ok := conn.(*tls.Conn); ok {
					_ = conn.SetDeadline(time.Now().Add(rawHandshakeTimeout))
					err := tlsConn.HandshakeContext(srvCtx)
					_ = conn.SetDeadline(time.Time{})
					<-handshakeSem
					if err != nil {
						return
					}
				} else {
					<-handshakeSem
				}
				select {
				case authSem <- struct{}{}:
				default:
					// At capacity; drop the connection
					// rather than queue unbounded handlers.
					return
				}
				defer func() { <-authSem }()
				handler(srvCtx, conn)
			}()
		}
	}()

	return l, nil
}

// Port returns the listening port number.
func (l *RawTLSListener) Port() int {
	return l.port
}

// Stop cancels the listener context, closes the TLS
// listener and waits for in-flight connections to finish.
func (l *RawTLSListener) Stop() {
	l.cancel()
	_ = l.listener.Close()
	l.wg.Wait()
}

// parsePort extracts the port number from a net.Addr.
func parsePort(addr net.Addr) (int, error) {
	_, portStr, err := net.SplitHostPort(addr.String())
	if err != nil {
		return 0, fmt.Errorf("parse listener address: %w", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return 0, fmt.Errorf("parse port number: %w", err)
	}
	return port, nil
}

// CertExchangeHandler processes ExchangeCerts RPCs
// to establish direct TLS connections. It generates
// an ephemeral server certificate, pins the client's
// certificate fingerprint, and starts a direct TLS
// listener. The handler is idempotent -- subsequent
// calls return the existing certificate and port.
type CertExchangeHandler struct {
	mu             sync.Mutex
	ServerCtx      context.Context
	serverCert     *EphemeralCert
	directListener directStopper
	pinnedClientFP [sha256.Size]byte
	SyncServer     *SyncServer
	// RawConnHandler, when set, is served on the direct
	// TLS port instead of the gRPC SyncService. The raw
	// listener uses the same mTLS and fingerprint pinning.
	RawConnHandler func(ctx context.Context, conn net.Conn)
	// ServerOptions are extra gRPC server options for
	// the direct TLS listener. They override the
	// listener defaults.
	ServerOptions []grpc.ServerOption
}

// ExchangeCerts generates an ephemeral server certificate,
// starts a direct TLS listener pinned to the client's
// certificate, and returns the server certificate PEM and
// direct TLS port.
func (h *CertExchangeHandler) ExchangeCerts(
	_ context.Context,
	req *apiv1.ExchangeCertsRequest,
) (*apiv1.ExchangeCertsResponse, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	// If a listener exists but the client cert changed (new source pod),
	// tear down the old listener so we re-pin the new client cert.
	if h.directListener != nil {
		newFP, err := PeerFingerprint(req.ClientCertPem)
		if err != nil {
			return nil, fmt.Errorf("compute client fingerprint: %w", err)
		}
		if newFP == h.pinnedClientFP {
			return &apiv1.ExchangeCertsResponse{
				ServerCertPem: h.serverCert.CertPEM,
				DirectTlsPort: int32(h.directListener.Port()), //nolint:gosec // port fits int32
			}, nil
		}
		h.directListener.Stop()
		h.directListener = nil
	}

	serverCert, err := GenerateEphemeralCert()
	if err != nil {
		return nil, fmt.Errorf("generate server cert: %w", err)
	}

	tlsConfig, err := NewServerTLSConfig(serverCert, req.ClientCertPem)
	if err != nil {
		return nil, fmt.Errorf("create server TLS config: %w", err)
	}

	// Use the long-lived server context, not the per-RPC ctx.
	var dl directStopper
	if h.RawConnHandler != nil {
		dl, err = StartRawTLSListener(
			h.ServerCtx, tlsConfig, h.RawConnHandler,
		)
	} else {
		dl, err = StartDirectTLSListener(
			h.ServerCtx, tlsConfig, h.SyncServer, h.ServerOptions...,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("start direct TLS listener: %w", err)
	}

	clientFP, err := PeerFingerprint(req.ClientCertPem)
	if err != nil {
		dl.Stop()
		return nil, fmt.Errorf("compute client fingerprint for pinning: %w", err)
	}

	h.serverCert = serverCert
	h.directListener = dl
	h.pinnedClientFP = clientFP

	return &apiv1.ExchangeCertsResponse{
		ServerCertPem: serverCert.CertPEM,
		DirectTlsPort: int32(dl.Port()), //nolint:gosec // port fits int32
	}, nil
}

// StopDirectTLS stops the direct TLS listener if running.
func (h *CertExchangeHandler) StopDirectTLS() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.directListener != nil {
		h.directListener.Stop()
	}
}
