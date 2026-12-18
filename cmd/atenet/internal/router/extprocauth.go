// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package router

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"

	"go.ate.dev/substrate/internal/credbundle"
)

// extprocServerOptions returns the gRPC server options of the ext_proc server.
// A standalone instance serves mTLS and logs each caller it refuses. Any other
// dataplane dials ext_proc in plaintext over loopback, and gets no option.
func (c routerConfig) extprocServerOptions(ctx context.Context) ([]grpc.ServerOption, error) {
	if c.atenetRouter() != atenetRouterStandalone {
		return nil, nil
	}
	creds, err := newExtprocServerCreds(c.ExtprocAuth, func(peer net.Addr, err error) {
		slog.WarnContext(ctx, "Refused ext_proc caller", slog.String("peer", peer.String()), slog.Any("err", err))
	})
	if err != nil {
		return nil, err
	}
	if len(c.ExtprocAuth.AllowedSPIFFEIDs) == 0 {
		slog.InfoContext(ctx, "No --extproc-allowed-spiffe-ids, so the ext_proc server admits no caller")
	} else {
		slog.InfoContext(ctx, "The ext_proc server requires client certificates",
			slog.String("client_ca_file", c.ExtprocAuth.ClientCAFile),
			slog.Any("allowed_spiffe_ids", c.ExtprocAuth.AllowedSPIFFEIDs))
	}
	return append([]grpc.ServerOption{grpc.Creds(creds)}, c.extprocKeepaliveOptions(extprocMaxConnectionAge)...), nil
}

// extprocMaxConnectionAge is how long a standalone ext_proc server keeps a
// connection before it tells the caller to redial.
const extprocMaxConnectionAge = 10 * time.Minute

// extprocKeepaliveOptions returns the option that ages out the connections of
// a standalone ext_proc server, and none for any other dataplane. The server
// checks a caller only in the TLS handshake, so the redial is what applies a
// removed client CA or an expired certificate to a connected caller. Streams
// open at maxAge get the drain timeout to finish, as they do at shutdown.
func (c routerConfig) extprocKeepaliveOptions(maxAge time.Duration) []grpc.ServerOption {
	if c.atenetRouter() != atenetRouterStandalone {
		return nil
	}
	return []grpc.ServerOption{grpc.KeepaliveParams(keepalive.ServerParameters{
		MaxConnectionAge:      maxAge,
		MaxConnectionAgeGrace: c.drainTimeout(c.ParkedRequest.Normalized()),
	})}
}

// newExtprocServerCreds builds the mTLS credentials of a standalone ext_proc
// server. A caller must present a certificate that chains to cfg.ClientCAFile
// and carries one of cfg.AllowedSPIFFEIDs as a URI SAN. refused is called with
// the peer and the cause for each handshake that fails.
func newExtprocServerCreds(cfg extprocAuthConfig, refused func(peer net.Addr, err error)) (credentials.TransportCredentials, error) {
	// Load both files once so that a missing or empty projection fails
	// startup. GetConfigForClient loads them again for every connection.
	serverCert := credbundle.Loader(cfg.CredentialBundle)
	if _, err := serverCert(nil); err != nil {
		return nil, fmt.Errorf("loading --extproc-credential-bundle: %w", err)
	}
	loadPool := credbundle.PoolLoader(cfg.ClientCAFile)
	if _, err := loadPool(); err != nil {
		return nil, fmt.Errorf("loading --extproc-client-ca-file: %w", err)
	}

	verify := verifyExtprocCaller(cfg.AllowedSPIFFEIDs)
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		// The config is built for each connection, so a rotated certificate
		// or a newly published CA applies without a restart.
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			pool, err := loadPool()
			if err != nil {
				return nil, err
			}
			return &tls.Config{
				MinVersion:       tls.VersionTLS13,
				NextProtos:       []string{"h2"},
				GetCertificate:   serverCert,
				ClientAuth:       tls.RequireAndVerifyClientCert,
				ClientCAs:        pool,
				VerifyConnection: verify,
			}, nil
		},
	}
	return &reportingCreds{TransportCredentials: credentials.NewTLS(tlsCfg), refused: refused}, nil
}

// verifyExtprocCaller returns a TLS VerifyConnection callback that accepts a
// caller only when its certificate carries one of allowed as a URI SAN.
func verifyExtprocCaller(allowed []string) func(tls.ConnectionState) error {
	return func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 {
			return errors.New("client certificate is required")
		}
		leaf := state.PeerCertificates[0]
		for _, u := range leaf.URIs {
			if slices.Contains(allowed, u.String()) {
				return nil
			}
		}
		if len(allowed) == 0 {
			return fmt.Errorf("client certificate URI SANs %v are not allowed: --extproc-allowed-spiffe-ids is empty", leaf.URIs)
		}
		return fmt.Errorf("client certificate URI SANs %v are not in --extproc-allowed-spiffe-ids %v", leaf.URIs, allowed)
	}
}

// reportingCreds reports each server handshake that fails. gRPC logs such a
// failure at info level only, which its default logger drops.
type reportingCreds struct {
	credentials.TransportCredentials
	refused func(peer net.Addr, err error)
}

func (c *reportingCreds) ServerHandshake(conn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	tlsConn, authInfo, err := c.TransportCredentials.ServerHandshake(conn)
	// A peer that connects and closes, such as a TCP probe, is not a caller.
	if err != nil && !errors.Is(err, io.EOF) {
		c.refused(conn.RemoteAddr(), err)
	}
	return tlsConn, authInfo, err
}

func (c *reportingCreds) Clone() credentials.TransportCredentials {
	return &reportingCreds{TransportCredentials: c.TransportCredentials.Clone(), refused: c.refused}
}
