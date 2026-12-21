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
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
)

const (
	testExtprocServerID = "spiffe://cluster.local/ns/byo-extproc/sa/standalone-extproc"
	testPEPID           = "spiffe://cluster.local/ns/byo-pep/sa/pep"
	testSecondPEPID     = "spiffe://cluster.local/ns/byo-pep/sa/pep-2"
	testForeignPEPID    = "spiffe://pep.example/gateway"
	testUnlistedID      = "spiffe://cluster.local/ns/byo-pep/sa/other"
)

// refusal is one call of the refused function of newExtprocServerCreds.
type refusal struct {
	peer net.Addr
	err  error
}

// serveExtproc serves the ext_proc mux with opts on a loopback port and
// returns its address.
func serveExtproc(t *testing.T, opts ...grpc.ServerOption) string {
	t.Helper()
	srv := extproc.NewServer(0, nil, extproc.Handlers{extproc.DirectionIngress: stubIngressHandler{}})
	grpcServer := srv.NewGRPCServer(opts...)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)
	return lis.Addr().String()
}

// serveMTLSExtproc serves the ext_proc mux with the credentials of a standalone
// instance, and returns its address and the refusals it reports.
func serveMTLSExtproc(t *testing.T, cfg extprocAuthConfig) (string, <-chan refusal) {
	t.Helper()
	refusals := make(chan refusal, 8)
	creds, err := newExtprocServerCreds(cfg, func(peer net.Addr, err error) {
		refusals <- refusal{peer: peer, err: err}
	})
	if err != nil {
		t.Fatalf("newExtprocServerCreds() = %v", err)
	}
	return serveExtproc(t, grpc.Creds(creds)), refusals
}

func TestExtprocServerCreds(t *testing.T) {
	t.Parallel()
	ca := newTestCA(t, "podidentity")
	foreignCA := newTestCA(t, "pep-ca")
	untrustedCA := newTestCA(t, "untrusted")
	dir := t.TempDir()
	certFile := ca.writeBundle(t, dir, "server.pem", testExtprocServerID)
	clientCAFile := writeTestPool(t, dir, "client-ca.pem", ca, foreignCA)
	listed := []string{testPEPID, testSecondPEPID, testForeignPEPID}
	// An Envoy cluster with default TLS settings stops at TLS 1.2.
	tls12 := ca.clientTLSConfig(t, testPEPID, ca, testExtprocServerID)
	tls12.MinVersion, tls12.MaxVersion = tls.VersionTLS12, tls.VersionTLS12

	tests := []struct {
		name    string
		allowed []string
		creds   credentials.TransportCredentials
		// wantReason is a substring of the cause the server reports for the
		// refused handshake. Empty means the stream opens and answers.
		//
		// The client's own message is not checked. TLS 1.3 finishes the
		// client's handshake before the server reads the certificate, so the
		// client sees the server's alert or a failed write, whichever is first.
		wantReason string
	}{
		{
			name:    "listed ID, trusted CA",
			allowed: listed,
			creds:   ca.clientCreds(t, testPEPID, testExtprocServerID),
		},
		{
			name:    "second listed ID",
			allowed: listed,
			creds:   ca.clientCreds(t, testSecondPEPID, testExtprocServerID),
		},
		{
			name:    "listed ID of another trust domain, its CA in the bundle",
			allowed: listed,
			creds:   foreignCA.clientCredsTrusting(t, testForeignPEPID, ca, testExtprocServerID),
		},
		{
			name:       "unlisted ID, trusted CA",
			allowed:    listed,
			creds:      ca.clientCreds(t, testUnlistedID, testExtprocServerID),
			wantReason: "[" + testUnlistedID + "] are not in --extproc-allowed-spiffe-ids",
		},
		{
			name:       "listed ID, untrusted CA",
			allowed:    listed,
			creds:      untrustedCA.clientCredsPresenting(t, testPEPID, ca, testExtprocServerID),
			wantReason: "certificate signed by unknown authority",
		},
		{
			name:       "no client certificate",
			allowed:    listed,
			creds:      ca.clientCreds(t, "", testExtprocServerID),
			wantReason: "client didn't provide a certificate",
		},
		{
			name:       "plain text",
			allowed:    listed,
			creds:      insecure.NewCredentials(),
			wantReason: "first record does not look like a TLS handshake",
		},
		{
			name:       "listed ID, client stops at TLS 1.2",
			allowed:    listed,
			creds:      credentials.NewTLS(tls12),
			wantReason: "client offered only unsupported versions",
		},
		{
			name:       "empty list, any ID",
			allowed:    nil,
			creds:      ca.clientCreds(t, testPEPID, testExtprocServerID),
			wantReason: "--extproc-allowed-spiffe-ids is empty",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			addr, refusals := serveMTLSExtproc(t, extprocAuthConfig{
				CredentialBundle: certFile, ClientCAFile: clientCAFile, AllowedSPIFFEIDs: tc.allowed,
			})
			err := callExtproc(t, addr, tc.creds)
			if tc.wantReason == "" {
				if err != nil {
					t.Fatalf("ext_proc call = %v, want an answer", err)
				}
				select {
				case got := <-refusals:
					t.Errorf("server reported a refusal for an admitted caller: %v", got.err)
				default:
				}
				return
			}
			if status.Code(err) != codes.Unavailable {
				t.Errorf("ext_proc call = %v, want code Unavailable", err)
			}
			t.Logf("client error: %v", err)
			select {
			case got := <-refusals:
				if !strings.Contains(got.err.Error(), tc.wantReason) {
					t.Errorf("server reason = %q, want it to contain %q", got.err, tc.wantReason)
				}
				if got.peer == nil || !strings.HasPrefix(got.peer.String(), "127.0.0.1:") {
					t.Errorf("server reported peer %v, want a loopback address", got.peer)
				}
			case <-time.After(5 * time.Second):
				t.Errorf("server reported no refusal, want one containing %q", tc.wantReason)
			}
		})
	}
}

// The projected trust bundle changes when the signer publishes a new CA. A
// caller that the new CA signed must get in without a restart of the server.
func TestExtprocServerCredsReloadsClientCA(t *testing.T) {
	t.Parallel()
	ca := newTestCA(t, "podidentity")
	newCA := newTestCA(t, "new-ca")
	dir := t.TempDir()
	certFile := ca.writeBundle(t, dir, "server.pem", testExtprocServerID)
	clientCAFile := writeTestPool(t, dir, "client-ca.pem", ca)
	addr, refusals := serveMTLSExtproc(t, extprocAuthConfig{
		CredentialBundle: certFile, ClientCAFile: clientCAFile, AllowedSPIFFEIDs: []string{testPEPID},
	})
	creds := newCA.clientCredsTrusting(t, testPEPID, ca, testExtprocServerID)

	if err := callExtproc(t, addr, creds); status.Code(err) != codes.Unavailable {
		t.Fatalf("ext_proc call before the CA is published = %v, want code Unavailable", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-refusals:
	case <-ctx.Done():
		t.Fatal("server reported no refusal for a caller of a CA that is not published")
	}

	// A rename gives the path a new file, as the kubelet's projection does.
	next := writeTestPool(t, dir, "client-ca.pem.next", ca, newCA)
	if err := os.Rename(next, clientCAFile); err != nil {
		t.Fatalf("replacing the client CA file: %v", err)
	}
	if err := callExtproc(t, addr, creds.Clone()); err != nil {
		t.Fatalf("ext_proc call after the CA is published = %v, want an answer", err)
	}
}

func TestExtprocServerOptions(t *testing.T) {
	t.Parallel()
	ca := newTestCA(t, "podidentity")
	dir := t.TempDir()
	certFile := ca.writeBundle(t, dir, "server.pem", testExtprocServerID)
	clientCAFile := writeTestPool(t, dir, "client-ca.pem", ca)
	missing := filepath.Join(dir, "missing.pem")

	tests := []struct {
		name    string
		cfg     routerConfig
		wantErr string // substring; empty means the options are built
	}{
		{
			name: "standalone with readable files",
			cfg: routerConfig{AtenetRouter: string(atenetRouterStandalone), ExtprocAuth: extprocAuthConfig{
				CredentialBundle: certFile, ClientCAFile: clientCAFile,
			}},
		},
		{
			name: "certificate file that does not exist",
			cfg: routerConfig{AtenetRouter: string(atenetRouterStandalone), ExtprocAuth: extprocAuthConfig{
				CredentialBundle: missing, ClientCAFile: clientCAFile,
			}},
			wantErr: "loading --extproc-credential-bundle",
		},
		{
			name: "client CA file that does not exist",
			cfg: routerConfig{AtenetRouter: string(atenetRouterStandalone), ExtprocAuth: extprocAuthConfig{
				CredentialBundle: certFile, ClientCAFile: missing,
			}},
			wantErr: "loading --extproc-client-ca-file",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts, err := tc.cfg.extprocServerOptions(context.Background())
			if tc.wantErr == "" {
				if err != nil || len(opts) != 2 {
					t.Fatalf("extprocServerOptions() = %d options, %v, want the credentials and the connection age", len(opts), err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("extprocServerOptions() error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

// The Envoy in the router's pod dials ext_proc in plaintext over loopback, so
// an instance that is not standalone must keep answering it.
func TestExtprocServerOptionsPlaintextWithEnvoy(t *testing.T) {
	t.Parallel()
	opts, err := routerConfig{AtenetRouter: string(atenetRouterEnvoy)}.extprocServerOptions(context.Background())
	if err != nil || len(opts) != 0 {
		t.Fatalf("extprocServerOptions() = %d options, %v, want none", len(opts), err)
	}
	addr := serveExtproc(t, opts...)
	if err := callExtproc(t, addr, insecure.NewCredentials()); err != nil {
		t.Fatalf("plaintext ext_proc call = %v, want an answer", err)
	}
}
