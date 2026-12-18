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
	"errors"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/wait"

	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/cmd/atenet/internal/router/ingress"
	"go.ate.dev/substrate/internal/preview"
)

// Run serves the ext_proc port of a standalone instance to other pods, so the
// port must carry the mTLS credentials.
func TestRunStandaloneServesExtprocOverMTLS(t *testing.T) {
	// NewRouterServer builds a Kubernetes clientset for an ingress instance.
	// The server of this kubeconfig is never reachable.
	t.Setenv("KUBECONFIG", writeTestKubeconfig(t))
	// Without a collector, the OTLP exporters hold up the return of Run.
	t.Setenv("OTEL_METRICS_EXPORTER", "none")
	t.Setenv("OTEL_TRACES_EXPORTER", "none")
	ateapiCAFile, ateapiClientCert := writeTestTLSMaterial(t)

	// Run binds the ext_proc port itself, so take a free one and release it.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("finding a free port: %v", err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	if err := lis.Close(); err != nil {
		t.Fatalf("releasing the free port: %v", err)
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))

	ca := newTestCA(t, "podidentity")
	dir := t.TempDir()
	cfg := routerConfig{
		Gates:        preview.NewForTest(t),
		Mode:         ModeIngress,
		AtenetRouter: string(atenetRouterStandalone),
		ExtprocAddr:  "127.0.0.1",
		ExtprocPort:  port,
		ExtprocAuth: extprocAuthConfig{
			CredentialBundle: ca.writeBundle(t, dir, "server.pem", testExtprocServerID),
			ClientCAFile:     writeTestPool(t, dir, "client-ca.pem", ca),
			AllowedSPIFFEIDs: []string{testPEPID},
		},
		MetricsAddr:   "127.0.0.1:0",
		HealthAddr:    "127.0.0.1:0",
		ParkedRequest: ingress.DefaultParkedRequestConfig(),
		Auth: authConfig{
			AteapiCAFile:         ateapiCAFile,
			AteapiClientCertPath: ateapiClientCert,
		},
	}
	srv, err := NewRouterServer(cfg)
	if err != nil {
		t.Fatalf("NewRouterServer() = %v", err)
	}
	// The stub answers without ateapi. Run still builds the gRPC server.
	srv.extprocSrv = extproc.NewServer(port, nil, extproc.Handlers{extproc.DirectionIngress: stubIngressHandler{}})

	ctx, cancel := context.WithCancel(t.Context())
	var runErr error
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		runErr = srv.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		stopCtx, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		select {
		case <-runDone:
			if runErr != nil && !errors.Is(runErr, context.Canceled) {
				t.Errorf("Run() = %v, want a clean shutdown", runErr)
			}
		case <-stopCtx.Done():
			t.Error("Run() did not return after its context was canceled")
		}
	})

	err = wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		select {
		case <-runDone:
			return false, fmt.Errorf("Run() returned %v", runErr)
		default:
		}
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		if err != nil {
			return false, nil
		}
		return true, conn.Close()
	})
	if err != nil {
		t.Fatalf("waiting for the ext_proc listener on %s: %v", addr, err)
	}

	tests := []struct {
		name  string
		creds credentials.TransportCredentials
		want  codes.Code
	}{
		{
			name:  "listed caller",
			creds: ca.clientCreds(t, testPEPID, testExtprocServerID),
			want:  codes.OK,
		},
		{
			name:  "plain text",
			creds: insecure.NewCredentials(),
			want:  codes.Unavailable,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := callExtproc(t, addr, tc.creds)
			if got := status.Code(err); got != tc.want {
				t.Errorf("ext_proc call = %v, want code %v", err, tc.want)
			}
		})
	}
}
