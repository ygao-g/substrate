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
	"net"
	"strings"
	"testing"

	"golang.org/x/sync/errgroup"

	"go.ate.dev/substrate/cmd/atenet/internal/router/ingress"
	"go.ate.dev/substrate/internal/preview"
)

// The test holds the xDS port itself, so a dataplane that starts the xDS
// server fails to listen and the group reports it. A dataplane that starts
// none leaves the group empty.
func TestStartDataplaneXdsServer(t *testing.T) {
	t.Parallel()
	caPath, certPath := writeTestTLSMaterial(t)
	tests := []struct {
		name    string
		router  atenetRouter
		wantErr string // substring of the group's error; empty means no xDS server
	}{
		{name: "envoy starts the xDS server", router: atenetRouterEnvoy, wantErr: "failed to listen"},
		{name: "standalone starts none", router: atenetRouterStandalone},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			held, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("holding a port: %v", err)
			}
			defer held.Close()

			s := &RouterServer{cfg: routerConfig{
				Gates:         preview.NewForTest(t),
				Mode:          ModeIngress,
				AtenetRouter:  string(tc.router),
				XdsPort:       held.Addr().(*net.TCPAddr).Port,
				HttpsPort:     8443,
				EnvoyCertPath: certPath,
				IngressAuth:   ingressAuthConfig{ClientCAFile: caPath},
			}}
			g, ctx := errgroup.WithContext(context.Background())
			if err := s.startDataplane(ctx, g, ingress.DefaultParkedRequestConfig(), 0); err != nil {
				t.Fatalf("startDataplane() = %v", err)
			}
			err = g.Wait()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("group error = %v, want none: no xDS server may start", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("group error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}
