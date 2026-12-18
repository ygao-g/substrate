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
	"testing"
	"time"

	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// The server sends a GOAWAY to a connection that reaches the age, which takes
// the client's channel out of Ready. A stream that is open at that time goes
// on for the drain timeout, and the server closes it after that.
func TestExtprocKeepaliveOptions(t *testing.T) {
	t.Parallel()
	const maxAge = 50 * time.Millisecond
	tests := []struct {
		name string
		cfg  routerConfig
		// wantAgedOut is false for a dataplane that gets no option.
		wantAgedOut bool
		// wantStreamClosed says whether the server closes the stream that is
		// open at the age, or still answers on it.
		wantStreamClosed bool
	}{
		{
			name: "envoy gets no option",
			cfg:  routerConfig{AtenetRouter: string(atenetRouterEnvoy)},
		},
		{
			name: "agentgateway gets no option",
			cfg:  routerConfig{AtenetRouter: string(atenetRouterAgentgateway)},
		},
		{
			name:        "standalone, derived drain timeout: the open stream goes on",
			cfg:         routerConfig{AtenetRouter: string(atenetRouterStandalone)},
			wantAgedOut: true,
		},
		{
			name:             "standalone, short drain timeout: the open stream is closed",
			cfg:              routerConfig{AtenetRouter: string(atenetRouterStandalone), DrainTimeout: 50 * time.Millisecond},
			wantAgedOut:      true,
			wantStreamClosed: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := tc.cfg.extprocKeepaliveOptions(maxAge)
			if !tc.wantAgedOut {
				if len(opts) != 0 {
					t.Fatalf("extprocKeepaliveOptions() = %d options, want none", len(opts))
				}
				return
			}
			addr := serveExtproc(t, opts...)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatalf("grpc.NewClient(%q) = %v", addr, err)
			}
			defer conn.Close()
			stream, err := extprocv3.NewExternalProcessorClient(conn).Process(ctx)
			if err != nil {
				t.Fatalf("opening the ext_proc stream: %v", err)
			}

			// The stream is open, so the channel has connected. It goes back
			// to Idle only when the connection gets a GOAWAY or closes.
			for state := conn.GetState(); state != connectivity.Idle; state = conn.GetState() {
				if !conn.WaitForStateChange(ctx, state) {
					t.Fatalf("channel is still %v, want a GOAWAY at the age of %v", state, maxAge)
				}
			}

			if tc.wantStreamClosed {
				if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
					t.Errorf("stream.Recv() after the grace = %v, want code Unavailable", err)
				}
				return
			}
			req := &extprocv3.ProcessingRequest{Request: &extprocv3.ProcessingRequest_RequestHeaders{
				RequestHeaders: &extprocv3.HttpHeaders{},
			}}
			if err := stream.Send(req); err != nil {
				t.Fatalf("stream.Send() within the grace = %v, want no error", err)
			}
			if _, err := stream.Recv(); err != nil {
				t.Errorf("stream.Recv() within the grace = %v, want an answer", err)
			}
		})
	}
}
