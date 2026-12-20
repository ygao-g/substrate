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

package main

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/resources"
)

type (
	fakeResume = func(context.Context, resources.ActorRef) (*ateapi.Actor, error)
	fakeDial   = func(context.Context, *ateapi.Actor, resources.ActorRef) (net.Conn, error)
)

// fakeWorker returns the gateway's end of a tunnel. The other end reads one
// request and answers 200 with the request line and the routing header that
// arrived, or closes with no answer when answer is false.
func fakeWorker(answer bool) fakeDial {
	return func(context.Context, *ateapi.Actor, resources.ActorRef) (net.Conn, error) {
		gatewayEnd, workerEnd := net.Pipe()
		go func() {
			defer workerEnd.Close()
			req, err := http.ReadRequest(bufio.NewReader(workerEnd))
			if err != nil || !answer {
				return
			}
			body := req.Method + " " + req.URL.Path + " target=" + req.Header.Get(atenet.TargetActorHeader)
			resp := &http.Response{StatusCode: http.StatusOK, ProtoMajor: 1, ProtoMinor: 1, ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(body))}
			_ = resp.Write(workerEnd)
		}()
		return gatewayEnd, nil
	}
}

func TestGateway(t *testing.T) {
	t.Parallel()
	resumed := func(context.Context, resources.ActorRef) (*ateapi.Actor, error) { return &ateapi.Actor{}, nil }
	resumeFails := func(code codes.Code) fakeResume {
		return func(context.Context, resources.ActorRef) (*ateapi.Actor, error) {
			return nil, fmt.Errorf("while resuming: %w", status.Error(code, "no"))
		}
	}

	tests := []struct {
		name           string
		path           string
		target         string // the header ate-target-actor, or none when empty
		resume         fakeResume
		dialWorker     fakeDial
		connectTimeout time.Duration // one minute when zero
		wantStatus     int
		wantHop        string
		wantError      string
		wantBody       string // not compared when empty
	}{{
		name:       "healthz needs no target",
		path:       "/healthz",
		wantStatus: http.StatusOK,
	}, {
		name:       "no target",
		path:       "/",
		wantStatus: http.StatusBadRequest,
		wantBody:   "invalid actor reference \"\"\n",
	}, {
		name:       "hop 1 is denied",
		path:       "/",
		target:     "space/actor",
		resume:     resumeFails(codes.PermissionDenied),
		wantStatus: http.StatusBadGateway,
		wantHop:    "1",
		wantError:  "PermissionDenied",
		wantBody:   "while resuming: rpc error: code = PermissionDenied desc = no\n",
	}, {
		name:       "hop 1 is unavailable",
		path:       "/",
		target:     "space/actor",
		resume:     resumeFails(codes.Unavailable),
		wantStatus: http.StatusBadGateway,
		wantHop:    "1",
		wantError:  "Unavailable",
	}, {
		name:   "hop 2 does not open in time",
		path:   "/",
		target: "space/actor",
		resume: resumed,
		dialWorker: func(ctx context.Context, _ *ateapi.Actor, _ resources.ActorRef) (net.Conn, error) {
			<-ctx.Done()
			return nil, errors.New("use of closed network connection")
		},
		connectTimeout: time.Millisecond,
		wantStatus:     http.StatusBadGateway,
		wantHop:        "2",
		wantError:      gatewayErrorTimeout,
	}, {
		name:   "hop 2 is refused",
		path:   "/",
		target: "space/actor",
		resume: resumed,
		dialWorker: func(context.Context, *ateapi.Actor, resources.ActorRef) (net.Conn, error) {
			return nil, errors.New("remote error: tls: bad certificate")
		},
		wantStatus: http.StatusBadGateway,
		wantHop:    "2",
		wantError:  gatewayErrorRejected,
		wantBody:   "remote error: tls: bad certificate\n",
	}, {
		name:       "the worker closes the tunnel",
		path:       "/",
		target:     "space/actor",
		resume:     resumed,
		dialWorker: fakeWorker(false),
		wantStatus: http.StatusBadGateway,
		wantHop:    "2",
		wantError:  gatewayErrorRejected,
	}, {
		name:       "the worker answers",
		path:       "/count",
		target:     "space/actor",
		resume:     resumed,
		dialWorker: fakeWorker(true),
		wantStatus: http.StatusOK,
		// The routing header does not reach the actor.
		wantBody: "GET /count target=",
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			g := &gateway{resume: tc.resume, dialWorker: tc.dialWorker, resumeTimeout: time.Minute, connectTimeout: cmp.Or(tc.connectTimeout, time.Minute)}
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			if tc.target != "" {
				req.Header.Set(atenet.TargetActorHeader, tc.target)
			}
			rec := httptest.NewRecorder()
			g.ServeHTTP(rec, req)

			if got := rec.Code; got != tc.wantStatus {
				t.Errorf("status = %d, want %d", got, tc.wantStatus)
			}
			if got := rec.Header().Get(gatewayFailedHopHeader); got != tc.wantHop {
				t.Errorf("%s = %q, want %q", gatewayFailedHopHeader, got, tc.wantHop)
			}
			if got := rec.Header().Get(gatewayErrorHeader); got != tc.wantError {
				t.Errorf("%s = %q, want %q", gatewayErrorHeader, got, tc.wantError)
			}
			if got := rec.Body.String(); tc.wantBody != "" && got != tc.wantBody {
				t.Errorf("body = %q, want %q", got, tc.wantBody)
			}
		})
	}
}
