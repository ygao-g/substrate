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
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateapiauth"
	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/atenet"
	atunnelingress "go.ate.dev/substrate/internal/atunnel/ingress"
	"go.ate.dev/substrate/internal/credbundle"
	"go.ate.dev/substrate/internal/resources"
)

// The gateway answers 502 with these two headers when a hop fails. The suite
// internal/e2e/byoingress repeats the names and the values.
const (
	// gatewayFailedHopHeader holds "1" for ResumeActor on ate-api-server and
	// "2" for the tunnel to the worker.
	gatewayFailedHopHeader = "X-Gateway-Failed-Hop"
	// gatewayErrorHeader holds the name of the gRPC code for hop 1. For hop 2
	// it holds gatewayErrorTimeout when the tunnel did not open in time, and
	// gatewayErrorRejected when the worker refused or closed it.
	gatewayErrorHeader   = "X-Gateway-Error"
	gatewayErrorTimeout  = "timeout"
	gatewayErrorRejected = "rejected"
)

// gateway makes the two hops of an ingress router for each request: it resumes
// the actor that the header ate-target-actor names, then sends the request
// through a CONNECT tunnel to the actor's worker.
type gateway struct {
	resume         func(context.Context, resources.ActorRef) (*ateapi.Actor, error)
	dialWorker     func(context.Context, *ateapi.Actor, resources.ActorRef) (net.Conn, error)
	resumeTimeout  time.Duration
	connectTimeout time.Duration
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		w.WriteHeader(http.StatusOK)
		return
	}
	ref, err := atenet.ParseTargetActor(r.Header.Get(atenet.TargetActorHeader))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	resumeCtx, cancel := context.WithTimeout(r.Context(), g.resumeTimeout)
	actor, err := g.resume(resumeCtx, ref)
	cancel()
	if err != nil {
		failHop(w, ref, "1", status.Code(err).String(), err)
		return
	}

	dialCtx, cancel := context.WithTimeout(r.Context(), g.connectTimeout)
	defer cancel()
	conn, err := g.dialWorker(dialCtx, actor, ref)
	if err != nil {
		name := gatewayErrorRejected
		var netErr net.Error
		// The deadline closes a connection that is open, and the error then
		// names a closed connection, so the context counts as a timeout too.
		if dialCtx.Err() != nil || (errors.As(err, &netErr) && netErr.Timeout()) {
			name = gatewayErrorTimeout
		}
		failHop(w, ref, "2", name, err)
		return
	}
	defer conn.Close()
	defer context.AfterFunc(r.Context(), func() { _ = conn.Close() })()

	out := r.Clone(r.Context())
	// atenet-router removes the routing header before the actor sees the request.
	out.Header.Del(atenet.TargetActorHeader)
	// One tunnel carries one request.
	out.Close = true
	var resp *http.Response
	if err = out.Write(conn); err == nil {
		resp, err = http.ReadResponse(bufio.NewReader(conn), out)
	}
	if err != nil {
		failHop(w, ref, "2", gatewayErrorRejected, fmt.Errorf("while sending the request for %q through the tunnel: %w", ref, err))
		return
	}
	defer resp.Body.Close()
	maps.Copy(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	if _, err := io.Copy(w, resp.Body); err != nil {
		slog.Warn("gateway: copying the answer failed", slog.String("actor", ref.String()), slog.Any("err", err))
	}
}

// failHop answers 502 with the failed hop and the name of its error in the two
// headers, and the whole error in the body.
func failHop(w http.ResponseWriter, ref resources.ActorRef, hop, name string, err error) {
	slog.Warn("gateway: hop failed", slog.String("actor", ref.String()), slog.String("hop", hop), slog.String("error", name), slog.Any("err", err))
	w.Header().Set(gatewayFailedHopHeader, hop)
	w.Header().Set(gatewayErrorHeader, name)
	http.Error(w, err.Error(), http.StatusBadGateway)
}

// gatewayConfig holds the flags of the gateway subcommand.
type gatewayConfig struct {
	listenAddress     string
	ateapiAddress     string
	ateapiCAFile      string
	credentialBundle  string
	workerTrustBundle string
	connectTimeout    time.Duration
	resumeTimeout     time.Duration
}

// newGateway returns a gateway that calls ate-api-server and the workers with
// the credential bundle of the pod, as atenet-router does.
func (c gatewayConfig) newGateway() (*gateway, error) {
	if c.ateapiAddress == "" {
		return nil, errors.New("--ateapi-address is required")
	}
	dialOpts, err := ateapiauth.DialOptions(ateapiauth.ClientConfig{CAFile: c.ateapiCAFile, ClientCredBundle: c.credentialBundle})
	if err != nil {
		return nil, fmt.Errorf("while building the dial options for %q: %w", c.ateapiAddress, err)
	}
	// An RPC on a closed network path fails when the connection attempt does.
	// gRPC gives an attempt 20s unless MinConnectTimeout says otherwise.
	dialOpts = append(dialOpts, grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.DefaultConfig, MinConnectTimeout: c.connectTimeout}))
	loadRoots := credbundle.PoolLoader(c.workerTrustBundle)
	if _, err := loadRoots(); err != nil {
		return nil, fmt.Errorf("while loading the worker trust bundle %q: %w", c.workerTrustBundle, err)
	}
	clientCert := credbundle.ClientLoader(c.credentialBundle)

	return &gateway{
		resume: func(ctx context.Context, ref resources.ActorRef) (*ateapi.Actor, error) {
			return resumeActor(ctx, c.ateapiAddress, dialOpts, ref)
		},
		dialWorker: func(ctx context.Context, actor *ateapi.Actor, ref resources.ActorRef) (net.Conn, error) {
			assignment := actor.GetStatus().GetWorkerAssignment()
			ips, workerID := assignment.GetWorkerPodIps(), assignment.GetWorkerSpiffeId()
			if len(ips) == 0 || workerID == "" {
				return nil, fmt.Errorf("actor %q has no worker address or no worker SPIFFE ID", ref)
			}
			// The first IP is in the cluster's primary IP family.
			addr := net.JoinHostPort(ips[0], strconv.Itoa(atunnelingress.DefaultConnectPort))
			return openTunnel(ctx, addr, workerTLSConfig(clientCert, loadRoots, workerID), ref)
		},
		resumeTimeout:  c.resumeTimeout,
		connectTimeout: c.connectTimeout,
	}, nil
}

// resumeActor calls ResumeActor on a new client, so that the backoff of an
// earlier failed connection does not delay this call. As atenet-router, it
// tries again on Aborted, which says that another operation holds the actor.
func resumeActor(ctx context.Context, address string, dialOpts []grpc.DialOption, ref resources.ActorRef) (*ateapi.Actor, error) {
	conn, err := grpc.NewClient(address, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("while creating the client for %q: %w", address, err)
	}
	defer conn.Close()
	client := ateapi.NewControlClient(conn)
	for {
		resp, err := client.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: ref.ToObjectRef()})
		if err == nil {
			return resp.GetActor(), nil
		}
		if status.Code(err) != codes.Aborted {
			return nil, fmt.Errorf("while resuming %q: %w", ref, err)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("while resuming %q: %w", ref, err)
		case <-time.After(time.Second):
		}
	}
}

// workerTLSConfig presents the gateway's pod certificate and admits only the
// worker with workerID, as atenet-router's upstream TLS does.
func workerTLSConfig(clientCert func(*tls.CertificateRequestInfo) (*tls.Certificate, error), loadRoots func() (*x509.CertPool, error), workerID string) *tls.Config {
	return &tls.Config{
		MinVersion:           tls.VersionTLS12,
		GetClientCertificate: clientCert,
		// A worker's certificate has a SPIFFE ID and no DNS name, so
		// VerifyConnection checks the chain and the ID.
		InsecureSkipVerify: true, //nolint:gosec
		VerifyConnection: func(cs tls.ConnectionState) error {
			roots, err := loadRoots()
			if err != nil {
				return err
			}
			intermediates := x509.NewCertPool()
			for _, cert := range cs.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			leaf := cs.PeerCertificates[0]
			if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates}); err != nil {
				return fmt.Errorf("while verifying the worker certificate: %w", err)
			}
			if len(leaf.URIs) != 1 || leaf.URIs[0].String() != workerID {
				return fmt.Errorf("the worker certificate has the URIs %v, want only %q", leaf.URIs, workerID)
			}
			return nil
		},
	}
}

// openTunnel opens the CONNECT tunnel through the worker's atunnel at addr to
// port 80 of the actor, the port that atenet-router takes for plain HTTP.
func openTunnel(ctx context.Context, addr string, tlsCfg *tls.Config, ref resources.ActorRef) (net.Conn, error) {
	header := http.Header{atenet.TargetActorHeader: []string{ref.String()}}
	conn, err := ateclient.ConnectActorWithHeaders(ctx, addr, tlsCfg, ref, 80, header, nil)
	if err != nil {
		return nil, fmt.Errorf("while opening the tunnel to %q for %q: %w", addr, ref, err)
	}
	return conn, nil
}

func newGatewayCmd() *cobra.Command {
	var cfg gatewayConfig
	cmd := &cobra.Command{
		Use:   "gateway",
		Short: "Route requests to actors as an ingress router does, and report the hop that failed.",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			g, err := cfg.newGateway()
			if err != nil {
				return err
			}
			server := &http.Server{Addr: cfg.listenAddress, Handler: g, ReadHeaderTimeout: 10 * time.Second}
			slog.Info("gateway: listening", slog.String("address", cfg.listenAddress), slog.String("ateapi", cfg.ateapiAddress))
			return server.ListenAndServe()
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&cfg.listenAddress, "listen", ":8080", "Address the gateway serves plain HTTP on.")
	flags.StringVar(&cfg.ateapiAddress, "ateapi-address", "", "gRPC dial target of ate-api-server. Required.")
	flags.StringVar(&cfg.ateapiCAFile, "ateapi-ca-file", "", "PEM trust bundle that verifies ate-api-server's certificate. Required.")
	flags.StringVar(&cfg.credentialBundle, "credential-bundle", "", "Pod identity credential bundle that the gateway presents at both hops. Required.")
	flags.StringVar(&cfg.workerTrustBundle, "worker-trust-bundle", "", "PEM trust bundle that verifies a worker's certificate. Required.")
	flags.DurationVar(&cfg.connectTimeout, "connect-timeout", 3*time.Second, "Budget for a connection attempt to ate-api-server, and for opening the tunnel to a worker.")
	flags.DurationVar(&cfg.resumeTimeout, "resume-timeout", 2*time.Minute, "Budget for ResumeActor, which waits until a suspended actor runs.")
	return cmd
}
