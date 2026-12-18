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

// Package byoingress is the suite for an install that names an extra ingress
// router in --ingress-router-extra-spiffe-ids and in
// --atunnel-client-extra-spiffe-ids. It checks that the extra ID holds
// ate-api-server's role ingress_router, and that the worker pod template of
// the counter demo lists it next to atenet-router.
//
// The suite expects the install of .github/scripts/byo-ingress-e2e/install.sh.
// It fails on an install without the two settings, so it lives outside
// internal/e2e/suites. From this checkout, on a new kind cluster:
//
//	.github/scripts/byo-ingress-e2e/install.sh gvisor
//	hack/run-e2e-kind.sh ./internal/e2e/byoingress
package byoingress

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/installdefaults"
)

// The install names extraRouter in both settings and unlistedRouter in
// neither. Both are ServiceAccounts of e2e.RouterClientNamespace, so the
// podidentity signer issues a certificate for each.
const (
	extraRouter    = "extra-router"
	unlistedRouter = "unlisted-router"
)

// TestIngressRouterRole checks that the extra ID holds ate-api-server's role
// ingress_router, and that another ServiceAccount of its namespace does not.
func TestIngressRouterRole(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// No actor has this name, so a resume that passes the permission check
	// holds no worker.
	missing := &ateapi.ObjectRef{Atespace: e2e.SubstrateCounterFixture().Atespace, Name: "byoingress-no-such-actor"}

	for _, tc := range []struct {
		serviceAccount string
		wantList       codes.Code
		wantResume     codes.Code
	}{
		// The permission check runs before the lookup of the actor, so the
		// holder of the role gets NotFound.
		{serviceAccount: extraRouter, wantList: codes.OK, wantResume: codes.NotFound},
		{serviceAccount: unlistedRouter, wantList: codes.PermissionDenied, wantResume: codes.PermissionDenied},
	} {
		t.Run(tc.serviceAccount, func(t *testing.T) {
			t.Parallel()
			id := e2e.RouterClientSPIFFEID(tc.serviceAccount)
			api := apiClient(t, ctx, tc.serviceAccount)

			// The router's health check lists actors across all atespaces.
			_, err := api.ListActors(ctx, &ateapi.ListActorsRequest{})
			if got := status.Code(err); got != tc.wantList {
				t.Errorf("ListActors across all atespaces as %s: got %v, want %v; error: %v", id, got, tc.wantList, err)
			}
			_, err = api.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: missing})
			if got := status.Code(err); got != tc.wantResume {
				t.Errorf("ResumeActor of a missing actor as %s: got %v, want %v; error: %v", id, got, tc.wantResume, err)
			}
		})
	}
}

// TestWorkerClientIDs checks that the worker pod template of the counter demo
// lists the extra ID and atenet-router's ID, and no other, as the clients of
// actor ingress.
func TestWorkerClientIDs(t *testing.T) {
	t.Parallel()
	f := e2e.SubstrateCounterFixture()
	dep, err := e2e.GetClients().K8s.AppsV1().Deployments(f.PoolNamespace).Get(context.Background(), f.PoolName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("getting the worker Deployment %s/%s (%s): %v", f.PoolNamespace, f.PoolName, f.DeployWith, err)
	}
	var got []string
	for _, c := range dep.Spec.Template.Spec.Containers {
		for _, arg := range c.Args {
			if ids, ok := strings.CutPrefix(arg, "--atunnel-client-identity="); ok {
				got = strings.Split(ids, ",")
			}
		}
	}
	want := []string{e2e.RouterClientSPIFFEID(extraRouter), installdefaults.RouterSPIFFEID(e2e.SystemNamespace())}
	slices.Sort(want) // ate-controller sorts the list.
	if !slices.Equal(got, want) {
		t.Errorf("worker pod template of %s/%s lists the clients %q, want %q", f.PoolNamespace, f.PoolName, got, want)
	}
}

// apiClient returns a client that calls ate-api-server over mTLS as
// serviceAccount of e2e.RouterClientNamespace.
func apiClient(t *testing.T, ctx context.Context, serviceAccount string) *ateclient.Client {
	t.Helper()
	cert := e2e.RouterClientCertificate(t, ctx, serviceAccount)
	// RouterTLSConfig trusts the servicedns signer, which also issues
	// ate-api-server's serving certificate.
	tlsCfg, err := e2e.RouterTLSConfig(ctx, &cert)
	if err != nil {
		t.Fatalf("building the TLS config: %v", err)
	}
	tlsCfg.ServerName = installdefaults.APIServiceHost(e2e.SystemNamespace())
	connectCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	// The client still sends a bearer token, but ate-api-server takes the
	// identity from the client certificate first.
	api, err := ateclient.NewClient(connectCtx, e2e.KubeConfig, e2e.KubeContext, "", "", false,
		grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	if err != nil {
		t.Fatalf("ateclient.NewClient: %v", err)
	}
	t.Cleanup(api.Close)
	return api
}
