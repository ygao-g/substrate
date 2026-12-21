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

package byoingress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/installdefaults"
)

// The standalone ext_proc server runs in a namespace of its own, as a
// ServiceAccount with the name of its Deployment. The install gives its pod
// identity the role ingress_router.
const (
	extprocNamespace = "ate-e2e-byo-extproc"
	extprocName      = "standalone-extproc"
)

// TestEnvoyCallsStandaloneExtProc runs an Envoy gateway and a standalone
// atenet ext_proc server as two Pods with two identities, in place of
// atenet-router. The server holds the role ingress_router, and the workers
// admit the gateway. It checks that Envoy serves a suspended actor, that the
// server refuses a gateway that it does not list, and that a parked request
// outlasts Envoy's default ext_proc timeout.
//
// The last step stops the server while it holds a parked request. The
// ext_proc drain of the server starts, and the request still gets the answer
// of the server.
//
// The file name sorts before router_test.go on purpose:
// TestProductRouterServesActor leaves the namespace for the next workflow
// step, so it runs last.
func TestEnvoyCallsStandaloneExtProc(t *testing.T) {
	const (
		envoyName    = "envoy-gateway"
		unlistedName = "envoy-gateway-unlisted"
		// refusedStatus is Envoy's status for an ext_proc call that fails: the
		// default of status_on_error.
		refusedStatus = http.StatusInternalServerError
		// capacityBody is in the answer of the server for a pool without room.
		capacityBody = "no worker has room for the actor"
		// parkBudget is the default --parked-request-budget of the server.
		parkBudget = 5 * time.Second
		// drainLine is in the log of the server when its ext_proc drain starts.
		drainLine = "Starting ext_proc drain"
		// maxFillers is more than the workers of each counter pool.
		maxFillers = 6
	)
	ctx := t.Context()
	clients := e2e.GetClients()
	k8s := clients.K8s
	f := e2e.SubstrateCounterFixture()
	config, err := ateclient.LoadKubeConfig(e2e.KubeConfig, e2e.KubeContext)
	if err != nil {
		t.Fatalf("loading the kubeconfig: %v", err)
	}

	// The starting state, also after an earlier run: no NetworkPolicy of this
	// suite, and two new namespaces.
	policies := k8s.NetworkingV1().NetworkPolicies(f.PoolNamespace)
	deletePolicy := func() {
		_ = policies.Delete(context.Background(), e2e.IngressRouterPolicyName, metav1.DeleteOptions{})
	}
	deletePolicy()
	t.Cleanup(deletePolicy)
	// Only the server calls ate-api-server, so only its namespace gets the
	// label that admits it there.
	newNamespace(t, ctx, k8s, gatewayNamespace, map[string]string{e2e.NamespaceLabel: "true"})
	newNamespace(t, ctx, k8s, extprocNamespace, map[string]string{e2e.NamespaceLabel: "true", "ate.dev/api-access": "true"})
	t.Cleanup(func() {
		for _, namespace := range []string{gatewayNamespace, extprocNamespace} {
			if t.Failed() {
				logPods(t, k8s, namespace)
				continue
			}
			_ = k8s.CoreV1().Namespaces().Delete(context.Background(), namespace, metav1.DeleteOptions{})
		}
	})
	// The install names gatewayListed as the one client of the workers, so
	// Envoy runs as it. The install also gives that ID the role, which Envoy
	// cannot use: its namespace has no path to ate-api-server.
	newAccount := func(namespace, name string) {
		t.Helper()
		account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if _, err := k8s.CoreV1().ServiceAccounts(namespace).Create(ctx, account, metav1.CreateOptions{}); err != nil {
			t.Fatalf("creating the ServiceAccount %s/%s: %v", namespace, name, err)
		}
	}
	newAccount(extprocNamespace, extprocName)
	newAccount(gatewayNamespace, gatewayListed)
	newAccount(gatewayNamespace, gatewayUnlisted)
	if _, err := policies.Create(ctx, e2e.IngressRouterPolicy(f.PoolNamespace, gatewayNamespace), metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the NetworkPolicy %s/%s: %v", f.PoolNamespace, e2e.IngressRouterPolicyName, err)
	}
	unlistedID := installdefaults.SPIFFEID(gatewayNamespace, gatewayUnlisted)
	server := e2e.StandaloneExtproc{
		Namespace: extprocNamespace, Name: extprocName, ServiceAccount: extprocName,
		AllowedCallerIDs: []string{installdefaults.SPIFFEID(gatewayNamespace, gatewayListed)},
	}
	e2e.DeployStandaloneExtproc(t, ctx, clients, server)
	e2e.DeployEnvoyGateway(t, ctx, clients, e2e.EnvoyGateway{Namespace: gatewayNamespace, Name: envoyName, ServiceAccount: gatewayListed, Extproc: server})
	e2e.DeployEnvoyGateway(t, ctx, clients, e2e.EnvoyGateway{Namespace: gatewayNamespace, Name: unlistedName, ServiceAccount: gatewayUnlisted, Extproc: server})

	// newActor creates a counter actor, which starts suspended.
	newActor := func(kind string) *ateapi.ObjectRef {
		t.Helper()
		actor := &ateapi.ObjectRef{Atespace: f.Atespace, Name: fmt.Sprintf("byo-extproc-%s-%d", kind, time.Now().UnixNano())}
		_, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: actor.GetAtespace(), Name: actor.GetName()},
			ActorTemplate: &ateapi.ObjectRef{Atespace: f.Atespace, Name: f.Name},
		}})
		if err != nil {
			t.Fatalf("CreateActor %s/%s from %s/%s: %v (deploy the fixture with %s)", actor.GetAtespace(), actor.GetName(), f.Atespace, f.Name, err, f.DeployWith)
		}
		t.Cleanup(func() {
			// A synchronous suspend frees the worker before the next test.
			sync := &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}
			_, _ = clients.SubstrateAPI.SuspendActor(context.Background(), &ateapi.SuspendActorRequest{Actor: actor, Options: sync})
			_, _ = clients.SubstrateAPI.DeleteActor(context.Background(), &ateapi.DeleteActorRequest{Actor: actor})
		})
		return actor
	}
	actor := newActor("served")
	target := actor.GetAtespace() + "/" + actor.GetName()
	wantState := func(step string, want ateapi.ActorState) {
		t.Helper()
		got, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: actor})
		if err != nil || got.GetStatus().GetState() != want {
			t.Fatalf("%s: actor %s is %v, want %v (GetActor error: %v)", step, target, got.GetStatus().GetState(), want, err)
		}
	}

	// suspend suspends the actor. The synchronous mode leaves no snapshot
	// upload that holds the actor.
	suspend := func(step string) {
		t.Helper()
		req := &ateapi.SuspendActorRequest{Actor: actor, Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}}
		if _, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.SuspendActor, req); err != nil {
			t.Fatalf("%s: SuspendActor(%s): %v", step, target, err)
		}
		wantState(step+", after the suspend", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	}

	// Step 1. A NetworkPolicy engine can drop a new Pod for seconds after the
	// policies admit it, so the first request is polled.
	wantState("step 1, before the request", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	errNoRole := errors.New("status 403")
	var last answer
	err = wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, func(context.Context) (bool, error) {
		var err error
		if last, err = requestThrough(ctx, config, k8s, envoyName, target); err != nil {
			return false, err
		}
		if last.status == http.StatusForbidden {
			return false, errNoRole
		}
		return last.kind() == served, nil
	})
	if errors.Is(err, errNoRole) {
		t.Fatalf("step 1: status 403 through Envoy, body %q: the ID of the standalone server lacks the role ingress_router", last.body)
	}
	if err != nil {
		t.Fatalf("step 1: no 200 through Envoy in %v, last status %d, last body %q: %v", pollTimeout, last.status, last.body, err)
	}
	wantState("step 1, after the request", ateapi.ActorState_ACTOR_STATE_RUNNING)

	// Step 2. The server refuses a gateway that it does not list. The listed
	// gateway then serves the actor that the test suspended.
	suspend("step 2")
	got, err := requestThrough(ctx, config, k8s, unlistedName, target)
	if err != nil || got.status != refusedStatus {
		t.Fatalf("step 2: a gateway that the server does not list: status %d, body %q, error %v, want %d", got.status, got.body, err, refusedStatus)
	}
	wantState("step 2, after the request", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	// The log of the server names the caller that it refused. That tells a
	// refusal from a server that Envoy did not reach.
	err = wait.PollUntilContextTimeout(ctx, pollInterval, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return serverLogHas(ctx, t, extprocName, "Refused ext_proc caller", unlistedID), nil
	})
	if err != nil {
		t.Fatalf("step 2: the log of %s has no line with \"Refused ext_proc caller\" and %s: %v", extprocName, unlistedID, err)
	}
	got, err = requestThrough(ctx, config, k8s, envoyName, target)
	if err != nil || got.kind() != served {
		t.Fatalf("step 2: a suspended actor through Envoy: status %d, body %q, error %v, want %s", got.status, got.body, err, served)
	}
	wantState("step 2, after the served request", ateapi.ActorState_ACTOR_STATE_RUNNING)

	// Step 3. Suspend the actor and fill the pool: resume new actors until no
	// worker has room.
	suspend("step 3")
	full := false
	for i := 0; i < maxFillers && !full; i++ {
		filler := newActor("filler")
		_, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.ResumeActor, &ateapi.ResumeActorRequest{Actor: filler})
		switch status.Code(err) {
		case codes.OK:
		case codes.ResourceExhausted:
			full = true
		default:
			t.Fatalf("step 3: ResumeActor(%s/%s): %v", filler.GetAtespace(), filler.GetName(), err)
		}
	}
	if !full {
		t.Fatalf("step 3: the pool %s/%s has room after %d running actors", f.PoolNamespace, f.PoolName, maxFillers)
	}
	// The parking gauge of the server tells a request that it holds from a
	// request that it answers at once.
	statusz, err := e2e.NewStatuszClientFor(ctx, extprocNamespace, extprocName)
	if err != nil {
		t.Fatalf("step 3: NewStatuszClientFor: %v", err)
	}
	defer statusz.Close()
	// parked sends a request for the actor and waits until the server holds
	// it. It then calls during, and fails unless the answer is the one of the
	// server for a request that it parked for its budget.
	parked := func(step string, during func()) {
		t.Helper()
		type result struct {
			got answer
			err error
		}
		done := make(chan result, 1)
		start := time.Now()
		go func() {
			got, err := requestThrough(ctx, config, k8s, envoyName, target)
			done <- result{got, err}
		}()
		// The server parks the request from its arrival, and a port-forward
		// can take seconds to start. So the poll lasts longer than WaitForCount.
		var early *result
		held := func(ctx context.Context) (bool, error) {
			select {
			case r := <-done:
				early = &r
				return false, errors.New("the request ended")
			default:
			}
			parking, err := statusz.Parking(ctx)
			return err == nil && parking.Active >= 1, nil
		}
		err := wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 10*time.Second, true, held)
		if early != nil {
			t.Fatalf("%s: the answer came before the server showed a parked request: status %d, body %q, error %v", step, early.got.status, early.got.body, early.err)
		}
		if err != nil {
			t.Fatalf("%s: the server shows no parked request in 10 s: %v", step, err)
		}
		during()
		r := <-done
		if r.err != nil || r.got.status != http.StatusServiceUnavailable || !strings.Contains(r.got.body, capacityBody) {
			t.Fatalf("%s: status %d, body %q, error %v, want 503 with %q", step, r.got.status, r.got.body, r.err, capacityBody)
		}
		if elapsed := time.Since(start); elapsed < parkBudget-time.Second {
			t.Fatalf("%s: the answer came after %v, so the server did not park the request for %v", step, elapsed, parkBudget)
		}
	}
	parked("step 3, a parked request", func() {})

	// Step 4. The server stops while it holds a parked request. Its log tells
	// whether its ext_proc drain started before the answer. The log stream
	// ends when the server exits.
	pods := k8s.CoreV1().Pods(extprocNamespace)
	selector := metav1.ListOptions{LabelSelector: "app=" + extprocName}
	list, err := pods.List(ctx, selector)
	if err != nil || len(list.Items) != 1 {
		t.Fatalf("step 4: %d Pods of %s/%s, error %v, want 1 Pod", len(list.Items), extprocNamespace, extprocName, err)
	}
	logCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	stream, err := pods.GetLogs(list.Items[0].Name, &corev1.PodLogOptions{Follow: true}).Stream(logCtx)
	if err != nil {
		t.Fatalf("step 4: following the log of %s/%s: %v", extprocNamespace, list.Items[0].Name, err)
	}
	logged := make(chan string, 1)
	go func() {
		defer stream.Close()
		raw, _ := io.ReadAll(stream)
		logged <- string(raw)
	}()
	parked("step 4, a parked request at the shutdown of the server", func() {
		if err := pods.DeleteCollection(ctx, metav1.DeleteOptions{}, selector); err != nil {
			t.Fatalf("step 4: deleting the Pods of %s/%s: %v", extprocNamespace, extprocName, err)
		}
	})
	serverLog := <-logged
	drain := strings.Index(serverLog, drainLine)
	if drain < 0 || strings.LastIndex(serverLog, capacityBody) < drain {
		t.Fatalf("step 4: want the line %q before the last line with %q in the log of the server:\n%s", drainLine, capacityBody, serverLog)
	}
}

// serverLogHas reports whether one log line of a Pod with the label app=name
// in extprocNamespace holds each of parts.
func serverLogHas(ctx context.Context, t *testing.T, name string, parts ...string) bool {
	t.Helper()
	pods := e2e.GetClients().K8s.CoreV1().Pods(extprocNamespace)
	list, err := pods.List(ctx, metav1.ListOptions{LabelSelector: "app=" + name})
	if err != nil {
		t.Logf("listing the Pods of %s/%s: %v", extprocNamespace, name, err)
		return false
	}
	for _, pod := range list.Items {
		raw, err := pods.GetLogs(pod.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
		if err != nil {
			t.Logf("reading the log of %s/%s: %v", extprocNamespace, pod.Name, err)
			continue
		}
	lines:
		for line := range strings.SplitSeq(string(raw), "\n") {
			for _, part := range parts {
				if !strings.Contains(line, part) {
					continue lines
				}
			}
			return true
		}
	}
	return false
}
