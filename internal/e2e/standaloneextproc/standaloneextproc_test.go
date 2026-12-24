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

// Package standaloneextproc runs Envoy in a namespace of its own against an
// install whose atenet-router is standalone: the router has no proxy in its
// Pod and serves ext_proc over mTLS. The install names the ID of this
// package's Envoy in the chart values
// atenetRouter.standalone.allowedSPIFFEIDs and
// ateController.atunnelClientIdentity, as
// .github/scripts/standalone-extproc-e2e/install-chart.sh does.
//
// The package is outside internal/e2e/suites: such an install has no router
// proxy, which other suites reach actors through.
// .github/workflows/standalone-extproc-e2e.yaml runs it.
package standaloneextproc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/portforward"
)

const (
	// gatewayNamespace and listedAccount give the ID of the Envoy that the
	// install admits. .github/scripts/standalone-extproc-e2e/install-chart.sh
	// holds the same ID.
	gatewayNamespace = "ate-e2e-standalone-gateway"
	listedAccount    = "envoy"
	// unlistedAccount starts the name of the ServiceAccount of a second
	// Envoy, which the install does not admit.
	unlistedAccount = "envoy-unlisted"
	// envoyPort is the Service port of the fixture
	// internal/e2e/fixtures/standaloneextproc/envoy-gateway.yaml.tmpl.
	envoyPort = 8080
	// workerPort is the HTTPS port of atunnel in a worker Pod.
	workerPort = 443

	pollInterval = time.Second
	pollTimeout  = 90 * time.Second
	// cleanupTimeout bounds each cleanup call.
	cleanupTimeout = 2 * time.Minute
	// refusedStatus is Envoy's status for an ext_proc call that fails: the
	// default of status_on_error.
	refusedStatus = http.StatusInternalServerError
	// parkBudget is the chart default of atenetRouter.requestParking.budget.
	parkBudget = 5 * time.Second
)

// answer is what a gateway returned for one request.
type answer struct {
	status int
	body   string
}

// TestEnvoyCallsStandaloneExtProc checks that an Envoy outside the system
// namespace serves a suspended actor through the standalone router of the
// install, that the router refuses an Envoy that the install does not list,
// and that a parked request outlasts Envoy's default ext_proc timeout.
func TestEnvoyCallsStandaloneExtProc(t *testing.T) {
	ctx := t.Context()
	clients := e2e.GetClients()
	k8s := clients.K8s
	config, err := ateclient.LoadKubeConfig(e2e.KubeConfig, e2e.KubeContext)
	if err != nil {
		t.Fatalf("loading the kubeconfig: %v", err)
	}

	// The test needs an install of its own, so another install fails it.
	router := e2e.ReadStandaloneRouter(t, ctx, clients)
	listedID := installdefaults.SPIFFEID(gatewayNamespace, listedAccount)
	// Each run has an unlisted Envoy of its own name, so the router log of an
	// earlier run does not name it.
	unlisted := fmt.Sprintf("%s-%d", unlistedAccount, time.Now().UnixNano())
	unlistedID := installdefaults.SPIFFEID(gatewayNamespace, unlisted)
	if !slices.Contains(router.AllowedCallerIDs, listedID) || slices.Contains(router.AllowedCallerIDs, unlistedID) {
		t.Fatalf("the router of the install admits the ext_proc callers %q, want %s among them and not %s: set atenetRouter.standalone.allowedSPIFFEIDs", router.AllowedCallerIDs, listedID, unlistedID)
	}

	// A pool of this package: one worker with room for one actor.
	atespace, templates := e2e.DeploySubstrateFixture(t, ctx, clients, e2e.SubstrateFixtureManifests{
		Pool:     "internal/e2e/fixtures/probe/probe-parking.yaml.tmpl",
		Template: "internal/e2e/fixtures/probe/probe-parking-template.yaml.tmpl",
	}, "standaloneextproc", nil)

	replaceNamespace(t, ctx, k8s, gatewayNamespace)
	// The NetworkPolicy of the pool admits only the Pods of atenet-router.
	policy := admitGateway(atespace)
	policies := k8s.NetworkingV1().NetworkPolicies(policy.Namespace)
	replace(t, "NetworkPolicy "+policy.Namespace+"/"+policy.Name, func(ctx context.Context) error {
		return policies.Delete(ctx, policy.Name, metav1.DeleteOptions{})
	})
	if _, err := policies.Create(ctx, policy, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the NetworkPolicy %s/%s: %v", policy.Namespace, policy.Name, err)
	}
	// Each Envoy has the name of its ServiceAccount.
	for _, account := range []string{listedAccount, unlisted} {
		if _, err := k8s.CoreV1().ServiceAccounts(gatewayNamespace).Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: account}}, metav1.CreateOptions{}); err != nil {
			t.Fatalf("creating the ServiceAccount %s/%s: %v", gatewayNamespace, account, err)
		}
		e2e.DeployEnvoyGateway(t, ctx, clients, e2e.EnvoyGateway{Namespace: gatewayNamespace, Name: account, ServiceAccount: account, Router: router})
	}

	// newActor creates an actor, which starts suspended.
	newActor := func(kind string) *ateapi.ObjectRef {
		t.Helper()
		actor := &ateapi.ObjectRef{Atespace: atespace, Name: fmt.Sprintf("%s-%d", kind, time.Now().UnixNano())}
		_, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: actor.GetAtespace(), Name: actor.GetName()},
			ActorTemplate: e2e.TemplateRef(templates[0]),
		}})
		if err != nil {
			t.Fatalf("CreateActor %s/%s: %v", actor.GetAtespace(), actor.GetName(), err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
			defer cancel()
			// The template can go only after its actors. Both calls are
			// best-effort, so that a failed cleanup does not hide the result.
			sync := &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}
			_, _ = clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: actor, Options: sync})
			_, _ = clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: actor})
		})
		return actor
	}
	actor := newActor("served")
	wantState := func(step string, want ateapi.ActorState) {
		t.Helper()
		got, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: actor})
		if err != nil || got.GetStatus().GetState() != want {
			t.Fatalf("%s: actor %s is %v, want %v (GetActor error: %v)", step, actor.GetName(), got.GetStatus().GetState(), want, err)
		}
	}
	// served reports whether the actor answered: the probe names it in /whoami.
	served := func(a answer) bool {
		return a.status == http.StatusOK && strings.Contains(a.body, actor.GetName())
	}

	// Step 1. A NetworkPolicy engine can drop a new Pod for seconds after the
	// policies admit it, so the first request is polled.
	wantState("step 1, before the request", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	var last answer
	err = wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, func(context.Context) (bool, error) {
		var err error
		if last, err = requestThrough(ctx, config, k8s, listedAccount, actor); err != nil {
			return false, err
		}
		return served(last), nil
	})
	if err != nil {
		t.Fatalf("step 1: no 200 through Envoy in %v, last status %d, last body %q: %v", pollTimeout, last.status, last.body, err)
	}
	wantState("step 1, after the request", ateapi.ActorState_ACTOR_STATE_RUNNING)

	// Step 2. The router refuses an Envoy that the install does not list. The
	// listed Envoy then serves the actor that the test suspended. The
	// synchronous mode leaves no snapshot upload that holds the actor.
	suspend := &ateapi.SuspendActorRequest{Actor: actor, Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}}
	if _, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.SuspendActor, suspend); err != nil {
		t.Fatalf("step 2: SuspendActor(%s): %v", actor.GetName(), err)
	}
	wantState("step 2, after the suspend", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	got, err := requestThrough(ctx, config, k8s, unlisted, actor)
	if err != nil || got.status != refusedStatus {
		t.Fatalf("step 2: an Envoy that the install does not list: status %d, body %q, error %v, want %d", got.status, got.body, err, refusedStatus)
	}
	wantState("step 2, after the refused request", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	// The log of the router names the caller that it refused. That tells a
	// refusal from a router that Envoy did not reach.
	err = wait.PollUntilContextTimeout(ctx, pollInterval, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return routerLogHas(ctx, t, k8s, "Refused ext_proc caller", unlistedID), nil
	})
	if err != nil {
		t.Fatalf("step 2: the log of the router has no line with \"Refused ext_proc caller\" and %s: %v", unlistedID, err)
	}
	got, err = requestThrough(ctx, config, k8s, listedAccount, actor)
	if err != nil || !served(got) {
		t.Fatalf("step 2: a suspended actor through Envoy: status %d, body %q, error %v, want 200 from the actor", got.status, got.body, err)
	}
	wantState("step 2, after the served request", ateapi.ActorState_ACTOR_STATE_RUNNING)

	// Step 3. The actor holds the one worker, so a request for a second actor
	// finds no room. The parking gauge of the router tells a request that it
	// holds from a request that it answers at once.
	waiting := newActor("waiting")
	statusz, err := e2e.NewStatuszClient(ctx)
	if err != nil {
		t.Fatalf("step 3: NewStatuszClient: %v", err)
	}
	defer statusz.Close()
	type result struct {
		got answer
		err error
	}
	done := make(chan result, 1)
	start := time.Now()
	go func() {
		got, err := requestThrough(ctx, config, k8s, listedAccount, waiting)
		done <- result{got, err}
	}()
	// The router parks the request from its arrival, and a port-forward can
	// take seconds to start. So the poll lasts longer than WaitForCount.
	var early *result
	var gaugeErr error
	err = wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		select {
		case r := <-done:
			early = &r
			return false, errors.New("the request ended")
		default:
		}
		var parking *e2e.ParkingStatusz
		parking, gaugeErr = statusz.Parking(ctx)
		return gaugeErr == nil && parking.Active >= 1, nil
	})
	if early != nil {
		t.Fatalf("step 3: the answer came before the router showed a parked request: status %d, body %q, error %v (last error of the gauge: %v)", early.got.status, early.got.body, early.err, gaugeErr)
	}
	if err != nil {
		t.Fatalf("step 3: the router shows no parked request in 10 s: %v (last error of the gauge: %v)", err, gaugeErr)
	}
	r := <-done
	if r.err != nil || !e2e.CurrentAtenetDataplane().IsRetryableParkingBudgetExhaustion(r.got.status, r.got.body) {
		t.Fatalf("step 3: status %d, body %q, error %v, want the 503 of a pool without room", r.got.status, r.got.body, r.err)
	}
	if elapsed := time.Since(start); elapsed < parkBudget-time.Second {
		t.Fatalf("step 3: the answer came after %v, so the router did not park the request for %v", elapsed, parkBudget)
	}
	// No step stops the router under a parked request: the --drain-delay=13s
	// of the chart outlasts the 5 s that a request parks.
}

// replaceNamespace creates the namespace name with e2e.NamespaceLabel, after
// it deletes the one that an earlier run left. When the test ends, it deletes
// the namespace, unless the test failed.
func replaceNamespace(t *testing.T, ctx context.Context, k8s kubernetes.Interface, name string) {
	t.Helper()
	namespaces := k8s.CoreV1().Namespaces()
	if err := namespaces.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("deleting the namespace %s of an earlier run: %v", name, err)
	}
	var getErr error
	err := wait.PollUntilContextTimeout(ctx, pollInterval, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
		_, getErr = namespaces.Get(ctx, name, metav1.GetOptions{})
		return apierrors.IsNotFound(getErr), nil
	})
	if err != nil {
		t.Fatalf("waiting for the namespace %s of an earlier run to go: %v (last error of the read: %v)", name, err, getErr)
	}
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{e2e.NamespaceLabel: "true"}}}
	if _, err := namespaces.Create(ctx, namespace, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the namespace %s: %v", name, err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("keeping the namespace %s; the next run replaces it", name)
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		if err := namespaces.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting the namespace %s: %v", name, err)
		}
	})
}

// replace deletes the object what of an earlier run with del, and again when
// the test ends. An object that is not there is not an error.
func replace(t *testing.T, what string, del func(context.Context) error) {
	t.Helper()
	remove := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		if err := del(ctx); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		return nil
	}
	if err := remove(); err != nil {
		t.Fatalf("deleting the %s of an earlier run: %v", what, err)
	}
	t.Cleanup(func() {
		if err := remove(); err != nil {
			t.Errorf("deleting the %s: %v", what, err)
		}
	})
}

// admitGateway returns the NetworkPolicy of the namespace pool that admits
// the Pods of gatewayNamespace to workerPort of the worker Pods.
func admitGateway(pool string) *networkingv1.NetworkPolicy {
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: pool, Name: "standalone-gateway"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "ate.dev/worker-pool", Operator: metav1.LabelSelectorOpExists}}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": gatewayNamespace}},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: ptr.To(corev1.ProtocolTCP), Port: ptr.To(intstr.FromInt32(workerPort))}},
			}},
		},
	}
}

// requestThrough sends GET /whoami for actor through a port-forward to the
// Service of gateway in gatewayNamespace.
func requestThrough(ctx context.Context, config *rest.Config, k8s kubernetes.Interface, gateway string, actor *ateapi.ObjectRef) (answer, error) {
	port, stop, err := portforward.ServicePortForward(ctx, config, k8s, gatewayNamespace, gateway, envoyPort)
	if err != nil {
		return answer{}, fmt.Errorf("while port-forwarding to the Service %s: %w", gateway, err)
	}
	defer stop()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/whoami", port), nil)
	if err != nil {
		return answer{}, fmt.Errorf("while building the request: %w", err)
	}
	req.Header.Set(atenet.TargetActorHeader, actor.GetAtespace()+"/"+actor.GetName())
	// Each request has its own port-forward.
	client := &http.Client{Timeout: 3 * time.Minute, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		return answer{}, fmt.Errorf("while sending the request through gateway %q: %w", gateway, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return answer{}, fmt.Errorf("while reading the answer of gateway %q: %w", gateway, err)
	}
	return answer{resp.StatusCode, strings.TrimSpace(string(body))}, nil
}

// routerLogHas reports whether one log line of a Pod of the router holds each
// of parts.
func routerLogHas(ctx context.Context, t *testing.T, k8s kubernetes.Interface, parts ...string) bool {
	t.Helper()
	pods := k8s.CoreV1().Pods(e2e.SystemNamespace())
	list, err := pods.List(ctx, metav1.ListOptions{LabelSelector: "app=atenet-router"})
	if err != nil {
		t.Logf("listing the Pods of the router: %v", err)
		return false
	}
	for _, pod := range list.Items {
		raw, err := pods.GetLogs(pod.Name, &corev1.PodLogOptions{Container: "atenet-router"}).DoRaw(ctx)
		if err != nil {
			t.Logf("reading the log of %s: %v", pod.Name, err)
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
