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

// Package standaloneextproc runs an Envoy and a standalone atenet ext_proc
// server as two Deployments in the system namespace, beside atenet-router and
// under its ServiceAccount. The install stays as it is: the ID of that
// ServiceAccount holds the role ingress_router, and each worker admits it.
// The Pods carry labels of their own, so the Service of atenet-router does
// not select them, and the suite adds the NetworkPolicies that admit them.
//
// The test removes its objects from the system namespace when it ends, and
// the objects of an earlier run when it starts. A run that the go test
// timeout ends leaves them there until the next run.
package standaloneextproc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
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
	serverName = "standalone-extproc"
	envoyName  = "standalone-envoy"
	// unlistedName names a second Envoy and its ServiceAccount, which the
	// server does not list as a caller.
	unlistedName = "standalone-envoy-unlisted"
	// The ports of the two fixtures of internal/e2e/fixtures/standaloneextproc.
	extprocPort = 50051
	envoyPort   = 8080

	pollInterval = time.Second
	pollTimeout  = 90 * time.Second
	// cleanupTimeout bounds each cleanup call.
	cleanupTimeout = 2 * time.Minute
	// refusedStatus is Envoy's status for an ext_proc call that fails: the
	// default of status_on_error.
	refusedStatus = http.StatusInternalServerError
	// capacityBody is in the answer of the server for a pool without room.
	capacityBody = "no worker has room for the actor"
	// parkBudget is the default --parked-request-budget of the server.
	parkBudget = 5 * time.Second
	// drainLine is in the log of the server when its ext_proc drain starts.
	drainLine = "Starting ext_proc drain"
)

// answer is what a gateway returned for one request.
type answer struct {
	status int
	body   string
}

// TestEnvoyCallsStandaloneExtProc checks that Envoy serves a suspended actor
// through a standalone ext_proc server, that the server refuses a gateway
// that it does not list, and that a parked request outlasts Envoy's default
// ext_proc timeout.
//
// The last step stops the server while it holds a parked request. The
// ext_proc drain of the server starts, and the request still gets the answer
// of the server.
func TestEnvoyCallsStandaloneExtProc(t *testing.T) {
	if e2e.IsAgentGateway() {
		t.Skip("the test runs the Envoy image of the install, and this install runs agentgateway")
	}
	ctx := t.Context()
	clients := e2e.GetClients()
	k8s := clients.K8s
	system := e2e.SystemNamespace()
	config, err := ateclient.LoadKubeConfig(e2e.KubeConfig, e2e.KubeContext)
	if err != nil {
		t.Fatalf("loading the kubeconfig: %v", err)
	}

	// A pool of this suite: one worker with room for one actor.
	atespace, templates := e2e.DeploySubstrateFixture(t, ctx, clients, e2e.SubstrateFixtureManifests{
		Pool:     "internal/e2e/fixtures/probe/probe-parking.yaml.tmpl",
		Template: "internal/e2e/fixtures/probe/probe-parking-template.yaml.tmpl",
	}, "standaloneextproc", nil)

	// The server and the listed Envoy run as atenet-router. The second Envoy
	// gets a ServiceAccount of its own.
	routerAccount := e2e.IngressRouterServiceAccount(t, ctx, clients)
	accounts := k8s.CoreV1().ServiceAccounts(system)
	replace(t, "ServiceAccount "+system+"/"+unlistedName, func(ctx context.Context) error {
		return accounts.Delete(ctx, unlistedName, metav1.DeleteOptions{})
	})
	if _, err := accounts.Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: unlistedName}}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the ServiceAccount %s/%s: %v", system, unlistedName, err)
	}
	workers := metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "ate.dev/worker-pool", Operator: metav1.LabelSelectorOpExists}}}
	for _, policy := range []*networkingv1.NetworkPolicy{
		admit(system, serverName+"-to-api", appSelector("ate-api-server"), system, 443, serverName),
		admit(system, serverName+"-callers", appSelector(serverName), system, extprocPort, envoyName, unlistedName),
		admit(atespace, envoyName, workers, system, 443, envoyName),
	} {
		policies := k8s.NetworkingV1().NetworkPolicies(policy.Namespace)
		replace(t, "NetworkPolicy "+policy.Namespace+"/"+policy.Name, func(ctx context.Context) error {
			return policies.Delete(ctx, policy.Name, metav1.DeleteOptions{})
		})
		if _, err := policies.Create(ctx, policy, metav1.CreateOptions{}); err != nil {
			t.Fatalf("creating the NetworkPolicy %s/%s: %v", policy.Namespace, policy.Name, err)
		}
	}
	unlistedID := installdefaults.SPIFFEID(system, unlistedName)
	server := e2e.StandaloneExtproc{
		Namespace: system, Name: serverName, ServiceAccount: routerAccount,
		AllowedCallerIDs: []string{installdefaults.SPIFFEID(system, routerAccount)},
	}
	e2e.DeployStandaloneExtproc(t, ctx, clients, server)
	e2e.DeployEnvoyGateway(t, ctx, clients, e2e.EnvoyGateway{Namespace: system, Name: envoyName, ServiceAccount: routerAccount, Extproc: server})
	e2e.DeployEnvoyGateway(t, ctx, clients, e2e.EnvoyGateway{Namespace: system, Name: unlistedName, ServiceAccount: unlistedName, Extproc: server})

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
		if last, err = requestThrough(ctx, config, k8s, envoyName, actor); err != nil {
			return false, err
		}
		return served(last), nil
	})
	if err != nil {
		t.Fatalf("step 1: no 200 through Envoy in %v, last status %d, last body %q: %v", pollTimeout, last.status, last.body, err)
	}
	wantState("step 1, after the request", ateapi.ActorState_ACTOR_STATE_RUNNING)

	// Step 2. The server refuses a gateway that it does not list. The listed
	// gateway then serves the actor that the test suspended. The synchronous
	// mode leaves no snapshot upload that holds the actor.
	suspend := &ateapi.SuspendActorRequest{Actor: actor, Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}}
	if _, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.SuspendActor, suspend); err != nil {
		t.Fatalf("step 2: SuspendActor(%s): %v", actor.GetName(), err)
	}
	wantState("step 2, after the suspend", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	got, err := requestThrough(ctx, config, k8s, unlistedName, actor)
	if err != nil || got.status != refusedStatus {
		t.Fatalf("step 2: a gateway that the server does not list: status %d, body %q, error %v, want %d", got.status, got.body, err, refusedStatus)
	}
	wantState("step 2, after the refused request", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	// The log of the server names the caller that it refused. That tells a
	// refusal from a server that Envoy did not reach.
	err = wait.PollUntilContextTimeout(ctx, pollInterval, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return serverLogHas(ctx, t, k8s, "Refused ext_proc caller", unlistedID), nil
	})
	if err != nil {
		t.Fatalf("step 2: the log of %s has no line with \"Refused ext_proc caller\" and %s: %v", serverName, unlistedID, err)
	}
	got, err = requestThrough(ctx, config, k8s, envoyName, actor)
	if err != nil || !served(got) {
		t.Fatalf("step 2: a suspended actor through Envoy: status %d, body %q, error %v, want 200 from the actor", got.status, got.body, err)
	}
	wantState("step 2, after the served request", ateapi.ActorState_ACTOR_STATE_RUNNING)

	// Step 3. The actor holds the one worker, so a request for a second actor
	// finds no room. The parking gauge of the server tells a request that it
	// holds from a request that it answers at once.
	waiting := newActor("waiting")
	statusz, err := e2e.NewStatuszClientFor(ctx, system, serverName)
	if err != nil {
		t.Fatalf("step 3: NewStatuszClientFor: %v", err)
	}
	defer statusz.Close()
	// parked sends a request for the second actor and waits until the server
	// holds it. It then calls during, and fails unless the answer is the one
	// of the server for a request that it parked for its budget.
	parked := func(step string, during func()) {
		t.Helper()
		type result struct {
			got answer
			err error
		}
		done := make(chan result, 1)
		start := time.Now()
		go func() {
			got, err := requestThrough(ctx, config, k8s, envoyName, waiting)
			done <- result{got, err}
		}()
		// The server parks the request from its arrival, and a port-forward
		// can take seconds to start. So the poll lasts longer than WaitForCount.
		var early *result
		var gaugeErr error
		held := func(ctx context.Context) (bool, error) {
			select {
			case r := <-done:
				early = &r
				return false, errors.New("the request ended")
			default:
			}
			var parking *e2e.ParkingStatusz
			parking, gaugeErr = statusz.Parking(ctx)
			return gaugeErr == nil && parking.Active >= 1, nil
		}
		err := wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 10*time.Second, true, held)
		if early != nil {
			t.Fatalf("%s: the answer came before the server showed a parked request: status %d, body %q, error %v (last error of the gauge: %v)", step, early.got.status, early.got.body, early.err, gaugeErr)
		}
		if err != nil {
			t.Fatalf("%s: the server shows no parked request in 10 s: %v (last error of the gauge: %v)", step, err, gaugeErr)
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
	pods := k8s.CoreV1().Pods(system)
	selector := metav1.ListOptions{LabelSelector: "app=" + serverName}
	list, err := pods.List(ctx, selector)
	if err != nil || len(list.Items) != 1 {
		t.Fatalf("step 4: %d Pods of %s/%s, error %v, want 1 Pod", len(list.Items), system, serverName, err)
	}
	logCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	stream, err := pods.GetLogs(list.Items[0].Name, &corev1.PodLogOptions{Follow: true}).Stream(logCtx)
	if err != nil {
		t.Fatalf("step 4: following the log of %s/%s: %v", system, list.Items[0].Name, err)
	}
	type podLog struct {
		text string
		err  error
	}
	logged := make(chan podLog, 1)
	go func() {
		defer stream.Close()
		raw, err := io.ReadAll(stream)
		logged <- podLog{string(raw), err}
	}()
	read := false
	t.Cleanup(func() {
		// A failure inside parked ends the test before the read below. The
		// deferred cancel has ended the stream by now.
		if !read {
			t.Logf("log of the server Pod that step 4 deleted:\n%s", (<-logged).text)
		}
	})
	parked("step 4, a parked request at the shutdown of the server", func() {
		if err := pods.DeleteCollection(ctx, metav1.DeleteOptions{}, selector); err != nil {
			t.Fatalf("step 4: deleting the Pods of %s/%s: %v", system, serverName, err)
		}
	})
	deleted := <-logged
	read = true
	drain := strings.Index(deleted.text, drainLine)
	if drain < 0 || strings.LastIndex(deleted.text, capacityBody) < drain {
		t.Fatalf("step 4: want the line %q before the last line with %q in the log of the server (error of the log stream: %v):\n%s", drainLine, capacityBody, deleted.err, deleted.text)
	}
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

// appSelector selects the Pods with the label app=name.
func appSelector(name string) metav1.LabelSelector {
	return metav1.LabelSelector{MatchLabels: map[string]string{"app": name}}
}

// admit returns the NetworkPolicy namespace/name. It admits the Pods of the
// namespace system with one of the app labels from, to the TCP port of the
// Pods that to selects.
func admit(namespace, name string, to metav1.LabelSelector, system string, port int32, from ...string) *networkingv1.NetworkPolicy {
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: to,
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": system}},
					PodSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
						{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: from},
					}},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: ptr.To(corev1.ProtocolTCP), Port: ptr.To(intstr.FromInt32(port))}},
			}},
		},
	}
}

// requestThrough sends GET /whoami for actor through a port-forward to the
// Service of gateway in the system namespace.
func requestThrough(ctx context.Context, config *rest.Config, k8s kubernetes.Interface, gateway string, actor *ateapi.ObjectRef) (answer, error) {
	port, stop, err := portforward.ServicePortForward(ctx, config, k8s, e2e.SystemNamespace(), gateway, envoyPort)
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

// serverLogHas reports whether one log line of a Pod of the server holds each
// of parts.
func serverLogHas(ctx context.Context, t *testing.T, k8s kubernetes.Interface, parts ...string) bool {
	t.Helper()
	pods := k8s.CoreV1().Pods(e2e.SystemNamespace())
	list, err := pods.List(ctx, metav1.ListOptions{LabelSelector: "app=" + serverName})
	if err != nil {
		t.Logf("listing the Pods of %s: %v", serverName, err)
		return false
	}
	for _, pod := range list.Items {
		raw, err := pods.GetLogs(pod.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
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
