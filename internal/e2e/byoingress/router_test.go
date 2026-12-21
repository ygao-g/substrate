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

// Package byoingress is the suite for an install without atenet-router. It
// runs atenet-router from the product manifest in another namespace, under
// another name and ServiceAccount, and checks that this router serves an
// actor.
//
// The suite expects an install that names the ServiceAccount byo-router of
// the namespace ate-e2e-byo-router in --ingress-router-extra-spiffe-ids and
// in --atunnel-client-spiffe-id. It fails on any other install, so it lives
// outside internal/e2e/suites.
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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
)

const (
	// routerName names the Deployment, the Service and the ServiceAccount of
	// the router in routerNamespace.
	routerNamespace = "ate-e2e-byo-router"
	routerName      = "byo-router"

	counterBody  = "preserved memory count:"
	pollInterval = time.Second
	pollTimeout  = 90 * time.Second
)

// TestRouterInAnotherNamespaceServesActor runs a copy of atenet-router as the
// ingress router of an install without atenet-router. It checks that the copy
// serves an actor and resumes a suspended one.
func TestRouterInAnotherNamespaceServesActor(t *testing.T) {
	ctx := t.Context()
	clients := e2e.GetClients()
	k8s := clients.K8s
	f := e2e.SubstrateCounterFixture()

	if e2e.IngressRouterNamespace() != routerNamespace || e2e.IngressRouterService() != routerName {
		t.Fatalf("set %s=%s and %s=%s", e2e.IngressRouterNamespaceEnv, routerNamespace, e2e.IngressRouterServiceEnv, routerName)
	}

	// The test leaves the namespace and the NetworkPolicy in each case: a
	// later step sends more tests through the router copy. The next run
	// deletes both at its start.
	newRouterNamespace(t, ctx, k8s)
	t.Cleanup(func() {
		if t.Failed() {
			logRouterPods(t, k8s)
		}
	})
	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: routerName}}
	if _, err := k8s.CoreV1().ServiceAccounts(routerNamespace).Create(ctx, account, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the ServiceAccount %s/%s: %v", routerNamespace, routerName, err)
	}
	policies := k8s.NetworkingV1().NetworkPolicies(f.PoolNamespace)
	if err := policies.Delete(ctx, e2e.IngressRouterPolicyName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("deleting the NetworkPolicy %s/%s of an earlier run: %v", f.PoolNamespace, e2e.IngressRouterPolicyName, err)
	}
	if _, err := policies.Create(ctx, e2e.IngressRouterPolicy(f.PoolNamespace, routerNamespace), metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the NetworkPolicy %s/%s: %v", f.PoolNamespace, e2e.IngressRouterPolicyName, err)
	}
	e2e.DeployIngressRouter(t, ctx, clients, e2e.IngressRouter{Namespace: routerNamespace, Name: routerName, ServiceAccount: routerName})

	name := fmt.Sprintf("byo-router-%d", time.Now().UnixNano())
	actor := &ateapi.ObjectRef{Atespace: f.Atespace, Name: name}
	_, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: f.Atespace, Name: name},
		ActorTemplate: &ateapi.ObjectRef{Atespace: f.Atespace, Name: f.Name},
	}})
	if err != nil {
		t.Fatalf("CreateActor %s/%s from %s/%s: %v (deploy the fixture with %s)", f.Atespace, name, f.Atespace, f.Name, err, f.DeployWith)
	}
	t.Cleanup(func() {
		_, _ = clients.SubstrateAPI.SuspendActor(context.Background(), &ateapi.SuspendActorRequest{Actor: actor})
		_, _ = clients.SubstrateAPI.DeleteActor(context.Background(), &ateapi.DeleteActorRequest{Actor: actor})
	})

	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rc.Close()
	ref := resources.ActorRef{Atespace: f.Atespace, Name: name}
	// get sends GET / for the actor through the router copy.
	get := func() (int, string, error) {
		resp, err := rc.Get(ctx, ref, "/")
		if err != nil {
			return 0, "", err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body), err
	}
	wantState := func(step string, want ateapi.ActorState) {
		t.Helper()
		got, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: actor})
		if err != nil || got.GetStatus().GetState() != want {
			t.Fatalf("%s: actor %s is %v, want %v (GetActor error: %v)", step, ref, got.GetStatus().GetState(), want, err)
		}
	}

	// A NetworkPolicy engine can drop the router copy for seconds after the
	// policies admit it, so the first request is polled.
	errNoRole := errors.New("status 403")
	var lastStatus int
	var lastErr error
	err = wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, func(context.Context) (bool, error) {
		status, body, err := get()
		if err != nil {
			lastErr = err
			return false, nil
		}
		lastStatus = status
		if status == http.StatusForbidden {
			return false, errNoRole
		}
		return status == http.StatusOK && strings.Contains(body, counterBody), nil
	})
	if errors.Is(err, errNoRole) {
		t.Fatal("status 403 through the router copy: its ID lacks the role ingress_router")
	}
	if err != nil {
		t.Fatalf("no 200 through the router copy in %v, last status %d, last error %v", pollTimeout, lastStatus, lastErr)
	}

	// A synchronous suspend leaves no snapshot upload that holds the actor.
	suspend := &ateapi.SuspendActorRequest{Actor: actor, Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}}
	if _, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.SuspendActor, suspend); err != nil {
		t.Fatalf("SuspendActor(%s): %v", ref, err)
	}
	wantState("after the suspend", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	status, body, err := get()
	if err != nil || status != http.StatusOK || !strings.Contains(body, counterBody) {
		t.Fatalf("a suspended actor through the router copy: status %d, body %q, error %v, want 200 with %q", status, body, err, counterBody)
	}
	wantState("after the request to the suspended actor", ateapi.ActorState_ACTOR_STATE_RUNNING)
}

// newRouterNamespace deletes routerNamespace of an earlier run, waits until
// it is gone, and creates it with the label that opens ate-api-server to it.
func newRouterNamespace(t *testing.T, ctx context.Context, k8s kubernetes.Interface) {
	t.Helper()
	namespaces := k8s.CoreV1().Namespaces()
	_ = namespaces.Delete(ctx, routerNamespace, metav1.DeleteOptions{})
	err := wait.PollUntilContextTimeout(ctx, pollInterval, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
		_, err := namespaces.Get(ctx, routerNamespace, metav1.GetOptions{})
		return apierrors.IsNotFound(err), nil
	})
	if err != nil {
		t.Fatalf("waiting for the namespace %s of an earlier run to go: %v", routerNamespace, err)
	}
	labels := map[string]string{e2e.NamespaceLabel: "true", "ate.dev/api-access": "true"}
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: routerNamespace, Labels: labels}}
	if _, err := namespaces.Create(ctx, namespace, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the namespace %s: %v", routerNamespace, err)
	}
}

// logRouterPods prints the last log lines of each pod of routerNamespace.
func logRouterPods(t *testing.T, k8s kubernetes.Interface) {
	t.Helper()
	ctx := context.Background()
	pods := k8s.CoreV1().Pods(routerNamespace)
	list, err := pods.List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Logf("listing the pods of %s: %v", routerNamespace, err)
		return
	}
	for _, pod := range list.Items {
		for _, container := range pod.Spec.Containers {
			raw, err := pods.GetLogs(pod.Name, &corev1.PodLogOptions{Container: container.Name, TailLines: ptr.To(int64(40))}).DoRaw(ctx)
			if err != nil {
				t.Logf("reading the log of %s/%s, container %s: %v", routerNamespace, pod.Name, container.Name, err)
				continue
			}
			t.Logf("log of %s/%s, container %s:\n%s", routerNamespace, pod.Name, container.Name, raw)
		}
	}
}
