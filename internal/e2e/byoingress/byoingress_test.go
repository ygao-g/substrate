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
// runs an ingress router of its own, testserver's gateway, in another
// namespace. It checks that the gateway reaches an actor, and that each
// missing piece refuses it.
//
// TestEnvoyCallsStandaloneExtProc runs an Envoy in that namespace and a
// standalone atenet ext_proc server in a second one.
//
// The suite expects the install of .github/scripts/byo-ingress-e2e/install.sh.
// It fails on any other install, so it lives outside internal/e2e/suites.
// TestProductRouterServesActor runs a copy of atenet-router in the same
// namespace. It needs the two variables that name the router copy. From this
// checkout, on a new kind cluster:
//
//	.github/scripts/byo-ingress-e2e/install.sh gvisor
//	E2E_INGRESS_ROUTER_NAMESPACE=ate-e2e-byo-gateway E2E_INGRESS_ROUTER_SERVICE=byo-router hack/run-e2e-kind.sh ./internal/e2e/byoingress
package byoingress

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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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

// The install names the pod identities of two ServiceAccounts of
// gatewayNamespace: gatewayListed in both settings, and gatewayRoleOnly in the
// role setting alone. gatewayUnlisted is in neither.
const (
	gatewayNamespace = "ate-e2e-byo-gateway"
	gatewayListed    = "gateway"
	gatewayRoleOnly  = "gateway-role-only"
	gatewayUnlisted  = "gateway-unlisted"
	gatewayPort      = 8080

	pollInterval = time.Second
	pollTimeout  = 90 * time.Second

	// The names of answers, as answer.kind gives them. workerClosed is the
	// answer while the NetworkPolicy of the pool drops the gateway.
	served       = "200 with the body of the counter"
	workerClosed = "hop 2 timeout"
)

// apiClosed holds the answers while ate-api-server's NetworkPolicy drops the gateway.
var apiClosed = []string{"hop 1 DeadlineExceeded", "hop 1 Unavailable"}

// answer is what a gateway returned for one request. failedHop and
// gatewayError are the two headers of testserver's gateway for a failed hop.
type answer struct {
	status       int
	failedHop    string
	gatewayError string
	body         string
}

// kind names an answer as served, or by its failed hop and error.
func (a answer) kind() string {
	if a.status == http.StatusOK && strings.Contains(a.body, "preserved memory count:") {
		return served
	}
	return "hop " + a.failedHop + " " + a.gatewayError
}

// TestGatewayInAnotherNamespaceReachesActor adds the pieces that an ingress
// router of another namespace needs, one in each step. Before a piece is
// there, the gateway reports the hop that refused it.
func TestGatewayInAnotherNamespaceReachesActor(t *testing.T) {
	ctx := t.Context()
	clients := e2e.GetClients()
	k8s := clients.K8s
	f := e2e.SubstrateCounterFixture()
	config, err := ateclient.LoadKubeConfig(e2e.KubeConfig, e2e.KubeContext)
	if err != nil {
		t.Fatalf("loading the kubeconfig: %v", err)
	}

	// The starting state, also after an earlier run: no NetworkPolicy of this
	// test, and a new namespace. A failed delete shows in the wait or in step 3.
	policies := k8s.NetworkingV1().NetworkPolicies(f.PoolNamespace)
	namespaces := k8s.CoreV1().Namespaces()
	deletePolicy := func() { _ = policies.Delete(context.Background(), e2e.IngressRouterPolicyName, metav1.DeleteOptions{}) }
	deleteNamespace := func() { _ = namespaces.Delete(context.Background(), gatewayNamespace, metav1.DeleteOptions{}) }
	deletePolicy()
	t.Cleanup(deletePolicy)
	// The e2e label lets hack/cleanup-e2e.sh remove the namespace.
	newNamespace(t, ctx, k8s, gatewayNamespace, map[string]string{e2e.NamespaceLabel: "true"})
	// A failed test prints the gateway logs, which say why a hop failed. It
	// keeps the namespace until the next test or the next run replaces it.
	t.Cleanup(func() {
		if t.Failed() {
			logPods(t, k8s, gatewayNamespace)
			return
		}
		deleteNamespace()
	})
	for _, name := range []string{gatewayListed, gatewayRoleOnly, gatewayUnlisted} {
		account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if _, err := k8s.CoreV1().ServiceAccounts(gatewayNamespace).Create(ctx, account, metav1.CreateOptions{}); err != nil {
			t.Fatalf("creating the ServiceAccount %s/%s: %v", gatewayNamespace, name, err)
		}
		e2e.DeployServerPod(t, ctx, gatewayPod(name))
	}

	// A change of the workers' client ID rolls the pool and crashes the actors that
	// run then, so the test makes its own actor after the install.
	actor := &ateapi.ObjectRef{Atespace: f.Atespace, Name: fmt.Sprintf("byo-ingress-%d", time.Now().UnixNano())}
	target := actor.GetAtespace() + "/" + actor.GetName()
	_, err = clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: actor.GetAtespace(), Name: actor.GetName()},
		ActorTemplate: &ateapi.ObjectRef{Atespace: f.Atespace, Name: f.Name},
	}})
	if err != nil {
		t.Fatalf("CreateActor %s from %s/%s: %v (deploy the fixture with %s)", target, f.Atespace, f.Name, err, f.DeployWith)
	}
	t.Cleanup(func() {
		_, _ = clients.SubstrateAPI.SuspendActor(context.Background(), &ateapi.SuspendActorRequest{Actor: actor})
		_, _ = clients.SubstrateAPI.DeleteActor(context.Background(), &ateapi.DeleteActorRequest{Actor: actor})
	})

	// expect sends a request through gateway and fails unless the answer is
	// one of want. It asks again, up to pollTimeout, while the answer is one of
	// earlier: a NetworkPolicy engine can keep the earlier state for seconds.
	expect := func(step, gateway string, want []string, earlier ...string) {
		t.Helper()
		var got answer
		tries := 0
		err := wait.PollUntilContextTimeout(ctx, pollInterval, pollTimeout, true, func(context.Context) (bool, error) {
			tries++
			var err error
			if got, err = requestThrough(ctx, config, k8s, gateway, target); err != nil || slices.Contains(want, got.kind()) {
				return err == nil, err
			}
			if !slices.Contains(earlier, got.kind()) {
				return false, errors.New("the answer is not one of the earlier state")
			}
			return false, nil
		})
		if err != nil {
			t.Fatalf("%s: gateway %q: want %s; got %+v on try %d: %v", step, gateway, strings.Join(want, " or "), got, tries, err)
		}
		t.Logf("%s passed: gateway %q: %s on try %d: %+v", step, gateway, got.kind(), tries, got)
	}
	wantState := func(step string, want ateapi.ActorState) {
		t.Helper()
		got, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: actor})
		if err != nil || got.GetStatus().GetState() != want {
			t.Fatalf("%s: actor %s is %v, want %v (GetActor error: %v)", step, target, got.GetStatus().GetState(), want, err)
		}
		t.Logf("%s passed: actor %s is %v", step, target, want)
	}

	expect("step 1, no label on the gateway namespace", gatewayListed, apiClosed)

	label := []byte(`{"metadata":{"labels":{"ate.dev/api-access":"true"}}}`)
	if _, err := namespaces.Patch(ctx, gatewayNamespace, types.MergePatchType, label, metav1.PatchOptions{}); err != nil {
		t.Fatalf("step 2: setting the label ate.dev/api-access on the namespace %s: %v", gatewayNamespace, err)
	}
	expect("step 2, a gateway without the role", gatewayUnlisted, []string{"hop 1 PermissionDenied"}, apiClosed...)

	expect("step 3, no NetworkPolicy in the pool namespace", gatewayListed, []string{workerClosed}, apiClosed...)
	wantState("step 3", ateapi.ActorState_ACTOR_STATE_RUNNING)

	if _, err := policies.Create(ctx, e2e.IngressRouterPolicy(f.PoolNamespace, gatewayNamespace), metav1.CreateOptions{}); err != nil {
		t.Fatalf("step 4: creating the NetworkPolicy %s/%s: %v", f.PoolNamespace, e2e.IngressRouterPolicyName, err)
	}
	expect("step 4, each piece is there", gatewayListed, []string{served}, workerClosed)

	// A synchronous suspend leaves no snapshot upload that holds the actor.
	suspend := &ateapi.SuspendActorRequest{Actor: actor, Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}}
	if _, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.SuspendActor, suspend); err != nil {
		t.Fatalf("step 5: SuspendActor(%s): %v", target, err)
	}
	wantState("step 5, after the suspend", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	expect("step 5, a suspended actor", gatewayListed, []string{served})
	wantState("step 5, after the request", ateapi.ActorState_ACTOR_STATE_RUNNING)

	expect("step 6, a gateway that is not the workers' client", gatewayRoleOnly, []string{"hop 2 rejected"}, workerClosed)
}

// requestThrough sends GET / for the actor target through a port-forward to
// the Service of gateway.
func requestThrough(ctx context.Context, config *rest.Config, k8s kubernetes.Interface, gateway, target string) (answer, error) {
	port, stop, err := portforward.ServicePortForward(ctx, config, k8s, gatewayNamespace, gateway, gatewayPort)
	if err != nil {
		return answer{}, fmt.Errorf("while port-forwarding to the Service %s/%s: %w", gatewayNamespace, gateway, err)
	}
	defer stop()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/", port), nil)
	if err != nil {
		return answer{}, fmt.Errorf("while building the request: %w", err)
	}
	req.Header.Set(atenet.TargetActorHeader, target)
	// The gateway gives a resume two minutes. Each request has its own port-forward.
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
	return answer{resp.StatusCode, resp.Header.Get("X-Gateway-Failed-Hop"), resp.Header.Get("X-Gateway-Error"), strings.TrimSpace(string(body))}, nil
}

// gatewayPod returns testserver's gateway as the ServiceAccount name, with the
// pod identity credentials and the two trust bundles that atenet-router mounts.
func gatewayPod(name string) e2e.ServerPod {
	const identityDir, apiCADir = "/run/podidentity.podcert.ate.dev", "/run/servicedns-ca"
	const podIdentity = "podidentity.podcert.ate.dev/identity"
	trustBundle := func(signer string) corev1.VolumeProjection {
		return corev1.VolumeProjection{ClusterTrustBundle: &corev1.ClusterTrustBundleProjection{
			SignerName: ptr.To(signer), Path: "trust-bundle.pem",
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"podcert.ate.dev/canarying": "live"}},
		}}
	}
	podCertificate := corev1.VolumeProjection{PodCertificate: &corev1.PodCertificateProjection{SignerName: podIdentity, KeyType: "ECDSAP256", CredentialBundlePath: "credential-bundle.pem"}}
	projected := func(sources ...corev1.VolumeProjection) corev1.VolumeSource {
		return corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: sources}}
	}
	return e2e.ServerPod{
		Name:               name,
		Namespace:          gatewayNamespace,
		ServiceAccountName: name,
		ImportPath:         "go.ate.dev/substrate/internal/e2e/fixtures/testserver",
		Args: []string{
			"gateway",
			"--ateapi-address=dns:///" + installdefaults.APIServiceHost(e2e.SystemNamespace()) + ":443",
			"--ateapi-ca-file=" + apiCADir + "/trust-bundle.pem",
			"--credential-bundle=" + identityDir + "/credential-bundle.pem",
			"--worker-trust-bundle=" + identityDir + "/trust-bundle.pem",
		},
		Port: gatewayPort,
		Volumes: []corev1.Volume{
			{Name: "podidentity", VolumeSource: projected(podCertificate, trustBundle(podIdentity))},
			{Name: "servicedns-ca", VolumeSource: projected(trustBundle("servicedns.podcert.ate.dev/identity"))},
		},
		VolumeMounts: []corev1.VolumeMount{
			{Name: "podidentity", MountPath: identityDir, ReadOnly: true},
			{Name: "servicedns-ca", MountPath: apiCADir, ReadOnly: true},
		},
	}
}

// newNamespace deletes the namespace name of an earlier run, waits until it
// is gone, and creates it with labels.
func newNamespace(t *testing.T, ctx context.Context, k8s kubernetes.Interface, name string, labels map[string]string) {
	t.Helper()
	namespaces := k8s.CoreV1().Namespaces()
	_ = namespaces.Delete(ctx, name, metav1.DeleteOptions{})
	err := wait.PollUntilContextTimeout(ctx, pollInterval, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
		_, err := namespaces.Get(ctx, name, metav1.GetOptions{})
		return apierrors.IsNotFound(err), nil
	})
	if err != nil {
		t.Fatalf("waiting for the namespace %s of an earlier run to go: %v", name, err)
	}
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	if _, err := namespaces.Create(ctx, namespace, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the namespace %s: %v", name, err)
	}
}

// logPods prints the last log lines of each pod of namespace.
func logPods(t *testing.T, k8s kubernetes.Interface, namespace string) {
	t.Helper()
	ctx := context.Background()
	pods := k8s.CoreV1().Pods(namespace)
	list, err := pods.List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Logf("listing the pods of %s: %v", namespace, err)
		return
	}
	for _, pod := range list.Items {
		for _, container := range pod.Spec.Containers {
			raw, err := pods.GetLogs(pod.Name, &corev1.PodLogOptions{Container: container.Name, TailLines: ptr.To(int64(40))}).DoRaw(ctx)
			if err != nil {
				t.Logf("reading the log of %s/%s, container %s: %v", namespace, pod.Name, container.Name, err)
				continue
			}
			t.Logf("log of %s/%s, container %s:\n%s", namespace, pod.Name, container.Name, raw)
		}
	}
}
