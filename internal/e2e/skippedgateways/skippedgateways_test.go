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

// Package skippedgateways is the suite for an install without one of the
// built-in gateways. It starts on a cluster that ate-setup installed with the
// skip flag of the gateway E2E_SKIPPED_GATEWAY names. With this checkout's
// ate-setup it then installs the gateway, deletes it, and installs it again.
// After each command it checks the gateway's objects, ate-api-server's
// arguments, and one actor.
//
// The suite changes the cluster it runs on and leaves the gateway installed,
// so it lives outside internal/e2e/suites and runs once on a cluster. From
// this checkout, on a new kind cluster:
//
//	export ATE_INSTALL_E2E_TUNING=true E2E_SKIPPED_GATEWAY=atenet-egress
//	export E2E_TEMPLATE_READY_TIMEOUT=5m
//	.github/scripts/skipped-gateways-e2e/install.sh atenet-egress
//	hack/run-e2e-kind.sh ./internal/e2e/skippedgateways -timeout 45m
//
// The shell must not export ATE_CREDENTIAL_PROVIDER or
// ATE_INGRESS_ALLOWED_SPIFFE_IDS. ate-setup refuses a setting of the gateway
// that it skips, and the skip command of the suite does not pass that flag.
//
// .github/workflows/skipped-gateways-e2e.yaml runs it nightly on main.
package skippedgateways

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
)

const (
	// skippedGatewayEnv names the gateway that the install under test left
	// out.
	skippedGatewayEnv = "E2E_SKIPPED_GATEWAY"

	actorName = "actor"

	pollInterval = time.Second
	waitTimeout  = 3 * time.Minute
)

var (
	// allowlist lets the suite's router client reach actors.
	allowlist = "--ingress-allowed-spiffe-ids=" + e2e.RouterClientSPIFFEID(e2e.RouterClientServiceAccount)
	// bundled selects the credential provider that goes with atenet-egress.
	bundled = `--credential-provider={"name":"k8s.io"}`
	// installed are the gateway flags of an install with both gateways.
	installed = []string{allowlist, bundled}
)

var (
	serviceAccounts     = corev1.SchemeGroupVersion.WithResource("serviceaccounts")
	configMaps          = corev1.SchemeGroupVersion.WithResource("configmaps")
	secrets             = corev1.SchemeGroupVersion.WithResource("secrets")
	services            = corev1.SchemeGroupVersion.WithResource("services")
	deployments         = appsv1.SchemeGroupVersion.WithResource("deployments")
	networkPolicies     = networkingv1.SchemeGroupVersion.WithResource("networkpolicies")
	roles               = rbacv1.SchemeGroupVersion.WithResource("roles")
	roleBindings        = rbacv1.SchemeGroupVersion.WithResource("rolebindings")
	clusterRoles        = rbacv1.SchemeGroupVersion.WithResource("clusterroles")
	clusterRoleBindings = rbacv1.SchemeGroupVersion.WithResource("clusterrolebindings")
)

// object names one object of the install. A namespaced object is in the
// system namespace.
type object struct {
	resource      schema.GroupVersionResource
	name          string
	clusterScoped bool
}

func (o object) String() string { return o.resource.Resource + "/" + o.name }

// gateway is what the suite expects of one skipped gateway.
type gateway struct {
	name string
	// other is the gateway that stays installed.
	other string
	// skip are the gateway flags of an install without this gateway.
	skip []string
	// skippedArgs are arguments of ate-api-server while the gateway is
	// skipped. installedFlags are flags it passes while the gateway is
	// installed. Neither is there in the other state.
	skippedArgs, installedFlags []string
	// workloads are deleted with the gateway. kept stay.
	workloads, kept []object
	// served and unserved check the actor with and without the gateway.
	served, unserved func(ctx context.Context, t *testing.T, c *cluster)
}

var gateways = []gateway{{
	name:           "atenet-egress",
	other:          "atenet-router",
	skip:           []string{"--no-atenet-egress", allowlist},
	skippedArgs:    []string{"--egress-gateway-spiffe-id="},
	installedFlags: []string{"--default-egress-gateway-address"},
	workloads: []object{
		{resource: serviceAccounts, name: "atenet-egress"},
		{resource: configMaps, name: "atenet-egress"},
		{resource: deployments, name: "atenet-egress"},
		{resource: services, name: "atenet-egress"},
		// The bundled credential provider goes with the gateway. Its
		// ClusterRoleBinding lets it read Secrets in every namespace.
		{resource: serviceAccounts, name: "k8s-credential-provider"},
		{resource: deployments, name: "k8s-credential-provider"},
		{resource: services, name: "k8s-credential-provider"},
		{resource: networkPolicies, name: "k8s-credential-provider"},
		{resource: clusterRoles, name: "k8s-credential-provider-secret-reader", clusterScoped: true},
		{resource: clusterRoleBindings, name: "k8s-credential-provider-secret-reader", clusterScoped: true},
	},
	kept: []object{
		// deploy atenet does not apply the NetworkPolicy, so a gateway that
		// it installs again needs the old one.
		{resource: networkPolicies, name: "atenet-egress"},
		{resource: secrets, name: "egress-mitm-ca-pool"},
		{resource: configMaps, name: "k8s-credential-provider-namespace-policy"},
	},
	unserved: fetchFails,
	served:   fetchSucceeds,
}, {
	name:  "atenet-router",
	other: "atenet-egress",
	// No allowlist: ate-setup refuses one when it skips the router.
	skip:        []string{"--no-atenet-router", bundled},
	skippedArgs: []string{"--ingress-router-spiffe-id="},
	workloads: []object{
		{resource: serviceAccounts, name: "atenet-router"},
		{resource: roles, name: "atenet-router-endpointslices"},
		{resource: roleBindings, name: "atenet-router-endpointslices"},
		{resource: configMaps, name: "atenet-router-envoy-config"},
		{resource: deployments, name: "atenet-router"},
		{resource: services, name: "atenet-router"},
	},
	kept: []object{
		{resource: networkPolicies, name: "atenet-router"},
	},
	unserved: actorRuns,
	served:   requestSucceeds,
}}

// skippedGateway returns the gateway that skippedGatewayEnv names.
func skippedGateway(t *testing.T) gateway {
	t.Helper()
	got := os.Getenv(skippedGatewayEnv)
	var names []string
	for _, gw := range gateways {
		if gw.name == got {
			return gw
		}
		names = append(names, gw.name)
	}
	t.Fatalf("%s=%q, want one of %q: the gateway that the install under test left out", skippedGatewayEnv, got, names)
	return gateway{}
}

func TestSkippedGateway(t *testing.T) {
	gw := skippedGateway(t)
	ctx := context.Background()
	c := newCluster(t)

	// The object checks come before the fixture, so that a cluster with the
	// gateway fails in seconds.
	t.Logf("Checking that the install has no %s...", gw.name)
	c.requireAbsent(ctx, t, gw.workloads)
	c.requireAPIServerArgs(ctx, t, gw, true)
	// The fixture stays for the whole test, so its cleanups go on t and not
	// on a phase.
	c.deployFixture(ctx, t)

	phase(t, "installed without "+gw.name, func(t *testing.T) {
		gw.unserved(ctx, t, c)
	})
	phase(t, "deploy ate-system installs "+gw.name, func(t *testing.T) {
		// Not deploy atenet: the install has no NetworkPolicy for the gateway,
		// and only deploy ate-system applies it.
		c.deploy(ctx, t, "ate-system", installed)
		c.waitAvailable(ctx, t, gw.name)
		c.requireExist(ctx, t, gw.workloads, "an install of the gateway applies it")
		c.requireAPIServerArgs(ctx, t, gw, false)
		gw.served(ctx, t, c)
	})
	phase(t, "deploy ate-system deletes "+gw.name, func(t *testing.T) {
		other := c.deployment(ctx, t, gw.other).UID
		c.deploy(ctx, t, "ate-system", gw.skip)
		c.waitAbsent(ctx, t, gw.workloads)
		c.requireExist(ctx, t, gw.kept, "the delete of the gateway must keep it")
		c.requireSameDeployment(ctx, t, gw.other, other)
		c.requireAPIServerArgs(ctx, t, gw, true)
		// First the actor that ran when the gateway went away, then one that
		// starts without it.
		gw.unserved(ctx, t, c)
		c.restartActor(ctx, t)
		gw.unserved(ctx, t, c)
	})
	phase(t, "deploy apiserver and deploy atenet install "+gw.name, func(t *testing.T) {
		// The order of docs/guides/upgrade.md. ate-api-server grants the
		// gateway's role before the gateway starts.
		c.deploy(ctx, t, "apiserver", installed)
		c.deploy(ctx, t, "atenet", installed)
		c.waitAvailable(ctx, t, gw.name)
		c.requireExist(ctx, t, gw.workloads, "an install of the gateway applies it")
		c.requireAPIServerArgs(ctx, t, gw, false)
		gw.served(ctx, t, c)
	})
}

// phase runs one phase as a subtest and stops the test when it fails: each
// phase starts from the cluster that the one before it left.
func phase(t *testing.T, name string, fn func(t *testing.T)) {
	t.Helper()
	t.Logf("Phase: %s", name)
	if !t.Run(name, fn) {
		t.FailNow()
	}
}

// poll calls check every pollInterval until it reports done. After
// waitTimeout it fails the test with what and the last state check reported.
func poll(t *testing.T, what string, check func() (done bool, state string)) {
	t.Helper()
	t.Logf("Waiting up to %v for %s...", waitTimeout, what)
	deadline := time.Now().Add(waitTimeout)
	for {
		done, state := check()
		if done {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s; last state: %s", waitTimeout, what, state)
		}
		time.Sleep(pollInterval)
	}
}

// cluster is the install under test with the suite's fixture on it.
type cluster struct {
	k8s     kubernetes.Interface
	dynamic dynamic.Interface

	// api is the ate API client. reconnect replaces it after ate-api-server
	// rolls, which takes the port-forward the client rides on with it. The
	// first one belongs to RunTestMain; owned marks one that reconnect made.
	api   *e2e.Clients
	owned bool

	// deployFixture sets these.
	actor  *ateapi.ObjectRef
	origin e2e.Server
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	config, err := ateclient.LoadKubeConfig(e2e.KubeConfig, e2e.KubeContext)
	if err != nil {
		t.Fatalf("failed to load the kubeconfig: %v", err)
	}
	dyn, err := dynamic.NewForConfig(config)
	if err != nil {
		t.Fatalf("failed to create the dynamic client: %v", err)
	}
	c := &cluster{k8s: e2e.GetClients().K8s, dynamic: dyn, api: e2e.GetClients()}
	t.Cleanup(func() {
		if c.owned {
			c.api.Close()
		}
	})
	return c
}

// deploy runs ate-setup deploy target with flags.
func (c *cluster) deploy(ctx context.Context, t *testing.T, target string, flags []string) {
	t.Helper()
	args := []string{"deploy", target}
	if target == "ate-system" {
		// The default also installs the microVM class, which this suite
		// does not use.
		args = append(args, "--sandbox-classes=gvisor")
	}
	e2e.AteSetup(t, append(args, flags...)...)
	// These two apply ate-api-server.
	if target == "ate-system" || target == "apiserver" {
		c.reconnect(ctx, t)
	}
}

// reconnect replaces the API client. ate-setup returns after the rollout of
// ate-api-server, which takes the Pod that the old client's port-forward
// went to.
func (c *cluster) reconnect(ctx context.Context, t *testing.T) {
	t.Helper()
	fresh, err := e2e.NewClients(ctx)
	if err != nil {
		t.Fatalf("failed to reconnect to ate-api-server: %v", err)
	}
	if c.owned {
		c.api.Close()
	}
	c.api, c.owned = fresh, true
}

func (c *cluster) get(ctx context.Context, o object) (*unstructured.Unstructured, error) {
	name := e2e.ResourceName(o.name)
	if o.clusterScoped {
		return c.dynamic.Resource(o.resource).Get(ctx, name, metav1.GetOptions{})
	}
	return c.dynamic.Resource(o.resource).Namespace(e2e.SystemNamespace()).Get(ctx, name, metav1.GetOptions{})
}

// remaining lists the objects of objs that exist, and the Pods of each
// Deployment in objs.
func (c *cluster) remaining(ctx context.Context, objs []object) ([]string, error) {
	var left []string
	for _, o := range objs {
		_, err := c.get(ctx, o)
		switch {
		case err == nil:
			left = append(left, o.String())
		case !apierrors.IsNotFound(err):
			return nil, fmt.Errorf("failed to get %s: %w", o, err)
		}
		if o.resource != deployments {
			continue
		}
		pods, err := c.k8s.CoreV1().Pods(e2e.SystemNamespace()).List(ctx, metav1.ListOptions{LabelSelector: "app=" + o.name})
		if err != nil {
			return nil, fmt.Errorf("failed to list the Pods of %s: %w", o, err)
		}
		for _, pod := range pods.Items {
			left = append(left, "pods/"+pod.Name)
		}
	}
	return left, nil
}

func (c *cluster) requireAbsent(ctx context.Context, t *testing.T, objs []object) {
	t.Helper()
	left, err := c.remaining(ctx, objs)
	if err != nil {
		t.Fatal(err)
	}
	if len(left) > 0 {
		t.Fatalf("the install has %s, want none of them: %s names a gateway that the install must not have",
			strings.Join(left, ", "), skippedGatewayEnv)
	}
}

func (c *cluster) waitAbsent(ctx context.Context, t *testing.T, objs []object) {
	t.Helper()
	poll(t, "the objects and the Pods of the gateway to be gone", func() (bool, string) {
		left, err := c.remaining(ctx, objs)
		if err != nil {
			return false, err.Error()
		}
		return len(left) == 0, "left: " + strings.Join(left, ", ")
	})
}

// requireExist fails for each object of objs that it cannot get. why says
// why the object must exist.
func (c *cluster) requireExist(ctx context.Context, t *testing.T, objs []object, why string) {
	t.Helper()
	for _, o := range objs {
		if _, err := c.get(ctx, o); err != nil {
			t.Errorf("failed to get %s: %v; %s", o, err, why)
		}
	}
}

// requireAPIServerArgs checks the arguments of ate-api-server for a gateway
// that is skipped, or installed.
func (c *cluster) requireAPIServerArgs(ctx context.Context, t *testing.T, gw gateway, skipped bool) {
	t.Helper()
	var args []string
	for _, container := range c.deployment(ctx, t, "ate-api-server").Spec.Template.Spec.Containers {
		if container.Name == "ate-api-server" {
			args = container.Args
		}
	}
	var wrong []string
	for _, arg := range gw.skippedArgs {
		if slices.Contains(args, arg) != skipped {
			wrong = append(wrong, fmt.Sprintf("argument %q present: %t, want %t", arg, !skipped, skipped))
		}
	}
	for _, flag := range gw.installedFlags {
		passed := slices.ContainsFunc(args, func(arg string) bool {
			return arg == flag || strings.HasPrefix(arg, flag+"=")
		})
		if passed == skipped {
			wrong = append(wrong, fmt.Sprintf("flag %s present: %t, want %t", flag, passed, !skipped))
		}
	}
	if len(wrong) > 0 {
		t.Fatalf("ate-api-server with %s skipped=%t: %s; arguments: %q", gw.name, skipped, strings.Join(wrong, "; "), args)
	}
	t.Logf("ate-api-server with %s skipped=%t has arguments %q", gw.name, skipped, args)
}

func (c *cluster) deployment(ctx context.Context, t *testing.T, name string) *appsv1.Deployment {
	t.Helper()
	dep, err := c.k8s.AppsV1().Deployments(e2e.SystemNamespace()).Get(ctx, e2e.ResourceName(name), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get Deployment %s: %v", name, err)
	}
	return dep
}

func (c *cluster) waitAvailable(ctx context.Context, t *testing.T, name string) {
	t.Helper()
	poll(t, "Deployment "+name+" to have an available replica", func() (bool, string) {
		dep, err := c.k8s.AppsV1().Deployments(e2e.SystemNamespace()).Get(ctx, e2e.ResourceName(name), metav1.GetOptions{})
		if err != nil {
			return false, err.Error()
		}
		return dep.Status.AvailableReplicas > 0, fmt.Sprintf("%d available replicas", dep.Status.AvailableReplicas)
	})
}

// requireSameDeployment fails if Deployment name was replaced since it had
// uid, or has no available replica.
func (c *cluster) requireSameDeployment(ctx context.Context, t *testing.T, name string, uid types.UID) {
	t.Helper()
	dep := c.deployment(ctx, t, name)
	if dep.UID != uid || dep.Status.AvailableReplicas == 0 {
		t.Errorf("Deployment %s has UID %s and %d available replicas, want UID %s and at least 1: the delete of the other gateway must leave it alone",
			name, dep.UID, dep.Status.AvailableReplicas, uid)
	}
}

// deployFixture deploys the origin and the probe fixture, and starts one
// actor of it that atenet-egress lets fetch anything.
func (c *cluster) deployFixture(ctx context.Context, t *testing.T) {
	t.Helper()
	// Plain HTTP, so the probe needs no trust bundle and one template serves
	// every phase.
	c.origin = e2e.DeployServerPod(t, ctx, e2e.ServerPod{
		Name:       "origin",
		ImportPath: "go.ate.dev/substrate/internal/e2e/fixtures/testserver",
		Args:       []string{"http"},
		Port:       80,
		TargetPort: 8080,
	})
	atespace, tmpl := e2e.DeployProbe(t, "skippedgateways")
	c.actor = &ateapi.ObjectRef{Atespace: atespace, Name: actorName}
	template := &ateapi.ObjectRef{Atespace: atespace, Name: tmpl.GetMetadata().GetName()}

	// DeployProbe's cleanups hold the API client from the start of the test,
	// which is dead after ate-api-server rolls. This one runs before them,
	// with the current client.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if t.Failed() {
			c.logWorkers(ctx, t, atespace)
		}
		api := c.api.SubstrateAPI
		if _, err := api.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: c.actor}); err != nil && status.Code(err) != codes.NotFound {
			t.Logf("failed to delete Actor %s/%s: %v", atespace, actorName, err)
		}
		if _, err := api.DeleteActorTemplate(ctx, &ateapi.DeleteActorTemplateRequest{ActorTemplate: template}); err != nil && status.Code(err) != codes.NotFound {
			t.Logf("failed to delete ActorTemplate %s/%s: %v", atespace, template.GetName(), err)
		}
		if _, err := api.DeleteAtespace(ctx, &ateapi.DeleteAtespaceRequest{Atespace: &ateapi.ObjectRef{Name: atespace}}); err != nil && status.Code(err) != codes.NotFound {
			t.Logf("failed to delete atespace %q: %v", atespace, err)
		}
	})

	t.Logf("Creating Actor %s/%s...", atespace, actorName)
	if _, err := c.api.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: atespace, Name: actorName},
		ActorTemplate: template,
	}}); err != nil {
		t.Fatalf("failed to create Actor %s/%s: %v", atespace, actorName, err)
	}
	// Before the first resume, so atenet-egress never sees the actor without
	// a policy, which it denies.
	e2e.EnsureEgressPolicy(t, ctx, c.api, c.actor, e2e.EgressAllowAll()...)
	c.resume(ctx, t)
}

// logWorkers prints the end of the log of each worker Pod in namespace.
// DeployProbe deletes the namespace when the test ends, also after a failure,
// so the diagnostics of the workflow come too late for these Pods. A failure
// inside DeployProbe is not covered.
func (c *cluster) logWorkers(ctx context.Context, t *testing.T, namespace string) {
	pods, err := c.k8s.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Logf("failed to list the worker Pods in %s: %v", namespace, err)
		return
	}
	tail := int64(300)
	for _, pod := range pods.Items {
		for _, container := range pod.Spec.Containers {
			opts := &corev1.PodLogOptions{Container: container.Name, TailLines: &tail}
			log, err := c.k8s.CoreV1().Pods(namespace).GetLogs(pod.Name, opts).DoRaw(ctx)
			if err != nil {
				t.Logf("failed to read the log of Pod %s/%s, container %s: %v", namespace, pod.Name, container.Name, err)
				continue
			}
			t.Logf("Log of Pod %s/%s, container %s:\n%s", namespace, pod.Name, container.Name, log)
		}
	}
}

// describeState returns the state of actor, with the reason of a crash.
func describeState(actor *ateapi.Actor) string {
	state := actor.GetStatus().GetState().String()
	if msg := actor.GetStatus().GetCrash().GetMessage(); msg != "" {
		return state + ": " + msg
	}
	return state
}

func (c *cluster) waitForState(ctx context.Context, t *testing.T, want ateapi.ActorState) {
	t.Helper()
	poll(t, fmt.Sprintf("Actor %s/%s to be %v", c.actor.GetAtespace(), c.actor.GetName(), want), func() (bool, string) {
		actor, err := c.api.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: c.actor})
		if err != nil {
			return false, err.Error()
		}
		got := actor.GetStatus().GetState()
		if got == ateapi.ActorState_ACTOR_STATE_CRASHED {
			t.Fatalf("Actor %s/%s is %s, want %v", c.actor.GetAtespace(), c.actor.GetName(), describeState(actor), want)
		}
		return got == want, got.String()
	})
}

func (c *cluster) resume(ctx context.Context, t *testing.T) {
	t.Helper()
	t.Logf("Resuming Actor %s/%s...", c.actor.GetAtespace(), c.actor.GetName())
	if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, c.api, &ateapi.ResumeActorRequest{Actor: c.actor}); err != nil {
		t.Fatalf("failed to resume Actor %s/%s: %v", c.actor.GetAtespace(), c.actor.GetName(), err)
	}
	c.waitForState(ctx, t, ateapi.ActorState_ACTOR_STATE_RUNNING)
}

// requireRunning fails unless the actor runs. A deploy must leave a running
// actor alone.
func (c *cluster) requireRunning(ctx context.Context, t *testing.T) {
	t.Helper()
	actor, err := c.api.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: c.actor})
	if err != nil {
		t.Fatalf("failed to get Actor %s/%s: %v", c.actor.GetAtespace(), c.actor.GetName(), err)
	}
	if actor.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Fatalf("Actor %s/%s is %s, want %v", c.actor.GetAtespace(), c.actor.GetName(), describeState(actor), ateapi.ActorState_ACTOR_STATE_RUNNING)
	}
}

// restartActor gives the running actor a new activation: it suspends the
// actor and resumes it.
func (c *cluster) restartActor(ctx context.Context, t *testing.T) {
	t.Helper()
	c.requireRunning(ctx, t)
	t.Logf("Suspending Actor %s/%s...", c.actor.GetAtespace(), c.actor.GetName())
	// Synchronous, so that no snapshot upload holds the actor's lease when
	// the resume comes.
	req := &ateapi.SuspendActorRequest{Actor: c.actor, Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}}
	if _, err := c.api.SubstrateAPI.SuspendActor(ctx, req); err != nil {
		t.Fatalf("failed to suspend Actor %s/%s: %v", c.actor.GetAtespace(), c.actor.GetName(), err)
	}
	c.waitForState(ctx, t, ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	c.resume(ctx, t)
}

// routerGet sends GET path to the actor through router.
func (c *cluster) routerGet(ctx context.Context, router *e2e.RouterClient, path string) (code int, body string, err error) {
	resp, err := router.Get(ctx, resources.ActorRef{Atespace: c.actor.GetAtespace(), Name: c.actor.GetName()}, path)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, "", err
	}
	return resp.StatusCode, string(data), nil
}

// newRouter returns a new router client once the actor answers through it.
// The router can answer 503 for a while after a resume. The caller closes
// the client.
func (c *cluster) newRouter(ctx context.Context, t *testing.T) *e2e.RouterClient {
	t.Helper()
	router, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("failed to connect to atenet-router: %v", err)
	}
	poll(t, "GET /whoami of the actor through atenet-router to return 200", func() (bool, string) {
		code, body, err := c.routerGet(ctx, router, "/whoami")
		if err != nil {
			return false, err.Error()
		}
		return code == http.StatusOK, fmt.Sprintf("HTTP %d: %s", code, strings.TrimSpace(body))
	})
	return router
}

// fetchResult is the probe's answer to /fetch.
type fetchResult struct {
	Status string `json:"status"`
	Error  string `json:"error"`
}

func (c *cluster) originURL() string {
	return "http://" + c.origin.Address() + "/healthz"
}

// fetch has the actor GET the origin and returns what the probe reports. The
// request to the probe has to return 200: an error of the router is not a
// result of the fetch.
func (c *cluster) fetch(ctx context.Context, t *testing.T, router *e2e.RouterClient) fetchResult {
	t.Helper()
	path := "/fetch?roots=system&url=" + url.QueryEscape(c.originURL())
	code, body, err := c.routerGet(ctx, router, path)
	if err != nil {
		t.Fatalf("GET %s of the actor through atenet-router: %v", path, err)
	}
	if code != http.StatusOK {
		t.Fatalf("GET %s of the actor through atenet-router returned HTTP %d, want 200; body: %s", path, code, body)
	}
	var got fetchResult
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("failed to decode the answer to GET %s: %v; body: %s", path, err, body)
	}
	return got
}

// fetchFails checks that the actor answers through the router and cannot
// reach the origin. It reads the origin from outside the actor first, so
// that an origin that is down cannot pass for a blocked fetch.
func fetchFails(ctx context.Context, t *testing.T, c *cluster) {
	t.Helper()
	if _, err := c.k8s.CoreV1().Services(c.origin.Namespace).
		ProxyGet("http", c.origin.Name, strconv.Itoa(c.origin.Port), "healthz", nil).DoRaw(ctx); err != nil {
		t.Fatalf("the origin %s/%s does not answer /healthz through the Service proxy: %v", c.origin.Namespace, c.origin.Name, err)
	}
	t.Logf("The origin answers %s from outside the actor", c.originURL())

	c.requireRunning(ctx, t)
	router := c.newRouter(ctx, t)
	defer router.Close()
	// More than one: on a path that lets traffic through, one fetch can still
	// fail.
	for i := range 3 {
		got := c.fetch(ctx, t, router)
		if got.Error == "" || got.Status != "" {
			t.Fatalf("fetch %d of %s from the actor reported status %q and error %q, want only an error: without atenet-egress the actor has no way out",
				i+1, c.originURL(), got.Status, got.Error)
		}
		t.Logf("Fetch %d of %s from the actor failed: %s", i+1, c.originURL(), got.Error)
	}
}

// fetchSucceeds checks that the actor reaches the origin through the gateway.
func fetchSucceeds(ctx context.Context, t *testing.T, c *cluster) {
	t.Helper()
	// ate-api-server sends the gateway's address when an actor starts, so an
	// actor that started without the gateway needs a new activation.
	c.restartActor(ctx, t)
	requestSucceeds(ctx, t, c)
}

// requestSucceeds checks that the actor answers through atenet-router and
// reaches the origin. It does not restart the actor: a worker admits
// atenet-router by its identity, whenever the actor started.
func requestSucceeds(ctx context.Context, t *testing.T, c *cluster) {
	t.Helper()
	c.requireRunning(ctx, t)
	router := c.newRouter(ctx, t)
	defer router.Close()
	poll(t, "a fetch of "+c.originURL()+" from the actor to report status 200", func() (bool, string) {
		got := c.fetch(ctx, t, router)
		return got.Status == "200" && got.Error == "", fmt.Sprintf("status %q, error %q", got.Status, got.Error)
	})
}

// actorRuns checks that the actor runs. The suite sends it no request: the
// row's workloads hold the router's Deployment, so the checks before this one
// show that no router Pod is there to send one through.
func actorRuns(ctx context.Context, t *testing.T, c *cluster) {
	t.Helper()
	c.requireRunning(ctx, t)
	t.Logf("Actor %s/%s runs without atenet-router", c.actor.GetAtespace(), c.actor.GetName())
}
