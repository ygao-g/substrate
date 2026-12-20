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

package e2e

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	"go.ate.dev/substrate/internal/installdefaults"
)

// IngressRouterNamespaceEnv and IngressRouterServiceEnv name the router
// copy that RouterClient sends requests through, in place of the
// atenet-router of the install.
const (
	IngressRouterNamespaceEnv = "E2E_INGRESS_ROUTER_NAMESPACE"
	IngressRouterServiceEnv   = "E2E_INGRESS_ROUTER_SERVICE"
)

// IngressRouterNamespace returns the namespace of the router copy, falling
// back to the system namespace.
func IngressRouterNamespace() string {
	if ns := os.Getenv(IngressRouterNamespaceEnv); ns != "" {
		return ns
	}
	return SystemNamespace()
}

// IngressRouterService returns the Service name of the router copy, falling
// back to atenet-router as the install renders it.
func IngressRouterService() string {
	if name := os.Getenv(IngressRouterServiceEnv); name != "" {
		return name
	}
	return ResourceName("atenet-router")
}

// IngressRouterPolicyName names the NetworkPolicy that IngressRouterPolicy returns.
const IngressRouterPolicyName = "e2e-ingress-router"

// IngressRouterPolicy returns the NetworkPolicy that the docs give an
// operator, without its pod selector: it admits the whole routerNamespace to
// atunnel's two ports on each worker pod of poolNamespace.
func IngressRouterPolicy(poolNamespace, routerNamespace string) *networkingv1.NetworkPolicy {
	port := func(number int32) networkingv1.NetworkPolicyPort {
		return networkingv1.NetworkPolicyPort{Protocol: ptr.To(corev1.ProtocolTCP), Port: ptr.To(intstr.FromInt32(number))}
	}
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: IngressRouterPolicyName, Namespace: poolNamespace},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "ate.dev/worker-pool", Operator: metav1.LabelSelectorOpExists}}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From:  []networkingv1.NetworkPolicyPeer{{NamespaceSelector: metav1.SetAsLabelSelector(map[string]string{corev1.LabelMetadataName: routerNamespace})}},
				Ports: []networkingv1.NetworkPolicyPort{port(443), port(8443)},
			}},
		},
	}
}

// admitIngressRouter creates IngressRouterPolicy in poolNamespace when the
// router copy runs outside the system namespace.
func admitIngressRouter(t *testing.T, ctx context.Context, k8s kubernetes.Interface, poolNamespace string) {
	t.Helper()
	routerNamespace := IngressRouterNamespace()
	if routerNamespace == SystemNamespace() {
		return
	}
	_, err := k8s.NetworkingV1().NetworkPolicies(poolNamespace).Create(ctx, IngressRouterPolicy(poolNamespace, routerNamespace), metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("creating the NetworkPolicy %s/%s: %v", poolNamespace, IngressRouterPolicyName, err)
	}
}

// IngressRouter names a router copy: atenet-router from the product
// manifest, in a namespace other than the system namespace.
type IngressRouter struct {
	// Namespace holds the copy. It must exist.
	Namespace string
	// Name is the name of the Deployment and the Service, the value of the
	// Deployment's three app labels, and the value of the Service selector.
	Name string
	// ServiceAccount is the identity of the copy. It must exist in Namespace.
	ServiceAccount string
}

// ingressRouterObjects holds the objects of one copy.
type ingressRouterObjects struct {
	EnvoyConfig *corev1.ConfigMap
	Deployment  *appsv1.Deployment
	Service     *corev1.Service
}

// ingressRouterManifest is the product manifest of atenet-router, under the repo root.
const ingressRouterManifest = "manifests/ate-install/atenet-router.yaml"

// renderIngressRouter returns the objects of the product manifest
// manifests/ate-install/atenet-router.yaml as the copy r. routerImage and
// envoyImage are the images of its two containers. allowedClientIDs are the
// SPIFFE IDs that may call the copy.
func renderIngressRouter(manifest []byte, r IngressRouter, routerImage, envoyImage string, allowedClientIDs []string) (*ingressRouterObjects, error) {
	if len(allowedClientIDs) == 0 {
		return nil, errors.New("no allowed client ID")
	}

	objects := &ingressRouterObjects{EnvoyConfig: &corev1.ConfigMap{}, Deployment: &appsv1.Deployment{}, Service: &corev1.Service{}}
	counts := map[string]int{}
	for _, doc := range regexp.MustCompile(`(?m)^---$`).Split(string(manifest), -1) {
		var meta struct {
			Kind string `json:"kind"`
		}
		if err := yaml.Unmarshal([]byte(doc), &meta); err != nil {
			return nil, fmt.Errorf("while reading the kind of a document of the router manifest: %w", err)
		}
		var into any
		switch meta.Kind {
		case "ServiceAccount", "Role", "RoleBinding":
			continue
		case "ConfigMap":
			into = objects.EnvoyConfig
		case "Deployment":
			into = objects.Deployment
		case "Service":
			into = objects.Service
		default:
			return nil, fmt.Errorf("unknown kind %q in the router manifest", meta.Kind)
		}
		counts[meta.Kind]++
		if err := yaml.UnmarshalStrict([]byte(doc), into); err != nil {
			return nil, fmt.Errorf("while decoding the %s of the router manifest: %w", meta.Kind, err)
		}
	}
	for _, kind := range []string{"ConfigMap", "Deployment", "Service"} {
		if counts[kind] != 1 {
			return nil, fmt.Errorf("the router manifest holds %d objects of the kind %s, want 1", counts[kind], kind)
		}
	}

	objects.EnvoyConfig.Namespace = r.Namespace

	deployment := objects.Deployment
	deployment.Namespace, deployment.Name = r.Namespace, r.Name
	var matchLabels map[string]string
	if deployment.Spec.Selector != nil {
		matchLabels = deployment.Spec.Selector.MatchLabels
	}
	for _, place := range []struct {
		name   string
		labels map[string]string
	}{
		{"metadata.labels", deployment.Labels},
		{"spec.selector.matchLabels", matchLabels},
		{"spec.template.metadata.labels", deployment.Spec.Template.Labels},
	} {
		if _, ok := place.labels["app"]; !ok {
			return nil, fmt.Errorf("the router Deployment has no label app in %s", place.name)
		}
		place.labels["app"] = r.Name
	}
	deployment.Spec.Template.Spec.ServiceAccountName = r.ServiceAccount

	container := func(name string) (*corev1.Container, error) {
		containers := deployment.Spec.Template.Spec.Containers
		i := slices.IndexFunc(containers, func(c corev1.Container) bool { return c.Name == name })
		if i < 0 {
			return nil, fmt.Errorf("the router Deployment has no container %q", name)
		}
		return &containers[i], nil
	}
	router, err := container("atenet-router")
	if err != nil {
		return nil, err
	}
	argWithPrefix := func(prefix string) (*string, error) {
		i := slices.IndexFunc(router.Args, func(arg string) bool { return strings.HasPrefix(arg, prefix) })
		if i < 0 {
			return nil, fmt.Errorf("the container atenet-router has no argument with the prefix %q", prefix)
		}
		return &router.Args[i], nil
	}
	const namespaceArg, k8sAddress, dnsAddress = "--namespace=", "--ateapi-address=k8s:///", "--ateapi-address=dns:///"
	arg, err := argWithPrefix(namespaceArg)
	if err != nil {
		return nil, err
	}
	*arg = namespaceArg + r.Namespace
	// The k8s resolver needs a Role in the system namespace. DNS needs none.
	if arg, err = argWithPrefix(k8sAddress); err != nil {
		return nil, err
	}
	*arg = dnsAddress + strings.TrimPrefix(*arg, k8sAddress)

	envoy, err := container("envoy")
	if err != nil {
		return nil, err
	}
	if envoy.Image != "${ENVOY_DATAPLANE_IMAGE}" {
		return nil, fmt.Errorf("the image of the container envoy is %q, want ${ENVOY_DATAPLANE_IMAGE}", envoy.Image)
	}

	service := objects.Service
	service.Namespace, service.Name = r.Namespace, r.Name
	if _, ok := service.Spec.Selector["app"]; !ok {
		return nil, errors.New("the router Service has no selector app")
	}
	service.Spec.Selector["app"] = r.Name

	// The host of the API address is the one place where the copy may name the
	// system namespace. Each other place is a value that no step above rewrote.
	// The count sees only the namespace: another new value that names
	// atenet-router goes into the copy as it is.
	count := 0
	for _, object := range []any{objects.EnvoyConfig, deployment, service} {
		raw, err := yaml.Marshal(object)
		if err != nil {
			return nil, fmt.Errorf("while marshaling the copy: %w", err)
		}
		count += strings.Count(string(raw), installdefaults.SystemNamespace)
	}
	if count != 1 {
		return nil, fmt.Errorf("the copy names the namespace %q %d times, want 1", installdefaults.SystemNamespace, count)
	}

	// The images and the allowlist come after the count: each can hold the
	// name of the system namespace.
	router.Image, envoy.Image = routerImage, envoyImage
	router.Args = append(router.Args, "--ingress-allowed-spiffe-ids="+strings.Join(allowedClientIDs, ","))
	return objects, nil
}

// DeployIngressRouter creates r from the product manifest and waits until
// its Deployment is available. It registers no cleanup: the caller owns the
// namespace of r and deletes it.
func DeployIngressRouter(t *testing.T, ctx context.Context, clients *Clients, r IngressRouter) {
	t.Helper()
	if SystemNamespace() != installdefaults.SystemNamespace || ResourceName("x") != "x" {
		t.Fatal("the router copy needs an install with the default system namespace and no resource prefix")
	}
	if gates := mustInstallGates().Enabled(); len(gates) > 0 {
		t.Fatalf("the install enables the preview gates %v, and the router copy gets no --preview argument", gates)
	}

	// atenet-egress runs the two images of atenet-router.
	egress, err := clients.K8s.AppsV1().Deployments(SystemNamespace()).Get(ctx, ResourceName("atenet-egress"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reading the Deployment %s/%s: %v", SystemNamespace(), ResourceName("atenet-egress"), err)
	}
	image := func(name string) string {
		containers := egress.Spec.Template.Spec.Containers
		i := slices.IndexFunc(containers, func(c corev1.Container) bool { return c.Name == name })
		if i < 0 {
			t.Fatalf("the Deployment %s/%s has no container %q", egress.Namespace, egress.Name, name)
		}
		return containers[i].Image
	}
	routerImage, envoyImage := image("ext-proc"), image("envoy")

	root, err := FindRepoRoot()
	if err != nil {
		t.Fatalf("FindRepoRoot: %v", err)
	}
	manifest, err := os.ReadFile(filepath.Join(root, ingressRouterManifest))
	if err != nil {
		t.Fatalf("reading the router manifest %s: %v", ingressRouterManifest, err)
	}
	objects, err := renderIngressRouter(manifest, r, routerImage, envoyImage, []string{RouterClientSPIFFEID(RouterClientServiceAccount)})
	if err != nil {
		t.Fatalf("rendering the router copy %s/%s: %v", r.Namespace, r.Name, err)
	}

	// The container atenet-router reads its OTLP settings from this ConfigMap.
	const otelConfig = "ate-otel-config"
	otel, err := clients.K8s.CoreV1().ConfigMaps(SystemNamespace()).Get(ctx, otelConfig, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reading the ConfigMap %s/%s: %v", SystemNamespace(), otelConfig, err)
	}
	configMaps := clients.K8s.CoreV1().ConfigMaps(r.Namespace)
	for _, configMap := range []*corev1.ConfigMap{
		{ObjectMeta: metav1.ObjectMeta{Name: otelConfig, Namespace: r.Namespace}, Data: otel.Data},
		objects.EnvoyConfig,
	} {
		if _, err := configMaps.Create(ctx, configMap, metav1.CreateOptions{}); err != nil {
			t.Fatalf("creating the ConfigMap %s/%s: %v", r.Namespace, configMap.Name, err)
		}
	}
	// The Service comes first: the servicedns signer issues a certificate only
	// for a Pod that a Service selects.
	if _, err := clients.K8s.CoreV1().Services(r.Namespace).Create(ctx, objects.Service, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the Service %s/%s: %v", r.Namespace, r.Name, err)
	}
	deployments := clients.K8s.AppsV1().Deployments(r.Namespace)
	if _, err := deployments.Create(ctx, objects.Deployment, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the Deployment %s/%s: %v", r.Namespace, r.Name, err)
	}

	var status appsv1.DeploymentStatus
	err = wait.PollUntilContextTimeout(ctx, time.Second, 5*time.Minute, true, func(ctx context.Context) (bool, error) {
		deployment, err := deployments.Get(ctx, r.Name, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("while reading the Deployment %q: %w", r.Name, err)
		}
		status = deployment.Status
		return status.ObservedGeneration == deployment.Generation && status.AvailableReplicas == ptr.Deref(deployment.Spec.Replicas, 1), nil
	})
	if err != nil {
		t.Fatalf("waiting for the Deployment %s/%s to be available: %v (last status: %+v)", r.Namespace, r.Name, err, status)
	}
}
