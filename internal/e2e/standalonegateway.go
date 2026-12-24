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
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"

	"go.ate.dev/substrate/internal/installdefaults"
)

// The fixture of an Envoy gateway and its Envoy configuration, under the repo
// root. The configuration is the golden file of cmd/atenet/internal/router,
// which a test there renders from the xDS builders.
const (
	envoyGatewayManifest = "internal/e2e/fixtures/standaloneextproc/envoy-gateway.yaml.tmpl"
	envoyGatewayConfig   = "cmd/atenet/internal/router/testdata/standalone-gateway-envoy.golden"
)

// StandaloneRouter is the atenet-router of an install that runs it with
// --dataplane=standalone: an ext_proc server with no proxy in its Pod.
type StandaloneRouter struct {
	// Address is the DNS name of its Service, which serves ext_proc.
	Address string
	// SPIFFEID is the ID that the server presents.
	SPIFFEID string
	// AllowedCallerIDs are the SPIFFE IDs that may call ext_proc.
	AllowedCallerIDs []string
}

// EnvoyGateway names an Envoy that calls Router for each request and sends
// the request to the worker that the answer names.
type EnvoyGateway struct {
	// Namespace holds the gateway.
	Namespace string
	// Name is the name of the Deployment, the Service and the ConfigMap, and
	// the value of the app label.
	Name string
	// ServiceAccount is the identity of the gateway. It must exist in
	// Namespace. Router must allow its ID, and the workers must admit it.
	ServiceAccount string
	// Router is the server that the gateway calls.
	Router StandaloneRouter
}

// standaloneRouter returns the server that deployment runs. deployment is the
// atenet-router of the install, and its Service has the same name. It returns
// an error unless the router is standalone.
func standaloneRouter(deployment *appsv1.Deployment) (StandaloneRouter, error) {
	pod := deployment.Spec.Template.Spec
	i := slices.IndexFunc(pod.Containers, func(c corev1.Container) bool { return c.Name == "atenet-router" })
	if i < 0 || !slices.Contains(pod.Containers[i].Args, "--dataplane=standalone") {
		return StandaloneRouter{}, fmt.Errorf("the Deployment %s/%s does not run atenet router with --dataplane=standalone: install the chart with atenetRouter.standalone.enabled=true", deployment.Namespace, deployment.Name)
	}
	router := StandaloneRouter{
		Address:  deployment.Name + "." + deployment.Namespace + ".svc.cluster.local",
		SPIFFEID: installdefaults.SPIFFEID(deployment.Namespace, pod.ServiceAccountName),
	}
	for _, arg := range pod.Containers[i].Args {
		if ids, ok := strings.CutPrefix(arg, "--extproc-allowed-spiffe-ids="); ok {
			router.AllowedCallerIDs = append(router.AllowedCallerIDs, strings.Split(ids, ",")...)
		}
	}
	return router, nil
}

// ReadStandaloneRouter reads the atenet-router Deployment of the install. It
// fails the test unless the router is standalone.
func ReadStandaloneRouter(t *testing.T, ctx context.Context, clients *Clients) StandaloneRouter {
	t.Helper()
	namespace, name := SystemNamespace(), ResourceName("atenet-router")
	deployment, err := clients.K8s.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reading the Deployment %s/%s: %v", namespace, name, err)
	}
	router, err := standaloneRouter(deployment)
	if err != nil {
		t.Fatal(err)
	}
	return router
}

// installedEnvoyImage returns the image of the container envoy of the
// atenet-egress Deployment of the install.
func installedEnvoyImage(t *testing.T, ctx context.Context, clients *Clients) string {
	t.Helper()
	namespace, name := SystemNamespace(), ResourceName("atenet-egress")
	deployment, err := clients.K8s.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reading the Deployment %s/%s: %v", namespace, name, err)
	}
	for _, c := range deployment.Spec.Template.Spec.Containers {
		if c.Name == "envoy" {
			return c.Image
		}
	}
	t.Fatalf("the Deployment %s/%s has no container envoy: the install must run the envoy data plane", namespace, name)
	return ""
}

// fillManifest replaces each placeholder of values in manifest. It returns an
// error when manifest lacks a placeholder of values, or holds another one.
// renderManifest makes neither check.
func fillManifest(manifest []byte, values map[string]string) (string, error) {
	out := string(manifest)
	for placeholder, value := range values {
		if !strings.Contains(out, placeholder) {
			return "", fmt.Errorf("the manifest has no placeholder %s", placeholder)
		}
		out = strings.ReplaceAll(out, placeholder, value)
	}
	if left := regexp.MustCompile(`\$\{[A-Z_]+\}`).FindString(out); left != "" {
		return "", fmt.Errorf("the manifest has the unknown placeholder %s", left)
	}
	return out, nil
}

// renderEnvoyGateway returns the ConfigMap, the Service and the Deployment of
// g from manifest, the file envoyGatewayManifest. envoyConfig is the file
// envoyGatewayConfig, and image the Envoy image.
func renderEnvoyGateway(manifest, envoyConfig []byte, g EnvoyGateway, image string) (*corev1.ConfigMap, *corev1.Service, *appsv1.Deployment, error) {
	config := string(envoyConfig)
	for placeholder, value := range map[string]string{
		"${EXTPROC_ADDRESS}":   g.Router.Address,
		"${EXTPROC_SPIFFE_ID}": g.Router.SPIFFEID,
	} {
		if count := strings.Count(config, placeholder); count != 1 {
			return nil, nil, nil, fmt.Errorf("the Envoy configuration holds %s %d times, want 1", placeholder, count)
		}
		config = strings.Replace(config, placeholder, value, 1)
	}
	filled, err := fillManifest(manifest, map[string]string{
		"${NAME}":            g.Name,
		"${NAMESPACE}":       g.Namespace,
		"${SERVICE_ACCOUNT}": g.ServiceAccount,
		"${IMAGE}":           image,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	configMap, service, deployment := &corev1.ConfigMap{}, &corev1.Service{}, &appsv1.Deployment{}
	if err := decodeManifest(filled, map[string]any{"ConfigMap": configMap, "Service": service, "Deployment": deployment}); err != nil {
		return nil, nil, nil, err
	}
	configMap.Data = map[string]string{"envoy.yaml": config}
	return configMap, service, deployment, nil
}

// DeployEnvoyGateway creates g with the Envoy image of the install, and waits
// until its Deployment is available. The caller removes g with its namespace.
// When the test ends after a failure, it prints the log of the gateway.
func DeployEnvoyGateway(t *testing.T, ctx context.Context, clients *Clients, g EnvoyGateway) {
	t.Helper()
	configMap, service, deployment, err := renderEnvoyGateway(readRepoFile(t, envoyGatewayManifest), readRepoFile(t, envoyGatewayConfig), g, installedEnvoyImage(t, ctx, clients))
	if err != nil {
		t.Fatalf("rendering the Envoy gateway %s/%s: %v", g.Namespace, g.Name, err)
	}
	k8s := clients.K8s
	t.Cleanup(func() {
		if t.Failed() {
			logPods(t, k8s, g.Namespace, metav1.ListOptions{LabelSelector: "app=" + g.Name})
		}
	})
	if _, err := k8s.CoreV1().ConfigMaps(g.Namespace).Create(ctx, configMap, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the ConfigMap %s/%s: %v", g.Namespace, g.Name, err)
	}
	if _, err := k8s.CoreV1().Services(g.Namespace).Create(ctx, service, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the Service %s/%s: %v", g.Namespace, g.Name, err)
	}
	if _, err := k8s.AppsV1().Deployments(g.Namespace).Create(ctx, deployment, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the Deployment %s/%s: %v", g.Namespace, g.Name, err)
	}
	waitForDeploymentAvailable(t, ctx, k8s, g.Namespace, g.Name)
}

// logPods prints the last log lines of each Pod of namespace that selector
// matches.
func logPods(t *testing.T, k8s kubernetes.Interface, namespace string, selector metav1.ListOptions) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pods := k8s.CoreV1().Pods(namespace)
	list, err := pods.List(ctx, selector)
	if err != nil {
		t.Logf("listing the Pods of %s: %v", namespace, err)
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

// waitForDeploymentAvailable waits until each replica of the Deployment
// namespace/name is available.
func waitForDeploymentAvailable(t *testing.T, ctx context.Context, k8s kubernetes.Interface, namespace, name string) {
	t.Helper()
	var status appsv1.DeploymentStatus
	err := wait.PollUntilContextTimeout(ctx, time.Second, 5*time.Minute, true, func(ctx context.Context) (bool, error) {
		deployment, err := k8s.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("while reading the Deployment %q: %w", name, err)
		}
		status = deployment.Status
		return status.ObservedGeneration == deployment.Generation && status.AvailableReplicas == ptr.Deref(deployment.Spec.Replicas, 1), nil
	})
	if err != nil {
		t.Fatalf("waiting for the Deployment %s/%s to be available: %v (last status: %+v)", namespace, name, err, status)
	}
}
